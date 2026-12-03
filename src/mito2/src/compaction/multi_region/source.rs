// Copyright 2023-2026 GrepTime Inc.
//
// This file is part of the GreptimeDB Enterprise Edition and is licensed under
// the GreptimeDB Enterprise License. You may not use this file except in
// compliance with that license. A copy of the license is available at the root
// of this repository in the file LICENSE-ENTERPRISE.
//
// Unless required by applicable law or agreed to in writing, this software is
// distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND,
// either express or implied.

use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use common_base::readable_size::ReadableSize;
use common_time::Timestamp;
use datafusion::physical_plan::PhysicalExpr;
use datatypes::arrow::array::{
    Array, ArrayRef, BinaryArray, BooleanArray, GenericByteArray, GenericByteDictionaryBuilder,
    UInt64Array,
};
use datatypes::arrow::compute::{cast, concat_batches, filter_record_batch, take_record_batch};
use datatypes::arrow::datatypes::{
    BinaryType, ByteArrayType, DataType, Field, Schema, SchemaRef, UInt32Type, Utf8Type,
};
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::data_type::DataType as _;
use parquet::file::metadata::PageIndexPolicy;
use partition::PartitionRuleRef;
use snafu::{OptionExt, ResultExt, ensure};
use store_api::metadata::RegionMetadataRef;
use store_api::storage::RegionId;
use tokio_util::sync::CancellationToken;

use crate::cache::CacheStrategy;
use crate::compaction::json2::collect_json2_rewrite_plans_from_parquet;
use crate::compaction::multi_region::memory::{BATCH_SIZE, MemoryLimits, UploadBudget};
use crate::compaction::multi_region::{
    MultiRegionCompactionContext, MultiRegionCompactionPlan, MultiRegionTarget, SourceCounters,
};
use crate::config::MemoryThreshold;
use crate::error::{
    ComputeArrowSnafu, ExternalSnafu, InvalidMultiRegionCompactionSnafu,
    MultiRegionCompactionResourceSnafu, NewRecordBatchSnafu, Result,
};
use crate::read::flat_merge::FlatMergeReader;
use crate::read::flat_projection::FlatProjectionMapper;
use crate::read::read_columns::ReadColumns;
use crate::read::scan_region::ScanInput;
use crate::read::{BoxedRecordBatchStream, timestamp_array_to_i64_slice};
use crate::sst::file::{FileHandle, FileMeta};
use crate::sst::file_purger::NoopFilePurger;
use crate::sst::index::IndexBuildType;
use crate::sst::index::handler::PlanContext;
use crate::sst::index::registry::{IndexBuildPlan, IndexRegistry};
use crate::sst::parquet::decoded_input_size;
use crate::sst::parquet::file_range::PreFilterMode;
use crate::sst::parquet::flat_format::{
    primary_key_column_index, sequence_column_index, time_index_column_index,
};
use crate::sst::parquet::format::{PrimaryKeyArray, need_override_sequence};
use crate::sst::parquet::reader::{MetadataCacheMetrics, ReaderMetrics};
use crate::sst::parquet::row_group::ParquetFetchMetrics;

pub(crate) struct SourceEvent {
    pub(crate) region_id: RegionId,
    pub(crate) batch: RecordBatch,
}

/// Complete leading-key groups, ordered by target, key-group ordinal and version.
/// Only the next bounded fragment is materialized, not one array per destination.
struct RoutedBatch {
    batch: RecordBatch,
    rows: Vec<(RegionId, usize, Reverse<u64>, usize)>,
    offset: usize,
}

impl RoutedBatch {
    fn next_fragment(&mut self, source: &SharedSource) -> Result<Option<SourceEvent>> {
        source.check_cancelled()?;
        let Some(&(region_id, _, _, _)) = self.rows.get(self.offset) else {
            return Ok(None);
        };
        let rows = &self.rows[self.offset..];
        let len = rows
            .partition_point(|row| row.0 == region_id)
            .min(BATCH_SIZE);
        let indices = UInt64Array::from_iter_values(rows[..len].iter().map(|row| row.3 as u64));
        let batch = take_record_batch(&self.batch, &indices).context(ComputeArrowSnafu)?;
        let batch = compact_dictionaries(batch)?;
        ensure!(
            batch.get_array_memory_size() <= source.limits.arrow_batch_bytes,
            MultiRegionCompactionResourceSnafu {
                reason: "Routed batch exceeds the task buffer budget"
            }
        );
        self.offset += len;
        Ok(Some(SourceEvent { region_id, batch }))
    }
}

/// One reference's `owned_range`, compiled against exactly the columns it references.
///
/// The reader projects through the mapper, which under sparse primary-key encoding keeps
/// the individual tag columns out of the batch. The expression is therefore compiled
/// against a schema of its own dependencies and evaluated on a batch projected to them,
/// decoding a missing tag from the key, so the reader's column positions stay untouched.
struct OwnedRangeFilter {
    schema: SchemaRef,
    columns: Vec<OwnedRangeColumn>,
    expr: Arc<dyn PhysicalExpr>,
}

struct OwnedRangeColumn {
    name: String,
    data_type: datatypes::prelude::ConcreteDataType,
    /// A tag column may be absent from the batch and decoded from the key instead.
    decode_id: Option<store_api::storage::ColumnId>,
}

impl OwnedRangeFilter {
    fn try_new(
        range: &partition::expr::PartitionExpr,
        metadata: &RegionMetadataRef,
    ) -> Result<Self> {
        let mut names = std::collections::HashSet::new();
        range.collect_column_names(&mut names);
        let mut names = names.into_iter().collect::<Vec<_>>();
        names.sort_unstable();
        let mut columns = Vec::with_capacity(names.len());
        let mut fields = Vec::with_capacity(names.len());
        for name in names {
            let column =
                metadata
                    .column_by_name(&name)
                    .context(InvalidMultiRegionCompactionSnafu {
                        reason: "An owned range names a column the region does not have",
                    })?;
            fields.push(Field::new(
                name.as_str(),
                column.column_schema.data_type.as_arrow_type(),
                true,
            ));
            columns.push(OwnedRangeColumn {
                name,
                data_type: column.column_schema.data_type.clone(),
                decode_id: (column.semantic_type == api::v1::SemanticType::Tag)
                    .then_some(column.column_id),
            });
        }
        let schema = Arc::new(Schema::new(fields));
        let expr = range.try_as_physical_expr(&schema).map_err(|err| {
            InvalidMultiRegionCompactionSnafu {
                reason: format!("Failed to compile an owned range: {err}"),
            }
            .build()
        })?;
        Ok(Self {
            schema,
            columns,
            expr,
        })
    }

    /// Evaluates the range over `batch`, yielding one admission flag per row.
    fn mask(
        &self,
        batch: &RecordBatch,
        codec: &dyn mito_codec::row_converter::PrimaryKeyCodec,
        decoded: &mut Option<crate::sst::parquet::flat_format::DecodedPrimaryKeys>,
    ) -> Result<BooleanArray> {
        let rows = batch.num_rows();
        let mut arrays = Vec::with_capacity(self.columns.len());
        for (field, column) in self.schema.fields().iter().zip(&self.columns) {
            let array = match batch.column_by_name(&column.name) {
                Some(array) => array.clone(),
                None => {
                    let column_id =
                        column
                            .decode_id
                            .context(InvalidMultiRegionCompactionSnafu {
                                reason: "The reader batch lacks a column an owned range names",
                            })?;
                    if decoded.is_none() {
                        *decoded = Some(crate::sst::parquet::flat_format::decode_primary_keys(
                            codec, batch,
                        )?);
                    }
                    decoded
                        .as_mut()
                        .context(InvalidMultiRegionCompactionSnafu {
                            reason: "Missing decoded ownership key",
                        })?
                        .get_tag_column(column_id, None, &column.data_type)?
                }
            };
            arrays.push(if array.data_type() == field.data_type() {
                array
            } else {
                cast(&array, field.data_type()).context(ComputeArrowSnafu)?
            });
        }
        let projected = RecordBatch::try_new_with_options(
            self.schema.clone(),
            arrays,
            &datatypes::arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(rows)),
        )
        .context(NewRecordBatchSnafu)?;
        let value = self.expr.evaluate(&projected).map_err(|err| {
            InvalidMultiRegionCompactionSnafu {
                reason: format!("Failed to evaluate an owned range: {err}"),
            }
            .build()
        })?;
        let array = value.into_array(rows).map_err(|err| {
            InvalidMultiRegionCompactionSnafu {
                reason: format!("Failed to materialize an owned range: {err}"),
            }
            .build()
        })?;
        Ok(array
            .as_any()
            .downcast_ref::<BooleanArray>()
            .context(InvalidMultiRegionCompactionSnafu {
                reason: "An owned range did not evaluate to a boolean",
            })?
            .clone())
    }
}

pub(crate) struct SharedSource {
    sources: Vec<FileMeta>,
    /// Per source, the physical row filter of each holding target's *own*
    /// reference; `None` means that reference authorizes every physical row.
    ///
    /// The scan reads the complete SST, so this is where ownership is enforced.
    /// Keeping the unrestricted holders too is what lets `authorize` prove that a
    /// dropped row is invisible through *every* departing reference.
    authorizations: Vec<BTreeMap<RegionId, Option<OwnedRangeFilter>>>,
    legacy_overrides: Vec<bool>,
    expected_rows: Vec<i64>,
    targets: BTreeMap<RegionId, MultiRegionTarget>,
    metadata: RegionMetadataRef,
    scan_input: ScanInput,
    routing_codec: Arc<dyn mito_codec::row_converter::PrimaryKeyCodec>,
    schema: SchemaRef,
    merge_schema: SchemaRef,
    partition_rule: PartitionRuleRef,
    window: (Timestamp, Timestamp),
    pub(crate) limits: MemoryLimits,
    pub(crate) index_plans: BTreeMap<RegionId, Arc<IndexBuildPlan>>,
    /// Rows and decoded bytes of the sources, which size output row groups.
    pub(crate) input_size: (u64, u64),
    peak_group_bytes: AtomicU64,
    cancellation: CancellationToken,
    stop: CancellationToken,
    counters: Arc<SourceCounters>,
}

impl SharedSource {
    pub(crate) async fn build(
        plan: &MultiRegionCompactionPlan,
        context: &MultiRegionCompactionContext,
        metadata: RegionMetadataRef,
        counters: Arc<SourceCounters>,
    ) -> Result<Arc<Self>> {
        let upload = UploadBudget::new(plan, context.access_layer.object_store())?;
        let mut common = (*metadata).clone();
        common.set_partition_expr(None);
        let metadata = Arc::new(common);
        let cache = CacheStrategy::Compaction(context.cache.clone());
        let mut footers = Vec::with_capacity(plan.sources.len());
        let mut footer_bytes = 0usize;
        for file in &plan.sources {
            ensure!(
                !context.cancellation.is_cancelled(),
                crate::error::CompactionCancelledSnafu
            );
            let handle = FileHandle::new(file.clone(), Arc::new(NoopFilePurger));
            let path = handle.file_path(
                context.access_layer.table_dir(),
                context.access_layer.path_type(),
            );
            let (sst, _) = context
                .access_layer
                .read_sst(handle)
                .cache(cache.clone())
                .read_parquet_metadata(
                    &path,
                    file.file_size,
                    &mut MetadataCacheMetrics::default(),
                    PageIndexPolicy::Skip,
                )
                .await?;
            let footer = sst.parquet_metadata();
            footer_bytes = footer_bytes.saturating_add(footer.memory_size());
            ensure!(
                footer_bytes <= upload.compute_bytes / 8,
                MultiRegionCompactionResourceSnafu {
                    reason: format!(
                        "Source footer metadata needs {footer_bytes} bytes, budget after reserving uploads is {}",
                        upload.compute_bytes / 8,
                    ),
                }
            );
            footers.push(footer);
        }
        let legacy_overrides = footers
            .iter()
            .map(|footer| need_override_sequence(footer))
            .collect();
        let expected_rows = footers
            .iter()
            .map(|footer| footer.file_metadata().num_rows())
            .collect();
        let input_size = decoded_input_size(footers.iter().map(Arc::as_ref));
        let layouts = collect_json2_rewrite_plans_from_parquet(&metadata, &footers)?;
        let json2_targets = crate::compaction::reader::json2_rewrite_targets(&metadata, &layouts)?;
        let mapper = FlatProjectionMapper::new_with_json2_rewrite_targets(
            &metadata,
            (0..metadata.column_metadatas.len()).collect(),
            ReadColumns::new(
                metadata
                    .column_metadatas
                    .iter()
                    .map(|column| column.column_id),
            ),
            &json2_targets,
        )?;
        let schema = mapper.input_arrow_schema(true);
        let scan_input = ScanInput::builder(context.access_layer.clone(), mapper)
            .with_compaction(true)
            .with_page_index_policy(PageIndexPolicy::Skip)
            .with_batch_size(BATCH_SIZE)
            .with_cache(cache.clone())
            .with_json2_rewrite_targets(json2_targets.clone())
            .build();
        let mut limits = MemoryLimits::new(plan, &schema, upload)?;
        let mut inverted = context.config.inverted_index.clone();
        inverted.mem_threshold_on_create =
            admitted_index_threshold(inverted.mem_threshold_on_create(), limits.index);
        let mut fulltext = context.config.fulltext_index.clone();
        fulltext.mem_threshold_on_create =
            admitted_index_threshold(Some(fulltext.mem_threshold_on_create()), limits.index);
        let mut bloom = context.config.bloom_filter_index.clone();
        bloom.mem_threshold_on_create =
            admitted_index_threshold(bloom.mem_threshold_on_create(), limits.index);
        let registry = IndexRegistry::new(inverted, fulltext, bloom)
            .with_provider(context.index_kind_provider.clone())
            .with_context(|_| ExternalSnafu {
                context: "registering index handlers".to_string(),
            })?;
        let mut index_plans = plan
            .targets
            .iter()
            .map(|(id, target)| {
                let work = registry.plan(&PlanContext {
                    metadata: &target.metadata,
                    index_options: &target.options.index_options,
                    build_type: IndexBuildType::Compact,
                    existing_indexes: &[],
                });
                (*id, Arc::new(work))
            })
            .collect::<BTreeMap<_, _>>();
        limits.admit(
            plan,
            &context.config,
            &footers,
            index_plans
                .values()
                .filter(|work| work.entries().any(|entry| !entry.kind.is_builtin()))
                .count(),
        )?;
        if limits.extension_index_memory_limit.is_none() {
            for (region_id, work) in &mut index_plans {
                Arc::make_mut(work).omit_extensions_for_budget(*region_id);
            }
        }
        // Each target authorizes its rows through its own reference. The source
        // scan reads one physical file for all holders, so a reference's
        // `owned_range` cannot be pushed into the scan: it would hide rows that
        // another holder of the same file must still receive.
        let mut authorizations = Vec::with_capacity(plan.sources.len());
        for file in &plan.sources {
            let id = file.file_id();
            let mut per_target = BTreeMap::new();
            for (region_id, target) in &plan.targets {
                let Some(input) = target.inputs.get(&id) else {
                    continue;
                };
                // `None` is the whole file, not "no opinion": it must stay visible
                // here so a row is never dropped while a holder still reads it.
                let filter = match input.owned_range.as_deref() {
                    Some(owned_range) => Some(OwnedRangeFilter::try_new(owned_range, &metadata)?),
                    None => None,
                };
                per_target.insert(*region_id, filter);
            }
            authorizations.push(per_target);
        }
        // Compute routing/version annotations on bounded reader batches, but
        // keep physical __sequence as the merge key. The annotations are not
        // persisted and fixed-position time/PK/sequence/op columns stay last.
        let fields = ["__compaction_region", "__compaction_sequence"]
            .into_iter()
            .map(|name| Arc::new(Field::new(name, DataType::UInt64, false)))
            .chain(schema.fields().iter().cloned())
            .collect::<Vec<_>>();
        let merge_schema = Arc::new(Schema::new(fields));
        Ok(Arc::new(Self {
            sources: plan.sources.clone(),
            authorizations,
            legacy_overrides,
            expected_rows,
            targets: plan.targets.clone(),
            routing_codec: mito_codec::row_converter::build_primary_key_codec(&metadata),
            metadata,
            scan_input,
            schema,
            merge_schema,
            partition_rule: plan.partition_rule.clone(),
            window: (
                Timestamp::new_second(plan.window_start),
                Timestamp::new_second(plan.window_start + plan.window_seconds),
            ),
            limits,
            index_plans,
            input_size,
            peak_group_bytes: AtomicU64::new(0),
            cancellation: context.cancellation.clone(),
            stop: CancellationToken::new(),
            counters,
        }))
    }

    pub(crate) fn cancel_on_drop(&self) -> tokio_util::sync::DropGuard {
        self.stop.clone().drop_guard()
    }

    pub(crate) fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    pub(crate) fn peak_group_bytes(&self) -> u64 {
        self.peak_group_bytes.load(Ordering::Relaxed)
    }

    /// One global merge closes leading (PK,time) groups. Only that group's
    /// versions need reordering after applying target-local admission sequences.
    /// This also supports field partitions and reversed installation orders.
    pub(crate) fn batches(
        self: Arc<Self>,
    ) -> std::pin::Pin<Box<dyn futures::Stream<Item = Result<SourceEvent>> + Send>> {
        use futures::TryStreamExt;
        Box::pin(async_stream::try_stream! {
            let streams = (0..self.sources.len())
                .map(|index| self.clone().source_batches(index))
                .collect();
            let mut merged =
                FlatMergeReader::new(self.merge_schema.clone(), streams, BATCH_SIZE, None).await?;
            let mut groups = KeyGroups::new(self.limits.group);
            while let Some(batch) = merged.next_batch().await? {
                self.check_cancelled()?;
                let complete = groups.push(batch)?;
                self.peak_group_bytes.fetch_max(groups.peak as u64, Ordering::Relaxed);
                if let Some(complete) = complete {
                    let mut fragments = self.clone().route_batches(complete);
                    while let Some(fragment) = fragments.try_next().await? { yield fragment; }
                }
            }
            if !groups.batches.is_empty() {
                let mut fragments = self.clone().route_batches(groups.batches);
                while let Some(fragment) = fragments.try_next().await? { yield fragment; }
            }
        })
    }

    fn route_batches(
        self: Arc<Self>,
        batches: Vec<RecordBatch>,
    ) -> std::pin::Pin<Box<dyn futures::Stream<Item = Result<SourceEvent>> + Send>> {
        Box::pin(async_stream::try_stream! {
            let router = self.clone();
            let mut routed = common_runtime::spawn_blocking_compact(move || router.route(batches))
                .await
                .context(crate::error::JoinSnafu)??;
            loop {
                let router = self.clone();
                let (event, next) = common_runtime::spawn_blocking_compact(move || {
                    let event = routed.next_fragment(&router)?;
                    Ok::<_, crate::error::Error>((event, routed))
                }).await.context(crate::error::JoinSnafu)??;
                routed = next;
                let Some(event) = event else { break; };
                yield event;
            }
        })
    }

    fn source_batches(self: Arc<Self>, index: usize) -> BoxedRecordBatchStream {
        Box::pin(async_stream::try_stream! {
            self.check_cancelled()?;
            let file = &self.sources[index];
            let mut raw_meta = file.clone();
            raw_meta.sequence = None;
            raw_meta.preserve_row_sequence = true;
            // A source is one physical file for every holder, and a reference's
            // `owned_range` authorizes rows for that holder only. This scan carries no
            // range and its expected metadata carries no partition expression, so the
            // reader builds no row filter at all: every physical row is visited exactly
            // once and keeps its physical position. `authorize` applies each target's
            // own reference afterwards.
            raw_meta.owned_range = None;
            let handle = FileHandle::new(raw_meta, Arc::new(NoopFilePurger));
            let input = self.scan_input.prune_file(
                &handle, PreFilterMode::All, &mut ReaderMetrics::default(),
            ).await?;
            let mut ranges = smallvec::SmallVec::new();
            input.build_ranges(-1, &mut ranges);
            let fetch_metrics = ParquetFetchMetrics::default();
            let mut read_rows = 0u64;
            let mut last_key = None;
            for range in ranges {
                let Some(mut reader) = range.flat_reader(None, Some(&fetch_metrics)).await? else {
                    continue;
                };
                while let Some(batch) = crate::read::scan_util::next_aligned_file_batch(
                    &range, &mut reader, None, false,
                ).await? {
                    self.check_cancelled()?;
                    let preparing = self.clone();
                    let (batch, previous, read) = common_runtime::spawn_blocking_compact(move || {
                        preparing.check_cancelled()?;
                        let batch = compact_dictionaries(batch)?;
                        let read = batch.num_rows() as u64;
                        let batch_bytes = batch.get_array_memory_size();
                        ensure!(
                            batch_bytes <= preparing.limits.arrow_batch_bytes,
                            MultiRegionCompactionResourceSnafu {
                                reason: format!(
                                    "Decoded source batch uses {} bytes, budget is {}",
                                    batch_bytes,
                                    preparing.limits.arrow_batch_bytes,
                                ),
                            }
                        );
                        preparing.validate_batch(&batch, &mut last_key)?;
                        let batch = preparing.annotate(batch, index)?;
                        Ok::<_, crate::error::Error>((batch, last_key, read))
                    }).await.context(crate::error::JoinSnafu)??;
                    last_key = previous;
                    read_rows += read;
                    self.counters.rows.fetch_add(batch.num_rows() as u64, Ordering::Relaxed);
                    yield batch;
                }
            }
            // Rows this scan read before any owner's reference drops a row. The footer
            // bounds what the object holds, so this is the counter that must match; an
            // admitted-row counter that equals the output would hide a silently
            // dropped row.
            self.counters
                .physical_rows
                .fetch_add(read_rows, Ordering::Relaxed);
            let store_bytes = fetch_metrics.data.lock()
                .map(|metrics| metrics.page_size_to_fetch_store)
                .map_err(|_| crate::error::UnexpectedSnafu {
                    reason: "Source fetch metrics lock poisoned",
                }.build())?;
            self.counters.store_page_bytes.fetch_add(store_bytes, Ordering::Relaxed);
            // The scan is physical, so it must cover the footer even when the
            // holders authorize only part of it; ownership is applied per target.
            let expected = self.expected_rows[index];
            if expected < 0 || read_rows != expected as u64 {
                Err(InvalidMultiRegionCompactionSnafu {
                    reason: "Shared source scan did not cover its complete footer row count",
                }
                .build())?;
            }
            self.counters.files.fetch_add(1, Ordering::Relaxed);
        })
    }

    fn validate_batch(
        &self,
        batch: &RecordBatch,
        previous: &mut Option<(Vec<u8>, i64, Reverse<u64>)>,
    ) -> Result<()> {
        let time = batch.column(time_index_column_index(batch.num_columns()));
        let sequences = batch
            .column(sequence_column_index(batch.num_columns()))
            .as_any()
            .downcast_ref::<UInt64Array>()
            .context(InvalidMultiRegionCompactionSnafu {
                reason: "Invalid sequence column",
            })?;
        ensure!(
            time.null_count() == 0 && sequences.null_count() == 0,
            InvalidMultiRegionCompactionSnafu {
                reason: "Null timestamp or sequence in source"
            }
        );
        let unit = self
            .metadata
            .time_index_column()
            .column_schema
            .data_type
            .as_timestamp()
            .context(InvalidMultiRegionCompactionSnafu {
                reason: "Time index is not a timestamp",
            })?
            .unit();
        for (row, &value) in timestamp_array_to_i64_slice(time).iter().enumerate() {
            let timestamp = Timestamp::new(value, unit);
            ensure!(
                timestamp >= self.window.0 && timestamp < self.window.1,
                InvalidMultiRegionCompactionSnafu {
                    reason: "Source row is outside the task window"
                }
            );
            let current = (
                key_at(batch, row)?.to_vec(),
                value,
                Reverse(sequences.value(row)),
            );
            ensure!(
                previous
                    .as_ref()
                    .is_none_or(|previous| *previous <= current),
                InvalidMultiRegionCompactionSnafu {
                    reason: "Source is not ordered after schema alignment"
                }
            );
            *previous = Some(current);
        }
        Ok(())
    }

    fn annotate(&self, batch: RecordBatch, index: usize) -> Result<RecordBatch> {
        // Evaluate masks before adding private columns, avoiding name collisions
        // and N-target masks over a potentially much larger equal-key group.
        let owners = self.row_owners(&batch)?;
        let (batch, owners) = self.authorize(batch, index, owners)?;
        let physical = batch
            .column(sequence_column_index(batch.num_columns()))
            .as_any()
            .downcast_ref::<UInt64Array>()
            .context(InvalidMultiRegionCompactionSnafu {
                reason: "Invalid sequence column",
            })?;
        let source = &self.sources[index];
        let mut sequences = Vec::with_capacity(owners.len());
        for (row, region) in owners.iter().enumerate() {
            // A routed row is only meaningful for a target that holds this source.
            let input = self.targets[region].inputs.get(&source.file_id()).context(
                InvalidMultiRegionCompactionSnafu {
                    reason: "A routed row belongs to a target that does not hold its source",
                },
            )?;
            sequences.push(
                if input.region_id != *region
                    || (!input.preserve_row_sequence && self.legacy_overrides[index])
                {
                    input
                        .sequence
                        .map(|value| value.get())
                        .unwrap_or_else(|| physical.value(row))
                } else {
                    physical.value(row)
                },
            );
        }
        let columns = [
            Arc::new(UInt64Array::from_iter_values(
                owners.iter().map(RegionId::as_u64),
            )) as ArrayRef,
            Arc::new(UInt64Array::from_iter_values(sequences)) as ArrayRef,
        ]
        .into_iter()
        .chain(batch.columns().iter().cloned())
        .collect();
        RecordBatch::try_new(self.merge_schema.clone(), columns).context(NewRecordBatchSnafu)
    }

    fn route(&self, batches: Vec<RecordBatch>) -> Result<RoutedBatch> {
        self.check_cancelled()?;
        let batch = concat_batches(&self.merge_schema, &batches).context(ComputeArrowSnafu)?;
        let owners = batch
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .context(InvalidMultiRegionCompactionSnafu {
                reason: "Missing routing annotation",
            })?;
        let sequences = batch
            .column(1)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .context(InvalidMultiRegionCompactionSnafu {
                reason: "Missing sequence annotation",
            })?;
        let mut group = 0usize;
        let mut rows = Vec::with_capacity(batch.num_rows());
        for row in 0..batch.num_rows() {
            if row > 0 && !same_key(&batch, row - 1, &batch, row)? {
                group += 1;
            }
            rows.push((
                RegionId::from_u64(owners.value(row)),
                group,
                Reverse(sequences.value(row)),
                row,
            ));
        }
        rows.sort_unstable();
        let mut columns = batch.columns()[2..].to_vec();
        let sequence_index = sequence_column_index(columns.len());
        columns[sequence_index] = batch.column(1).clone();
        let batch =
            RecordBatch::try_new(self.schema.clone(), columns).context(NewRecordBatchSnafu)?;
        Ok(RoutedBatch {
            batch,
            rows,
            offset: 0,
        })
    }

    /// Materialize only routing dependencies; merge and output retain encoded keys.
    fn routing_batch(&self, batch: &RecordBatch) -> Result<(RecordBatch, usize)> {
        let mut materialized_bytes = 0usize;
        let mut decoded = None;
        let mut fields = Vec::new();
        let mut arrays = Vec::new();
        for name in self.partition_rule.partition_columns() {
            let column =
                self.metadata
                    .column_by_name(name)
                    .context(InvalidMultiRegionCompactionSnafu {
                        reason: "Unknown partition column",
                    })?;
            let array = if let Some(array) = batch.column_by_name(name) {
                array.clone()
            } else {
                if decoded.is_none() {
                    decoded = Some(crate::sst::parquet::flat_format::decode_primary_keys(
                        self.routing_codec.as_ref(),
                        batch,
                    )?);
                }
                let array = decoded
                    .as_mut()
                    .context(InvalidMultiRegionCompactionSnafu {
                        reason: "Missing decoded routing key",
                    })?
                    .get_tag_column(column.column_id, None, &column.column_schema.data_type)?;
                materialized_bytes =
                    materialized_bytes.saturating_add(array.get_array_memory_size());
                array
            };
            fields.push(Field::new(name, array.data_type().clone(), true));
            arrays.push(array);
        }
        let options = datatypes::arrow::record_batch::RecordBatchOptions::new()
            .with_row_count(Some(batch.num_rows()));
        let routing =
            RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), arrays, &options)
                .context(NewRecordBatchSnafu)?;
        Ok((routing, materialized_bytes))
    }

    pub(super) fn row_owners(&self, batch: &RecordBatch) -> Result<Vec<RegionId>> {
        let (routing, materialized_bytes) = self.routing_batch(batch)?;
        ensure!(
            batch
                .get_array_memory_size()
                .saturating_add(materialized_bytes)
                <= self.limits.arrow_batch_bytes,
            MultiRegionCompactionResourceSnafu {
                reason: "Routing projection exceeds the task buffer budget"
            }
        );
        let batch = &routing;
        let rows = batch.num_rows();
        let masks = self
            .partition_rule
            .split_record_batch(batch)
            .context(crate::error::RouteMultiRegionSnafu)?;
        let mut owners = vec![None; rows];
        for (number, mask) in masks {
            ensure!(
                mask.array().len() == rows,
                InvalidMultiRegionCompactionSnafu {
                    reason: "Partition rule returned a mask with the wrong row count"
                }
            );
            let id = RegionId::new(self.metadata.region_id.table_id(), number);
            for (row, selected) in mask.array().iter().enumerate() {
                if selected == Some(true) {
                    ensure!(
                        owners[row].replace(id).is_none(),
                        InvalidMultiRegionCompactionSnafu {
                            reason: "Source row matches multiple target partitions"
                        }
                    );
                }
            }
        }
        self.resolve_unassigned(batch, &mut owners)?;
        owners
            .into_iter()
            .map(|owner| {
                owner.filter(|id| self.targets.contains_key(id)).context(
                    InvalidMultiRegionCompactionSnafu {
                        reason: "Partition rule selected a region outside the captured targets",
                    },
                )
            })
            .collect()
    }

    /// Drops the rows the owning target does not authorize.
    ///
    /// The scan reads the complete physical SST, so a row routed to a target may
    /// still be outside that target's own reference. Dropping it is only sound if
    /// it is invisible through *every* departing reference of the file: otherwise
    /// the compaction would retire a row that another holder - or the region this
    /// one replaces - can still read. Each dropped row is therefore checked against
    /// every holder, and a readable one fails the compaction instead of vanishing.
    fn authorize(
        &self,
        batch: RecordBatch,
        index: usize,
        owners: Vec<RegionId>,
    ) -> Result<(RecordBatch, Vec<RegionId>)> {
        let authorizations = &self.authorizations[index];
        if authorizations.is_empty() {
            return Ok((batch, owners));
        }
        let rows = batch.num_rows();
        // `None` records a reference that authorizes every physical row.
        let mut masks = Vec::with_capacity(authorizations.len());
        // Decoded once per batch and shared by every holder that needs it.
        let mut decoded = None;
        for (region, filter) in authorizations {
            let mask = match filter {
                None => None,
                Some(filter) => {
                    Some(filter.mask(&batch, self.routing_codec.as_ref(), &mut decoded)?)
                }
            };
            masks.push((*region, mask));
        }
        let mut keep = vec![true; rows];
        let mut dropped = false;
        for (row, owner) in owners.iter().enumerate() {
            let mask = masks
                .iter()
                .find(|(region, _)| region == owner)
                .map(|(_, mask)| mask)
                .context(InvalidMultiRegionCompactionSnafu {
                    reason: "A routed row's target does not describe the source file",
                })?;
            // A null comparison admits nothing, exactly like a region filter.
            if mask
                .as_ref()
                .is_none_or(|mask| mask.is_valid(row) && mask.value(row))
            {
                continue;
            }
            for (holder, other) in &masks {
                if holder == owner {
                    continue;
                }
                let visible = other
                    .as_ref()
                    .is_none_or(|other| other.is_valid(row) && other.value(row));
                ensure!(
                    !visible,
                    InvalidMultiRegionCompactionSnafu {
                        reason: format!(
                            "Row routed to region {owner} is outside its own reference but still readable through the departing reference of region {holder}"
                        ),
                    }
                );
            }
            keep[row] = false;
            dropped = true;
        }
        if !dropped {
            return Ok((batch, owners));
        }
        let owners = owners
            .into_iter()
            .zip(&keep)
            .filter_map(|(owner, keep)| keep.then_some(owner))
            .collect();
        let batch =
            filter_record_batch(&batch, &BooleanArray::from(keep)).context(ComputeArrowSnafu)?;
        Ok((batch, owners))
    }

    fn resolve_unassigned(
        &self,
        batch: &RecordBatch,
        owners: &mut [Option<RegionId>],
    ) -> Result<()> {
        if owners.iter().all(Option::is_some) {
            return Ok(());
        }
        let columns = self
            .partition_rule
            .partition_columns()
            .iter()
            .map(|name| {
                let array =
                    batch
                        .column_by_name(name)
                        .context(InvalidMultiRegionCompactionSnafu {
                            reason: "Partition column missing from the source batch",
                        })?;
                datatypes::vectors::Helper::try_into_vector(array.clone())
                    .context(crate::error::ConvertVectorSnafu)
            })
            .collect::<Result<Vec<_>>>()?;
        for (row, owner) in owners
            .iter_mut()
            .enumerate()
            .filter(|(_, owner)| owner.is_none())
        {
            let values = columns
                .iter()
                .map(|column| column.get(row))
                .collect::<Vec<_>>();
            let number = self
                .partition_rule
                .find_region(&values)
                .context(crate::error::RouteMultiRegionSnafu)?;
            *owner = Some(RegionId::new(self.metadata.region_id.table_id(), number));
        }
        Ok(())
    }

    fn check_cancelled(&self) -> Result<()> {
        ensure!(
            !self.stop.is_cancelled() && !self.cancellation.is_cancelled(),
            crate::error::CompactionCancelledSnafu
        );
        Ok(())
    }
}

/// Carries only the trailing equal (PK,time) group. Complete groups can be
/// routed immediately; EOF closes the remaining group without another scan.
struct KeyGroups {
    batches: Vec<RecordBatch>,
    bytes: usize,
    peak: usize,
    limit: usize,
}

impl KeyGroups {
    fn new(limit: usize) -> Self {
        Self {
            batches: Vec::new(),
            bytes: 0,
            peak: 0,
            limit,
        }
    }

    fn push(&mut self, batch: RecordBatch) -> Result<Option<Vec<RecordBatch>>> {
        let tail = trailing_group_start(&batch)?;
        let same_tail = self
            .batches
            .last()
            .map(|previous| {
                same_key(
                    previous,
                    previous.num_rows() - 1,
                    &batch,
                    batch.num_rows() - 1,
                )
            })
            .transpose()?
            .unwrap_or(false);
        let complete = if (!same_tail && !self.batches.is_empty()) || tail > 0 {
            if tail > 0 {
                self.retain(batch.slice(0, tail))?;
            }
            self.bytes = 0;
            Some(std::mem::take(&mut self.batches))
        } else {
            None
        };
        self.retain(batch.slice(tail, batch.num_rows() - tail))?;
        Ok(complete)
    }

    fn retain(&mut self, batch: RecordBatch) -> Result<()> {
        self.bytes = self
            .bytes
            .saturating_add(batch.get_array_memory_size() + std::mem::size_of::<RecordBatch>());
        ensure!(
            self.bytes <= self.limit,
            MultiRegionCompactionResourceSnafu {
                reason: "Equal-key version group exceeds the task buffer budget"
            }
        );
        self.peak = self.peak.max(self.bytes);
        self.batches.push(batch);
        Ok(())
    }
}

fn trailing_group_start(batch: &RecordBatch) -> Result<usize> {
    let last = batch.num_rows() - 1;
    let mut start = last;
    while start > 0 && same_key(batch, start - 1, batch, last)? {
        start -= 1;
    }
    Ok(start)
}

fn same_key(
    left: &RecordBatch,
    left_row: usize,
    right: &RecordBatch,
    right_row: usize,
) -> Result<bool> {
    let left_time =
        timestamp_array_to_i64_slice(left.column(time_index_column_index(left.num_columns())))
            [left_row];
    let right_time =
        timestamp_array_to_i64_slice(right.column(time_index_column_index(right.num_columns())))
            [right_row];
    Ok(left_time == right_time && key_at(left, left_row)? == key_at(right, right_row)?)
}

/// A selected batch must not pin dictionaries for a whole row group or version
/// group. Casting through the value type compacts both tag and PK dictionaries.
fn compact_dictionaries(batch: RecordBatch) -> Result<RecordBatch> {
    let columns = batch
        .columns()
        .iter()
        .map(|array| match array.data_type() {
            DataType::Dictionary(key, values) if **key == DataType::UInt32 => match **values {
                DataType::Utf8 => compact_dictionary::<Utf8Type>(array),
                DataType::Binary => compact_dictionary::<BinaryType>(array),
                _ => Ok(array.clone()),
            },
            _ => Ok(array.clone()),
        })
        .collect::<Result<Vec<_>>>()?;
    RecordBatch::try_new(batch.schema(), columns).context(NewRecordBatchSnafu)
}

fn compact_dictionary<T: ByteArrayType>(array: &ArrayRef) -> Result<ArrayRef> {
    let decoded = cast(array, &T::DATA_TYPE).context(ComputeArrowSnafu)?;
    let values = decoded
        .as_any()
        .downcast_ref::<GenericByteArray<T>>()
        .context(InvalidMultiRegionCompactionSnafu {
            reason: "Invalid decoded dictionary",
        })?;
    let mut builder = GenericByteDictionaryBuilder::<UInt32Type, T>::with_capacity(
        values.len(),
        values.len(),
        values.value_data().len(),
    );
    for value in values.iter() {
        if let Some(value) = value {
            builder.append(value).context(ComputeArrowSnafu)?;
        } else {
            builder.append_null();
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn key_at(batch: &RecordBatch, row: usize) -> Result<&[u8]> {
    let keys = batch
        .column(primary_key_column_index(batch.num_columns()))
        .as_any()
        .downcast_ref::<PrimaryKeyArray>()
        .context(InvalidMultiRegionCompactionSnafu {
            reason: "Invalid primary-key column",
        })?;
    let values = keys
        .values()
        .as_any()
        .downcast_ref::<BinaryArray>()
        .context(InvalidMultiRegionCompactionSnafu {
            reason: "Invalid primary-key dictionary",
        })?;
    let index = keys.key(row).context(InvalidMultiRegionCompactionSnafu {
        reason: "Null internal primary key",
    })?;
    ensure!(
        !values.is_null(index),
        InvalidMultiRegionCompactionSnafu {
            reason: "Null internal primary-key value"
        }
    );
    Ok(values.value(index))
}

fn admitted_index_threshold(configured: Option<usize>, limit: usize) -> MemoryThreshold {
    MemoryThreshold::Size(ReadableSize(configured.unwrap_or(limit).min(limit) as u64))
}
