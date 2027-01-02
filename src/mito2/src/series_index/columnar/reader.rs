// Copyright 2023 Greptime Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Lazy range reads with per-stream traversal and dictionary predicate evaluation.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, LazyLock};
use std::time::Instant;

use common_recordbatch::filter::SimpleFilterEvaluator;
use common_time::Timestamp;
use datafusion_common::ScalarValue;
use datatypes::arrow::array::{
    Array, ArrayRef, BooleanArray, DictionaryArray, StringArray, UInt32Array, UInt64Array,
    new_null_array,
};
use datatypes::arrow::datatypes::{DataType, Field, Schema, SchemaRef, UInt32Type};
use datatypes::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datatypes::value::{Value, ValueRef};
use futures::TryStreamExt;
use futures::stream::BoxStream;
use mito_codec::row_converter::{SparseOffsetsCache, SparsePrimaryKeyCodec};
use object_store::ObjectStore;
use snafu::ResultExt;
use tokio::sync::Semaphore;

use crate::cache::columnar::{
    self as metadata_cache, MetadataIdentity, NarthexCache, NarthexPartKey, ObjectReader, PartArea,
    SliceKind,
};
use crate::error::{Error, JoinSnafu, NewRecordBatchSnafu, OpenDalSnafu, RecordBatchSnafu, Result};
use crate::metrics::columnar_timer;
use crate::read::scan_util::{PartitionMetrics, SeriesReadMetrics, SourceIoRef};
use crate::read::stream::AbortOnDrop;
use crate::series_index::columnar::codec::{self, Dictionary};
use crate::series_index::columnar::metadata::{self, Block, Column, Page, PageReference, Trailer};
use crate::series_index::columnar::{
    Catalog, Part, Tag, TimeBounds, VERSION, catalog, invalid, require, unsupported,
};
use crate::series_index::format::{self, FormatReader, SeriesReadRequest};
use crate::series_index::identity::ExactSeriesKey;
use crate::series_index::{
    MAX_TS_COLUMN, MIN_TS_COLUMN, MetricSeriesId, ROW_COUNT_COLUMN, TABLE_ID_COLUMN, TSID_COLUMN,
};
use crate::sst::file::{FileFormat, FileHandle, FileTimeRange};
use crate::sst::location;

#[derive(Clone)]
pub(crate) struct ColumnarReader {
    store: ObjectStore,
    prefix: String,
    manifest: Arc<Catalog>,
    schema: SchemaRef,
    cache: Option<NarthexCache>,
    handle: FileHandle,
}
impl ColumnarReader {
    /// Present newly added labels as absent. Block descriptors still use the on-disk schema.
    pub(crate) fn adapt_tags(
        &mut self,
        metadata: &store_api::metadata::RegionMetadata,
    ) -> Result<()> {
        let mut fields = self.schema.fields().to_vec();
        {
            let present: HashSet<&str> = self
                .schema
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect();
            for column in metadata.primary_key_columns().skip(2) {
                if present.contains(column.column_schema.name.as_str()) {
                    continue;
                }
                require(
                    column.column_schema.is_nullable()
                        && column.column_schema.default_constraint().is_none(),
                    "missing series tag must be nullable without a default",
                )?;
                fields.push(Arc::new(crate::sst::with_field_id(
                    Field::new(&column.column_schema.name, DataType::Utf8, true),
                    column.column_id,
                )));
            }
        }
        self.schema = Arc::new(Schema::new(fields));
        crate::series_index::format::validate_series_schema(&self.schema, metadata)
    }

    pub(crate) async fn open_cached(
        store: ObjectStore,
        handle: FileHandle,
        region_dir: &str,
        cache: Option<NarthexCache>,
    ) -> Result<Self> {
        Self::open_for_scan(store, handle, region_dir, cache, None).await
    }

    /// Attributes catalog reads to the scan that initializes the descriptor.
    pub(crate) async fn open_for_scan(
        store: ObjectStore,
        handle: FileHandle,
        region_dir: &str,
        cache: Option<NarthexCache>,
        metrics: Option<PartitionMetrics>,
    ) -> Result<Self> {
        let identity = MetadataIdentity::SeriesCatalog(handle.meta_ref().file_id);
        let prefix = location::narthex_series_index_dir(region_dir, handle.meta_ref().file_id);
        let loader_store = store.clone();
        let loader_handle = handle.clone();
        let loader_cache = cache.clone();
        let region_dir = region_dir.to_owned();
        let descriptor = metadata_cache::load(
            cache.as_ref(),
            identity,
            |(manifest, schema): &(Arc<Catalog>, SchemaRef)| {
                manifest.retained_size()
                    + 8 * std::mem::size_of::<usize>()
                    + std::mem::size_of::<datatypes::arrow::datatypes::Schema>()
                    + schema
                        .fields()
                        .iter()
                        .map(|field| field.size() + std::mem::size_of::<usize>())
                        .sum::<usize>()
            },
            move || async move {
                let mut reporter = SeriesReadMetrics::for_scan(metrics.as_ref());
                let reader = Self::open_descriptor(
                    loader_store,
                    loader_handle,
                    &region_dir,
                    loader_cache.as_ref(),
                    reporter.source_io(),
                )
                .await?;
                Ok((reader.manifest, reader.schema))
            },
        )
        .await?;
        let file = handle.meta_ref();
        let FileFormat::NarthexSeriesIndex(index) = &file.format else {
            return Err(invalid("expected Narthex series file"));
        };
        require(
            file.time_range.0 <= file.time_range.1,
            "invalid series SST time range",
        )?;
        let trailer = descriptor.0.final_trailer;
        let total_size = descriptor
            .0
            .files
            .iter()
            .try_fold(0u64, |total, part| total.checked_add(part.file_size));
        require(
            total_size == Some(file.file_size),
            "series part sizes do not match file size",
        )?;
        require(
            index.parts.iter().map(|part| part.file_size).eq(descriptor
                .0
                .files
                .iter()
                .map(|part| part.file_size))
                && trailer.file_length - trailer.catalog_start()? == index.catalog_tail_size,
            "series catalog does not match inventory",
        )?;
        Ok(Self {
            store,
            prefix,
            handle,
            manifest: descriptor.0.clone(),
            schema: descriptor.1.clone(),
            cache,
        })
    }

    #[cfg(test)]
    pub(crate) async fn open(
        store: ObjectStore,
        handle: FileHandle,
        region_dir: &str,
    ) -> Result<Self> {
        Self::open_cached(store, handle, region_dir, None).await
    }

    #[cfg(test)]
    pub(crate) fn catalog(&self) -> &Catalog {
        &self.manifest
    }

    async fn open_descriptor(
        store: ObjectStore,
        handle: FileHandle,
        region_dir: &str,
        cache: Option<&NarthexCache>,
        io: Option<SourceIoRef>,
    ) -> Result<Self> {
        let file = handle.meta_ref();
        let FileFormat::NarthexSeriesIndex(index) = &file.format else {
            return Err(invalid("expected Narthex series file"));
        };
        let prefix = location::narthex_series_index_dir(region_dir, file.file_id);
        let (ordinal, part) = index
            .parts
            .iter()
            .enumerate()
            .next_back()
            .ok_or_else(|| invalid("missing final series part"))?;
        let part_id = u32::try_from(ordinal).map_err(|_| invalid("too many series parts"))?;
        let size = part.file_size;
        let trailer_start = size
            .checked_sub(metadata::TRAILER_SIZE)
            .ok_or_else(|| invalid("series part is too small for its trailer"))?;
        let start = size
            .checked_sub(index.catalog_tail_size)
            .filter(|&start| (metadata::HEADER_SIZE..trailer_start).contains(&start))
            .ok_or_else(|| invalid("series catalog outside part"))?;
        let path = location::narthex_part_path(&prefix, ordinal, "series");
        let object = ObjectReader::open(
            cache,
            Some(&handle),
            crate::cache::file_cache::FileType::Series(part_id),
            &store,
            &path,
            size,
        )
        .await?
        .with_io(io);
        let (header, tail) = futures::try_join!(
            object.read(SliceKind::Metadata, 0..metadata::HEADER_SIZE),
            async {
                if index.catalog_tail_size <= catalog::IO_CHUNK {
                    object
                        .read(SliceKind::Metadata, start..size)
                        .await
                        .map(Some)
                } else {
                    Ok(None)
                }
            }
        )
        .context(OpenDalSnafu)?;
        let version = metadata::validate_header(&header)?;
        let tail = tail.map(|tail| (start, tail));
        let reader = catalog::CatalogReader {
            reader: &object,
            tail,
        };
        let trailer = Trailer::decode(&reader.read(trailer_start..size).await?, size)?;
        require(
            trailer.catalog_start()? == start
                && trailer.generation == file.file_id
                && trailer.part_id == part_id
                && trailer.metadata_size > 0,
            "series final trailer does not match inventory",
        )?;
        let mapping_end = start + trailer.mapping_size;
        let descriptor = reader
            .descriptor(mapping_end..mapping_end + trailer.metadata_size)
            .await?;
        require(
            descriptor.time_bounds.is_some() == (version == VERSION)
                && descriptor
                    .time_bounds
                    .is_none_or(|bounds| bounds.granularity > 0),
            "series descriptor does not match file version",
        )?;
        let tags = reader.mapping(start..mapping_end).await?;
        let mut manifest = Catalog {
            generation: file.file_id,
            tags,
            files: descriptor.parts,
            final_trailer: trailer,
            time_bounds: descriptor.time_bounds,
        };
        let mut names = HashSet::from([
            TABLE_ID_COLUMN,
            TSID_COLUMN,
            ROW_COUNT_COLUMN,
            MIN_TS_COLUMN,
            MAX_TS_COLUMN,
        ]);
        let mut ids = HashSet::new();
        for tag in &manifest.tags {
            use store_api::storage::consts::ReservedColumnId;
            require(
                names.insert(tag.name.as_ref())
                    && ids.insert(tag.column_id)
                    && tag.column_id != ReservedColumnId::table_id()
                    && tag.column_id != ReservedColumnId::tsid(),
                "duplicate series tag name/id",
            )?;
        }
        require(
            manifest.files.len() == index.parts.len(),
            "series part count mismatch",
        )?;
        let mut previous = None;
        let single_part = manifest.files.len() == 1;
        for (ordinal, part) in manifest.files.iter_mut().enumerate() {
            part.part_id = u32::try_from(ordinal).map_err(|_| invalid("too many series parts"))?;
            part.file_size = index.parts[ordinal].file_size;
            require(
                part.first <= part.last
                    && (part.num_series > 0 || single_part && trailer.depth == 0),
                "invalid series part entry",
            )?;
            if let Some(last) = previous {
                require(last <= part.first, "unordered series parts")?;
            }
            previous = Some(part.last);
        }
        require(
            (trailer.root.first, trailer.root.last)
                == (manifest.files[ordinal].first, manifest.files[ordinal].last)
                && (trailer.depth == 0) == (manifest.files[ordinal].num_series == 0),
            "series final part/root bounds mismatch",
        )?;
        Ok(Self {
            store,
            prefix,
            schema: manifest.schema(),
            cache: None,
            manifest: Arc::new(manifest),
            handle,
        })
    }
}

impl FormatReader for ColumnarReader {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn read(&self, request: SeriesReadRequest) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let schema = self.schema();
        let positions = format::column_positions(&schema);
        let mut projection = Vec::with_capacity(request.projection.len());
        for name in &request.projection {
            let index = positions
                .get(name.as_str())
                .ok_or_else(|| invalid(format!("unknown series projection {name}")))?;
            projection.push(*index);
        }
        let projected_names = Arc::new(request.projection.iter().cloned().collect::<HashSet<_>>());
        for filter in &request.filters {
            if !positions.contains_key(filter.column_name()) {
                return Err(invalid(format!(
                    "unknown series filter {}",
                    filter.column_name()
                )));
            }
        }
        let mut projected = schema
            .project(&projection)
            .map_err(|e| invalid(format!("series projection: {e}")))?;
        if request.dictionary_labels {
            projected = dictionary_labels(&projected);
        }
        let projected = Arc::new(projected);
        // Rounding the scan bounds outward into the file unit can only keep more series.
        // Files without bounds are never pruned.
        let time_range =
            self.manifest
                .time_bounds
                .zip(request.time_range)
                .map(|(bounds, range)| {
                    (
                        bounds,
                        range
                            .start()
                            .and_then(|t| t.convert_to(bounds.unit))
                            .map(|t| t.value()),
                        range
                            .end()
                            .and_then(|t| t.convert_to_ceil(bounds.unit))
                            .map(|t| t.value()),
                    )
                });
        let projection = Arc::new(projection);
        let request = Arc::new(request);
        let mut leaves = self.leaf_pages(LeafRead::Query(request.clone()));
        Ok(Box::pin(async_stream::try_stream! {
            let mut reporter = SeriesReadMetrics::for_scan(request.metrics.as_ref());
            let metrics = &mut reporter.data;
            let (sender, mut pages) = tokio::sync::mpsc::channel(PAGE_READ_AHEAD);
            let leaves = common_runtime::spawn_query(async move {
                while let Some(page) = leaves.try_next().await? {
                    if sender.send(page).await.is_err() {
                        break;
                    }
                }
                Ok::<_, Error>(())
            });
            let _abort_leaves = AbortOnDrop(leaves.abort_handle());
            let mut selected = VecDeque::new();
            // The read-ahead spans pages because a page may hold a single block: the descriptors of
            // a block with thousands of tags fill it.
            let mut blocks = VecDeque::new();
            loop {
                while blocks.len() < BLOCK_READ_AHEAD {
                    if selected.is_empty() {
                        // Wait for a page only if there is no block to consume meanwhile.
                        let page = if blocks.is_empty() {
                            pages.recv().await
                        } else {
                            pages.try_recv().ok()
                        };
                        let Some((area, page)) = page else { break; };
                        for (i, block) in page.blocks()?.iter().enumerate() {
                            if matches_range(block.first_id(), block.last_id(), &request)
                                && matches_statistics(block, &request.filters)
                            {
                                selected.push_back((area.clone(), page.clone(), i));
                            }
                        }
                        continue;
                    }
                    // The next block is always read. Those after it need a permit.
                    let permit = if blocks.is_empty() {
                        None
                    } else {
                        match READ_AHEAD_PERMITS.try_acquire() {
                            Ok(permit) => Some(permit),
                            Err(_) => break,
                        }
                    };
                    let Some((area, page, i)) = selected.pop_front() else { break; };
                    let (request, projected, projection, projected_names) = (
                        request.clone(),
                        projected.clone(),
                        projection.clone(),
                        projected_names.clone(),
                    );
                    // A block load can hold a cache initializer that other queries wait on.
                    // It runs in a task so that a paused stream cannot stall them.
                    let task = common_runtime::spawn_query(async move {
                        let mut reporter = SeriesReadMetrics::for_scan(request.metrics.as_ref());
                        let metrics = &mut reporter.data;
                        let block = &page.blocks()?[i];
                        metrics.series_blocks_read += 1;
                        metrics.series_rows_examined += u64::from(block.rows);
                        let Some(mut output) = read_block(&area, block, &request, &projection, &projected_names, time_range, projected, metrics).await? else {
                            return Ok(None);
                        };
                        let first = output.next_measured(metrics)?;
                        Ok::<_, Error>(first.map(|batch| (batch, output)))
                    });
                    let abort = AbortOnDrop(task.abort_handle());
                    blocks.push_back((task, abort, permit));
                }
                let Some((task, _abort, _permit)) = blocks.pop_front() else { break; };
                if let Some((batch, mut output)) = task.await.context(JoinSnafu)?? {
                    let mut next = Some(batch);
                    while let Some(batch) = next {
                        metrics.series_rows_output += batch.num_rows() as u64;
                        yield batch;
                        next = output.next_measured(metrics)?;
                    }
                }
            }
            // The channel also closes when reading a page fails.
            leaves.await.context(JoinSnafu)??;
        }))
    }
}

/// One validated input block. Only physically present columns are held, in the
/// label-name order used to build canonical sparse keys, not file ordinal order.
#[derive(Default)]
pub(crate) struct MergeBlock {
    pub(crate) table_id: u32,
    pub(crate) tsids: Vec<u64>,
    pub(crate) counts: Vec<u64>,
    pub(crate) tags: Vec<(Tag, Dictionary)>,
    bounds: Option<(TimeBounds, Vec<u64>, Vec<u64>)>,
    file_range: FileTimeRange,
}

impl MergeBlock {
    /// Version 1 has no per-series bounds and inherits the source file's range.
    pub(crate) fn time_range(&self, row: usize) -> FileTimeRange {
        match &self.bounds {
            Some((bounds, mins, maxs)) => (
                Timestamp::new(bounds.value(mins[row] as i64), bounds.unit),
                Timestamp::new(bounds.value(maxs[row] as i64), bounds.unit),
            ),
            None => self.file_range,
        }
    }

    fn partition_batch(&self, schema: &SchemaRef) -> Result<RecordBatch> {
        let rows = self.tsids.len();
        let columns = schema
            .fields()
            .iter()
            .map(|field| -> ArrayRef {
                match field.name().as_str() {
                    TABLE_ID_COLUMN => Arc::new(UInt32Array::from(vec![self.table_id; rows])),
                    TSID_COLUMN => Arc::new(UInt64Array::from(self.tsids.clone())),
                    name => {
                        let Some((_, dict)) =
                            self.tags.iter().find(|(tag, _)| tag.name.as_ref() == name)
                        else {
                            return Arc::new(StringArray::new_null(rows));
                        };
                        Arc::new(StringArray::from_iter(
                            dict.codes.iter().map(|&code| dict.value(code)),
                        ))
                    }
                }
            })
            .collect();
        RecordBatch::try_new_with_options(
            schema.clone(),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )
        .context(NewRecordBatchSnafu)
    }

    /// Re-encodes the sparse key of one row, exactly as the sample file stores it.
    pub(crate) fn sparse_key(&self, row: usize) -> Result<Vec<u8>> {
        let codec = SparsePrimaryKeyCodec::schemaless();
        let mut key = Vec::new();
        codec
            .encode_internal(self.table_id, self.tsids[row], &mut key)
            .map_err(|error| invalid(error.to_string()))?;
        codec
            .encode_to_vec(
                self.labels(row)
                    .map(|(id, value)| (id, ValueRef::String(value))),
                &mut key,
            )
            .map_err(|error| invalid(error.to_string()))?;
        Ok(key)
    }

    /// Byte lengths of `labels(row)`.
    pub(crate) fn label_lens(&self, row: usize) -> impl Iterator<Item = usize> {
        self.tags
            .iter()
            .filter_map(move |(_, dict)| dict.value_len(dict.codes[row]))
    }

    /// The sparse key omits nulls but includes empty strings.
    pub(crate) fn labels(&self, row: usize) -> impl Iterator<Item = (u32, &str)> {
        self.tags.iter().filter_map(move |(tag, dict)| {
            let label = dict.label(row)?;
            Some((tag.column_id, label))
        })
    }
}

impl ColumnarReader {
    /// Streams exact sparse keys for consumers that also merge encoded sample keys.
    pub(crate) fn read_full_keys(
        &self,
        file_range: FileTimeRange,
    ) -> BoxStream<'static, Result<(ExactSeriesKey, u64, Timestamp, Timestamp)>> {
        self.read_partition_keys(file_range, None)
    }

    /// Evaluate the partition on just its tag columns before encoding sparse keys.
    pub(crate) fn read_partition_keys(
        &self,
        file_range: FileTimeRange,
        partition: Option<crate::sst::file::PartitionExprRef>,
    ) -> BoxStream<'static, Result<(ExactSeriesKey, u64, Timestamp, Timestamp)>> {
        let schema = self.schema.clone();
        let mut blocks = self.read_merge_blocks(file_range);
        Box::pin(async_stream::try_stream! {
            let filter = partition.map(|rule| {
                let mut names = HashSet::new();
                rule.collect_column_names(&mut names);
                let fields = schema.fields().iter()
                    .filter(|field| field.name() != ROW_COUNT_COLUMN && names.contains(field.name()))
                    .cloned().collect::<Vec<_>>();
                let schema = Arc::new(Schema::new(fields));
                let expr = rule.try_as_physical_expr(&schema).map_err(|e| invalid(e.to_string()))?;
                Ok::<_, crate::error::Error>((schema, expr))
            }).transpose()?;
            let codec = SparsePrimaryKeyCodec::schemaless();
            let mut offsets = SparseOffsetsCache::new();
            let mut encoded = Vec::new();
            while let Some(block) = blocks.try_next().await? {
                let mask = if let Some((schema, expr)) = &filter {
                    let batch = block.partition_batch(schema)?;
                    Some(expr.evaluate(&batch).and_then(|value| value.into_array(batch.num_rows()))
                        .map_err(|e| invalid(e.to_string()))?)
                } else { None };
                let mask = mask.as_ref().map(|array| array.as_any().downcast_ref::<BooleanArray>()
                    .ok_or_else(|| invalid("expected boolean series partition filter"))).transpose()?;
                for (row, &tsid) in block.tsids.iter().enumerate() {
                    if mask.is_some_and(|mask| mask.is_null(row) || !mask.value(row)) {
                        continue;
                    }
                    let (min, max) = block.time_range(row);
                    encoded.clear();
                    codec.encode_internal(block.table_id, tsid, &mut encoded)
                        .map_err(|error| invalid(error.to_string()))?;
                    let labels = block.labels(row).map(|(id, label)| (id, ValueRef::String(label)));
                    codec.encode_to_vec(labels, &mut encoded)
                        .map_err(|error| invalid(error.to_string()))?;
                    yield (ExactSeriesKey::from_sparse_key(&encoded, &mut offsets)?, block.counts[row], min, max);
                }
            }
        })
    }

    /// Reads consecutive chunks in windows within each part's [`PartArea::bounds`].
    /// Local merges reuse resident pages and batch misses within each window.
    /// A cold window is one contiguous range. The object reader can split it
    /// into several requests or read a small part's payload with its framing.
    pub(crate) fn read_merge_blocks(
        &self,
        file_range: FileTimeRange,
    ) -> BoxStream<'static, Result<MergeBlock>> {
        let mut pages = self.leaf_pages(LeafRead::Merge);
        let manifest = self.manifest.clone();
        Box::pin(async_stream::try_stream! {
            let mut reporter = SeriesReadMetrics::for_scan(None);
            let metrics = &mut reporter.data;
            // The area arrives with the stream, so the window is created on the first page
            // and replaced when the traversal moves to the next part.
            let mut window: Option<PayloadWindow> = None;
            while let Some((area, page)) = pages.try_next().await? {
                let window = window.get_or_insert_with(|| PayloadWindow::new(area.clone()));
                if window.part_id() != area.part_id() {
                    *window = PayloadWindow::new(area.clone());
                }
                for block in page.blocks()? {
                    let mut tsids = None;
                    let mut counts = None;
                    let mut mins = None;
                    let mut maxs = None;
                    // Block metadata lists only physically present tag chunks.
                    let mut tags = Vec::new();
                    // One forward pass in descriptor order: chunk offsets increase, so the
                    // window cursor never has to move backwards.
                    for column in &block.columns {
                        match column.name.as_ref() {
                            TSID_COLUMN => {
                                tsids = Some(window.integers(column, block, metrics).await?)
                            }
                            ROW_COUNT_COLUMN => {
                                counts = Some(window.integers(column, block, metrics).await?)
                            }
                            MIN_TS_COLUMN => {
                                mins = Some(window.integers(column, block, metrics).await?)
                            }
                            MAX_TS_COLUMN => {
                                maxs = Some(window.integers(column, block, metrics).await?)
                            }
                            _ => {
                                let Some(ordinal) = column.ordinal else { continue };
                                let tag = &manifest.tags[ordinal as usize];
                                let decoded = window.decode(column, block, metrics).await?;
                                let Decoded::Strings(dictionary) = decoded else {
                                    Err(invalid("expected a series tag dictionary"))?
                                };
                                tags.push((tag.clone(), dictionary));
                            }
                        }
                    }
                    let tsids = tsids
                        .ok_or_else(|| invalid(format!("missing integer column {TSID_COLUMN}")))?;
                    let counts = counts.ok_or_else(|| {
                        invalid(format!("missing integer column {ROW_COUNT_COLUMN}"))
                    })?;
                    let bounds = match manifest.time_bounds {
                        Some(time_bounds) => {
                            let mins = mins.ok_or_else(|| {
                                invalid(format!("missing integer column {MIN_TS_COLUMN}"))
                            })?;
                            let maxs = maxs.ok_or_else(|| {
                                invalid(format!("missing integer column {MAX_TS_COLUMN}"))
                            })?;
                            check_time_bounds(&mins, &maxs)?;
                            Some((time_bounds, mins, maxs))
                        }
                        None => None,
                    };
                    tags.sort_unstable_by(|(a, _), (b, _)| a.name.cmp(&b.name));
                    yield MergeBlock { table_id: block.table_id, tsids, counts, tags, bounds, file_range };
                }
            }
        })
    }

    /// Traverses validated metadata pages in SST order for queries and merges.
    fn leaf_pages(&self, read: LeafRead) -> BoxStream<'static, Result<(PartArea, Arc<Page>)>> {
        let reader = self.clone();
        Box::pin(async_stream::try_stream! {
            let mut reporter = SeriesReadMetrics::for_scan(match &read {
                LeafRead::Query(request) => request.metrics.as_ref(),
                LeafRead::Merge => None,
            });
            let io = reporter.source_io();
            let metrics = &mut reporter.data;
            for part in &reader.manifest.files {
                if part.num_series == 0 || !read.includes(part) {
                    continue;
                }
                metrics.series_parts += 1;
                let timer = columnar_timer(&mut metrics.columnar_series_metadata_wall);
                let opened = reader.open_part(part, io.clone()).await?;
                drop(timer);
                let mut pages = read.cursor(&opened.root);
                let mut validator = LeafValidator::new(opened.area.bounds().end);
                while let Some(page) = pages.next(&reader, &opened, metrics).await? {
                    validator.validate(&page, metrics)?;
                    yield (opened.area.clone(), page);
                }
                if read.covers_all_rows() {
                    require(
                        validator.observed_rows == part.num_series,
                        "series part row count mismatch",
                    )?;
                }
            }
        })
    }

    /// Resolves this handle's location even if the catalog was cached from another store.
    async fn open_part(&self, part: &Part, io: Option<SourceIoRef>) -> Result<OpenedPart> {
        let cache = &self.cache;
        let manifest = &self.manifest;
        let time_bounds = manifest.time_bounds.is_some();
        let path = location::narthex_part_path(&self.prefix, part.part_id as usize, "series");
        let size = part.file_size;
        let object = NarthexPartKey {
            samples_location: None,
            generation: manifest.generation,
            part_id: part.part_id,
        };
        let reader = ObjectReader::open(
            cache.as_ref(),
            Some(&self.handle),
            crate::cache::file_cache::FileType::Series(part.part_id),
            &self.store,
            &path,
            size,
        )
        .await?
        .with_io(io);
        let trailer = if manifest.final_trailer.part_id == part.part_id {
            Arc::new(manifest.final_trailer)
        } else {
            let framing_reader = reader.clone();
            let metadata_part = object.clone();
            metadata_cache::load(
                cache.as_ref(),
                MetadataIdentity::SeriesTrailer(object.clone()),
                |_| std::mem::size_of::<Trailer>(),
                move || read_nonfinal_trailer(framing_reader, size, metadata_part, time_bounds),
            )
            .await?
        };
        require(
            trailer.file_length == size
                && (trailer.root.first, trailer.root.last) == (part.first, part.last),
            "series part/root bounds mismatch",
        )?;
        let area = PartArea::new(
            reader.clone(),
            cache.clone(),
            object.clone(),
            metadata::HEADER_SIZE..trailer.payload_end,
            SliceKind::Index,
        );
        let root = load_metadata_page(
            cache.as_ref(),
            &reader,
            object.clone(),
            &trailer.root,
            trailer.depth,
            trailer.payload_end,
            manifest,
        )
        .await?;

        Ok(OpenedPart {
            reader,
            object,
            area,
            root,
        })
    }
}

async fn read_nonfinal_trailer(
    reader: ObjectReader,
    size: u64,
    part: NarthexPartKey,
    time_bounds: bool,
) -> Result<Trailer> {
    let trailer_start = size
        .checked_sub(metadata::TRAILER_SIZE)
        .filter(|&start| start >= metadata::HEADER_SIZE)
        .ok_or_else(|| invalid("series part is too small for its header and trailer"))?;
    let framing = reader
        .fetch(
            SliceKind::Metadata,
            vec![0..metadata::HEADER_SIZE, trailer_start..size],
        )
        .await
        .context(OpenDalSnafu)?;
    require(
        framing.len() == 2
            && framing[0].len() as u64 == metadata::HEADER_SIZE
            && framing[1].len() as u64 == metadata::TRAILER_SIZE,
        "series framing length mismatch",
    )?;
    let version = metadata::validate_header(&framing[0])?;
    require(
        time_bounds == (version == VERSION),
        "series part version mismatch",
    )?;
    let trailer = Trailer::decode(&framing[1], size)?;
    require(
        trailer.generation == part.generation
            && trailer.part_id == part.part_id
            && trailer.mapping_size == 0
            && trailer.metadata_size == 0
            && trailer.depth > 0,
        "series nonfinal trailer does not match inventory",
    )?;
    Ok(trailer)
}

struct OpenedPart {
    reader: ObjectReader,
    object: NarthexPartKey,
    area: PartArea,
    root: Arc<Page>,
}

/// Tracks row counts and column ordering across the leaves visited in one part.
struct LeafValidator {
    observed_rows: u64,
    previous_payload_end: u64,
    payload_end: u64,
}

impl LeafValidator {
    fn new(payload_end: u64) -> Self {
        Self {
            observed_rows: 0,
            previous_payload_end: metadata::HEADER_SIZE,
            payload_end,
        }
    }

    fn validate(&mut self, page: &Page, metrics: &mut SeriesReadMetrics) -> Result<()> {
        for block in page.blocks()? {
            metrics.series_blocks_considered += 1;
            self.observed_rows = self
                .observed_rows
                .checked_add(u64::from(block.rows))
                .ok_or_else(|| invalid("series part row count overflow"))?;
            for column in &block.columns {
                column
                    .payload
                    .validate(self.previous_payload_end, self.payload_end, false)?;
                self.previous_payload_end = column.payload.end()?;
            }
        }
        Ok(())
    }
}

enum LeafRead {
    Query(Arc<SeriesReadRequest>),
    Merge,
}

impl LeafRead {
    fn includes(&self, part: &Part) -> bool {
        match self {
            Self::Query(request) => matches_range(part.first, part.last, request),
            Self::Merge => true,
        }
    }

    fn covers_all_rows(&self) -> bool {
        match self {
            Self::Query(request) => request.ids.is_none() && request.table_ids.is_unrestricted(),
            Self::Merge => true,
        }
    }

    fn cursor<'a>(&'a self, root: &'a Arc<Page>) -> LeafCursor<'a> {
        let Page::Internal(children) = root.as_ref() else {
            return LeafCursor::Root(Some(root.clone()));
        };
        match self {
            Self::Query(request) => LeafCursor::Query {
                request,
                children: children.iter(),
            },
            Self::Merge => LeafCursor::Merge {
                children,
                pages: Default::default(),
            },
        }
    }
}

/// Queries skip leaves outside the requested range. Merges consume every leaf in order.
enum LeafCursor<'a> {
    Root(Option<Arc<Page>>),
    Query {
        request: &'a SeriesReadRequest,
        children: std::slice::Iter<'a, PageReference>,
    },
    Merge {
        children: &'a [PageReference],
        pages: std::vec::IntoIter<bytes::Bytes>,
    },
}

impl LeafCursor<'_> {
    async fn next(
        &mut self,
        reader: &ColumnarReader,
        part: &OpenedPart,
        metrics: &mut SeriesReadMetrics,
    ) -> Result<Option<Arc<Page>>> {
        let payload_end = part.area.bounds().end;
        match self {
            Self::Root(page) => Ok(page.take()),
            Self::Query { request, children } => {
                let Some(child) =
                    children.find(|child| matches_range(child.first, child.last, request))
                else {
                    return Ok(None);
                };
                let _timer = columnar_timer(&mut metrics.columnar_series_metadata_wall);
                load_metadata_page(
                    reader.cache.as_ref(),
                    &part.reader,
                    part.object.clone(),
                    child,
                    1,
                    payload_end,
                    &reader.manifest,
                )
                .await
                .map(Some)
            }
            Self::Merge { children, pages } => {
                let Some((child, rest)) = children.split_first() else {
                    return Ok(None);
                };
                let _timer = columnar_timer(&mut metrics.columnar_series_metadata_wall);
                check_metadata_encoding(child)?;
                if pages.len() == 0 {
                    *pages = fetch_leaf_pages(&part.reader, children).await?.into_iter();
                }
                let page = pages
                    .next()
                    .ok_or_else(|| invalid("missing series metadata leaf"))?;
                *children = rest;
                decode_metadata_page(child, &page, 1, payload_end, &reader.manifest)
                    .map(Arc::new)
                    .map(Some)
            }
        }
    }
}

async fn fetch_leaf_pages(
    reader: &ObjectReader,
    children: &[PageReference],
) -> Result<Vec<bytes::Bytes>> {
    let ranges = children
        .iter()
        .map(|child| Ok(child.payload.offset..child.payload.end()?))
        .collect::<Result<Vec<_>>>()?;
    reader
        .fetch(SliceKind::Index, ranges)
        .await
        .context(OpenDalSnafu)
}

fn matches_range(first: MetricSeriesId, last: MetricSeriesId, request: &SeriesReadRequest) -> bool {
    let (mut first, mut last) = (first, last);
    if let Some(table) = request.table_ids.as_singleton() {
        first = first.max(MetricSeriesId {
            table_id: table,
            tsid: 0,
        });
        last = last.min(MetricSeriesId {
            table_id: table,
            tsid: u64::MAX,
        });
        if first > last {
            return false;
        }
    }
    if !request.table_ids.intersects(first.table_id, last.table_id) {
        return false;
    }
    request
        .ids
        .as_ref()
        .is_none_or(|ids| ids.range(first..=last).next().is_some())
}

fn matches_statistics(block: &Block, filters: &[SimpleFilterEvaluator]) -> bool {
    for filter in filters {
        if !filter.is_eq() {
            continue;
        }
        if let Some(Value::String(value)) = filter.literal_value()
            && let Some((min, max)) = block
                .columns
                .iter()
                .find(|c| c.name.as_ref() == filter.column_name())
                .and_then(|c| c.bounds.as_ref())
            && (value.as_utf8() < min.as_str() || value.as_utf8() > max.as_str())
        {
            return false;
        }
    }
    true
}

/// Reuses validated immutable metadata; traversal remains local to each stream.
async fn load_metadata_page(
    cache: Option<&NarthexCache>,
    reader: &ObjectReader,
    part: NarthexPartKey,
    reference: &PageReference,
    depth: u32,
    payload_end: u64,
    catalog: &Arc<Catalog>,
) -> Result<Arc<Page>> {
    let reader = reader.clone();
    let reference = *reference;
    let catalog = catalog.clone();
    metadata_cache::load(
        cache,
        MetadataIdentity::SeriesPage {
            part,
            reference,
            depth,
        },
        Page::retained_size,
        move || async move {
            check_metadata_encoding(&reference)?;
            let bytes = reader
                .read(
                    SliceKind::Index,
                    reference.payload.offset..reference.payload.end()?,
                )
                .await
                .context(OpenDalSnafu)?;
            decode_metadata_page(&reference, &bytes, depth, payload_end, &catalog)
        },
    )
    .await
}

fn check_metadata_encoding(reference: &PageReference) -> Result<()> {
    if reference.payload.encoding != 1 {
        return Err(unsupported(format!(
            "series metadata encoding {}",
            reference.payload.encoding
        )));
    }
    Ok(())
}

fn decode_metadata_page(
    reference: &PageReference,
    bytes: &[u8],
    depth: u32,
    payload_end: u64,
    catalog: &Catalog,
) -> Result<Page> {
    let decoded = reference.payload.unpack(bytes)?;
    Page::decode(
        &decoded,
        reference,
        depth,
        payload_end,
        &catalog.tags,
        catalog.time_bounds.is_some(),
    )
}

#[derive(Debug)]
pub(crate) enum Decoded {
    Integers(Vec<u64>),
    Strings(Dictionary),
    Table(u32),
    Null(usize),
}
impl Decoded {
    pub(crate) fn retained_size(&self) -> usize {
        let data = match self {
            Self::Integers(values) => values.capacity() * size_of::<u64>(),
            Self::Strings(dictionary) => dictionary.retained_size(),
            Self::Table(..) | Self::Null(_) => 0,
        };
        size_of::<Self>() + data
    }

    fn max_value_bytes(&self) -> usize {
        match self {
            Self::Integers(_) => 8,
            Self::Table(_) => 4,
            Self::Null(_) => 5,
            Self::Strings(dict) => dict.max_value_len().saturating_add(5),
        }
    }

    fn value_bytes(&self, index: usize) -> usize {
        match self {
            Self::Strings(dict) => dict
                .value_len(dict.codes[index])
                .unwrap_or(0)
                .saturating_add(5),
            _ => self.max_value_bytes(),
        }
    }

    fn array(&self, selected: &[usize]) -> ArrayRef {
        match self {
            Self::Integers(values) => Arc::new(UInt64Array::from_iter_values(
                selected.iter().map(|&i| values[i]),
            )),
            Self::Strings(dict) => Arc::new(StringArray::from_iter(
                selected.iter().map(|&i| dict.label(i)),
            )),
            Self::Table(value) => Arc::new(UInt32Array::from(vec![*value; selected.len()])),
            Self::Null(_) => new_null_array(&DataType::Utf8, selected.len()),
        }
    }
    fn filter(&self, filter: &SimpleFilterEvaluator, selected: &mut Vec<usize>) -> Result<()> {
        match self {
            Self::Table(id) => {
                let value = ScalarValue::UInt32(Some(*id));
                if !filter.evaluate_scalar(&value).context(RecordBatchSnafu)? {
                    selected.clear();
                }
            }
            Self::Strings(dict) => {
                let values: ArrayRef = dict.values.clone();
                let mask = filter.evaluate_array(&values).context(RecordBatchSnafu)?;
                selected.retain(|&i| mask.value(dict.codes[i] as usize));
            }
            _ => {
                let length = match self {
                    Self::Integers(v) => v.len(),
                    Self::Null(n) => *n,
                    Self::Table(..) | Self::Strings(_) => 0,
                };
                let values = self.array(&(0..length).collect::<Vec<_>>());
                let mask = filter.evaluate_array(&values).context(RecordBatchSnafu)?;
                selected.retain(|&i| mask.value(i));
            }
        }
        Ok(())
    }
}

/// Read window for a part whose every chunk is consumed, in offset order.
///
/// One MiB keeps several blocks of chunks resident while staying far below the part size
/// limit. The object reader splits a window into its own concurrently fetched pieces, so
/// this only sets how much one buffer holds before the next round trip is needed.
const MERGE_READ_WINDOW: u64 = 1024 * 1024;

/// Forward-only buffered reader over one part's contiguous payload area.
struct PayloadWindow {
    area: PartArea,
    /// Exclusive end of the part's payload area; no chunk crosses it.
    end: u64,
    buffered: std::ops::Range<u64>,
    bytes: bytes::Bytes,
}

impl PayloadWindow {
    fn part_id(&self) -> u32 {
        self.area.part_id()
    }

    fn new(area: PartArea) -> Self {
        Self {
            end: area.bounds().end,
            area,
            buffered: 0..0,
            bytes: bytes::Bytes::new(),
        }
    }

    /// Returns one chunk's stored bytes, reading the window that covers it on a miss.
    ///
    /// Windows never fetch the same payload byte twice, but a chunk can take two fetches to
    /// assemble: the bytes the resident window already holds are reused and only the missing
    /// tail is read. Reusing a prefix costs one copy of the chunk, and the prefix, the tail
    /// and the copy are resident together while it runs.
    async fn chunk(
        &mut self,
        column: &Column,
        metrics: &mut SeriesReadMetrics,
    ) -> Result<bytes::Bytes> {
        let range = column.payload.offset..column.payload.end()?;
        if range.start >= self.buffered.start && range.end <= self.buffered.end {
            return Ok(self.slice(&range));
        }
        require(
            range.end <= self.end,
            "series chunk outside its payload area",
        )?;
        // Chunk offsets only move forward, so a resident window can overlap this chunk
        // only at its start. Reuse that prefix and fetch from where it ends.
        let from = if range.start < self.buffered.end {
            self.buffered.end.min(range.end)
        } else {
            range.start
        };
        let prefix = (from > range.start).then(|| self.slice(&(range.start..from)));
        // One fetch covers the missing tail and the window after it, which is large enough
        // that a chunk larger than the window is covered whole.
        let length = (range.end - from).max(MERGE_READ_WINDOW);
        let window = from..(from + length).min(self.end);
        let timer = columnar_timer(&mut metrics.columnar_series_fetch_wall);
        // A single oversized chunk can span arbitrarily many pages. Keep its
        // original contiguous read instead of staging a second copy in pages.
        let (fetched, loaded) = if length > MERGE_READ_WINDOW {
            let bytes = self.area.read(window.clone()).await.context(OpenDalSnafu)?;
            (bytes, length)
        } else {
            self.area.read_payload(window.clone()).await?
        };
        drop(timer);
        require(
            fetched.len() as u64 == window.end - window.start,
            "series payload window length mismatch",
        )?;
        metrics.series_payload_reads += u64::from(loaded > 0);
        metrics.series_payload_fetched_bytes += loaded;
        // A fetch that ends with the chunk cannot serve the next one. Hand its bytes to
        // the decoder without keeping them: the format allows a chunk far larger than the
        // window, and the next chunk starts where this one ends.
        let reusable = window.end > range.end;
        if reusable {
            self.buffered = window;
            self.bytes = fetched.clone();
        } else {
            self.buffered = 0..0;
            self.bytes = bytes::Bytes::new();
        }
        match prefix {
            None if reusable => Ok(self.slice(&range)),
            None => Ok(fetched),
            Some(prefix) => {
                // The copy spans the whole chunk, not just the prefix, and both sources stay
                // live until it finishes.
                let mut joined = bytes::BytesMut::with_capacity((range.end - range.start) as usize);
                joined.extend_from_slice(&prefix);
                joined.extend_from_slice(&fetched[..(range.end - from) as usize]);
                Ok(joined.freeze())
            }
        }
    }

    async fn decode(
        &mut self,
        column: &Column,
        block: &Block,
        metrics: &mut SeriesReadMetrics,
    ) -> Result<Decoded> {
        let bytes = self.chunk(column, metrics).await?;
        metrics.series_columns_served += 1;
        let timer = columnar_timer(&mut metrics.columnar_series_decode);
        let decoded =
            decode_column_bytes(column, block.rows as usize, block.first, block.last, &bytes);
        drop(timer);
        decoded
    }

    async fn integers(
        &mut self,
        column: &Column,
        block: &Block,
        metrics: &mut SeriesReadMetrics,
    ) -> Result<Vec<u64>> {
        match self.decode(column, block, metrics).await? {
            Decoded::Integers(values) => Ok(values),
            _ => Err(invalid(format!("missing integer column {}", column.name))),
        }
    }

    fn slice(&self, range: &std::ops::Range<u64>) -> bytes::Bytes {
        self.bytes.slice(
            (range.start - self.buffered.start) as usize
                ..(range.end - self.buffered.start) as usize,
        )
    }
}

async fn load_column_chunk(
    area: &PartArea,
    column: &Column,
    block: &Block,
    metrics: &mut SeriesReadMetrics,
) -> Result<Decoded> {
    decode_column_chunk(
        area,
        column,
        block.rows as usize,
        block.first,
        block.last,
        metrics,
    )
    .await
}

async fn decode_column_chunk(
    area: &PartArea,
    column: &Column,
    rows: usize,
    first: u64,
    last: u64,
    metrics: &mut SeriesReadMetrics,
) -> Result<Decoded> {
    let timer = columnar_timer(&mut metrics.columnar_series_fetch_wall);
    let range = column.payload.offset..column.payload.end()?;
    let (bytes, fetched) = area.read_payload(range).await?;
    drop(timer);
    metrics.series_column_reads += u64::from(fetched > 0);
    metrics.series_payload_fetched_bytes += fetched;
    let timer = columnar_timer(&mut metrics.columnar_series_decode);
    let decoded = decode_column_bytes(column, rows, first, last, &bytes);
    drop(timer);
    decoded
}

pub(super) fn decode_column_bytes(
    column: &Column,
    rows: usize,
    first: u64,
    last: u64,
    bytes: &[u8],
) -> Result<Decoded> {
    let integer = column.ordinal.is_none();
    let expected = if integer {
        codec::INTEGER
    } else {
        codec::DICTIONARY
    };
    if column.payload.encoding != expected {
        return Err(unsupported(format!(
            "series column encoding {} for {}",
            column.payload.encoding, column.name
        )));
    }
    let bytes = column.payload.unpack(bytes)?;
    if integer {
        let values = codec::decode_integers(&bytes, rows)?;
        if column.name.as_ref() == TSID_COLUMN {
            // Rows are ordered by exact key, so their coarse TSIDs are non-decreasing:
            // a distinct series may repeat its partner's TSID.
            require(
                values.first() == Some(&first)
                    && values.last() == Some(&last)
                    && values.windows(2).all(|v| v[0] <= v[1]),
                "invalid series TSID ordering/bounds",
            )?;
        } else if column.name.as_ref() == ROW_COUNT_COLUMN {
            require(values.iter().all(|&v| v > 0), "zero series row count")?;
        }
        Ok(Decoded::Integers(values))
    } else {
        let dictionary = codec::decode_dictionary(&bytes, rows)?;
        // Blocks whose metadata would overflow a page omit bounds for every tag.
        let mut referenced = column
            .bounds
            .as_ref()
            .map(|_| vec![false; dictionary.len()]);
        let mut nulls = 0;
        for &code in &dictionary.codes {
            nulls += usize::from(code == 0);
            if let Some(referenced) = &mut referenced {
                referenced[code as usize] = true;
            }
        }
        require(
            nulls == column.null_count as usize,
            "series dictionary null count mismatch",
        )?;
        if let (Some((lower, upper)), Some(referenced)) = (&column.bounds, &referenced) {
            // Bounds cover referenced values only, so compare each distinct value once.
            let mut present = (1..dictionary.len() as u32)
                .filter(|&code| referenced[code as usize])
                .filter_map(|code| dictionary.value(code));
            let bounds = present.next().map(|first| {
                present.fold((first, first), |(min, max), value| {
                    (min.min(value), max.max(value))
                })
            });
            require(
                Some((lower.as_str(), upper.as_str())) == bounds,
                "series dictionary bounds mismatch",
            )?;
        }
        Ok(Decoded::Strings(dictionary))
    }
}

pub(crate) type DecodedProjection = HashMap<Arc<str>, Arc<Decoded>>;

async fn get_query_column(
    area: &PartArea,
    block: &Block,
    name: &str,
    index: Option<usize>,
    groups: &mut TagGroups<'_>,
    metrics: &mut SeriesReadMetrics,
) -> Result<Arc<Decoded>> {
    if name == TABLE_ID_COLUMN {
        return Ok(Arc::new(Decoded::Table(block.table_id)));
    }
    let Some(index) = index else {
        return Ok(Arc::new(Decoded::Null(block.rows as usize)));
    };
    let column = &block.columns[index];
    let Some((cache, key)) = area.series_index(column.payload.offset) else {
        return load_column_chunk(area, column, block, metrics)
            .await
            .map(Arc::new);
    };
    if let Some(value) = cache.lookup_series_column(key).await {
        return Ok(value);
    }
    // A wide block caches its tags in fixed slices, so a resident slice serves this tag
    // without a second lookup and without duplicating its payload.
    if let Some(value) = groups.resident(area, name, index).await {
        return Ok(value);
    }
    let (rows, first, last) = (block.rows as usize, block.first, block.last);
    cache
        .fill_series_column(
            key,
            decode_column_chunk(area, column, rows, first, last, metrics),
        )
        .await
}

/// Blocks whose columns are read before the query consumes them.
const BLOCK_READ_AHEAD: usize = 4;
/// Leaf pages that wait for the blocks before them.
const PAGE_READ_AHEAD: usize = BLOCK_READ_AHEAD;
/// Bounds the tasks and decoded blocks that all queries of the process hold ahead of consumption.
/// A read that gets no permit waits until it is needed.
pub(crate) static READ_AHEAD_PERMITS: LazyLock<Semaphore> =
    LazyLock::new(|| Semaphore::new(common_stat::get_total_cpu_cores().clamp(1, 64) * 4));
/// Tags per projection cache entry, and the byte bounds of one such entry.
const SERIES_PROJECTION_CHUNKS: usize = 64;
const SERIES_PROJECTION_BYTES: u64 = 512 * 1024;
const SERIES_PROJECTION_DECODED_BYTES: u64 = 4 * 1024 * 1024;

/// Tags start after the block's integer columns, whose descriptors carry no ordinal.
fn block_tag_start(block: &Block) -> usize {
    block
        .columns
        .partition_point(|column| column.ordinal.is_none())
}

/// A block keeps more than one fixed slice of [`SERIES_PROJECTION_CHUNKS`] tags.
fn has_tag_groups(block: &Block) -> bool {
    block.columns.len() - block_tag_start(block) > SERIES_PROJECTION_CHUNKS
}

/// Either bound applies to one whole cache entry, so a tag slice over it stays on the
/// per-column path instead of being split.
fn fits_projection<'a>(columns: impl Iterator<Item = &'a Column>) -> bool {
    let (mut stored, mut decoded) = (0_u64, 0_u64);
    for column in columns {
        stored += u64::from(column.payload.stored);
        decoded += u64::from(column.payload.decoded);
    }
    stored <= SERIES_PROJECTION_BYTES && decoded <= SERIES_PROJECTION_DECODED_BYTES
}

/// Fetches the projected chunks of one selected block together. Filter columns are
/// still evaluated before this I/O, so a nonmatching block reads no projected tags.
async fn prefetch_projection(
    area: &PartArea,
    block: &Block,
    selected: &[&Column],
    decoded: &mut DecodedProjection,
    metrics: &mut SeriesReadMetrics,
) -> Result<()> {
    let mut columns = Vec::new();
    let mut ranges = Vec::new();
    let mut bytes = 0_u64;
    for &column in selected {
        if decoded.contains_key(&column.name) || column.name.as_ref() == TABLE_ID_COLUMN {
            continue;
        }
        let range = column.payload.offset..column.payload.end()?;
        bytes += range.end - range.start;
        if bytes > SERIES_PROJECTION_BYTES || columns.len() == SERIES_PROJECTION_CHUNKS {
            break;
        }
        columns.push(column);
        ranges.push(range);
    }
    if columns.len() <= 1 {
        return Ok(());
    }
    let timer = columnar_timer(&mut metrics.columnar_series_fetch_wall);
    let (payloads, read_count, fetched) = match area.cached_ranges(&ranges, None).await? {
        Some((payloads, stats)) => (
            payloads,
            u64::from(stats.loaded_bytes() > 0),
            stats.loaded_bytes(),
        ),
        None => {
            let payloads = area.fetch(ranges).await.context(OpenDalSnafu)?;
            let fetched = payloads.iter().map(|bytes| bytes.len() as u64).sum();
            (payloads, 1, fetched)
        }
    };
    drop(timer);
    require(
        payloads.len() == columns.len(),
        "series projection range count mismatch",
    )?;
    metrics.series_column_reads += read_count;
    metrics.series_payload_fetched_bytes += fetched;
    metrics.series_projection_columns += columns.len() as u64;
    let timer = columnar_timer(&mut metrics.columnar_series_decode);
    for (column, payload) in columns.into_iter().zip(payloads) {
        let decoded_column = decode_column_bytes(
            column,
            block.rows as usize,
            block.first,
            block.last,
            &payload,
        )?;
        decoded.insert(column.name.clone(), Arc::new(decoded_column));
    }
    drop(timer);
    Ok(())
}

/// Loads one projection cache entry over `columns`, reusing what `decoded` already holds
/// and extending it with the entry. An absent cache leaves the columns to the caller.
async fn load_block_projection(
    area: &PartArea,
    block: &Block,
    columns: &[&Column],
    decoded: &mut DecodedProjection,
    metrics: &mut SeriesReadMetrics,
) -> Result<bool> {
    let Some((cache, key)) = columns
        .first()
        .and_then(|first| area.series_index(first.payload.offset))
    else {
        return Ok(false);
    };
    let loaded = cache
        .load_series_block(key, async {
            let mut seeded: DecodedProjection = columns
                .iter()
                .filter_map(|column| {
                    decoded
                        .get(&column.name)
                        .map(|value| (column.name.clone(), value.clone()))
                })
                .collect();
            prefetch_projection(area, block, columns, &mut seeded, metrics).await?;
            for &column in columns {
                if !seeded.contains_key(&column.name) {
                    metrics.series_projection_columns += 1;
                    let value = load_column_chunk(area, column, block, metrics).await?;
                    seeded.insert(column.name.clone(), Arc::new(value));
                }
            }
            Ok(seeded)
        })
        .await?;
    decoded.extend(
        loaded
            .iter()
            .map(|(name, values)| (name.clone(), values.clone())),
    );
    Ok(true)
}

/// A complete projection is reusable across predicates because it contains the
/// original immutable dictionaries and codes, before row selection.
///
/// A narrow block fills one entry for its TSID and tags; a wide block fills one entry per
/// fixed slice of [`SERIES_PROJECTION_CHUNKS`] tags, leaving the TSID to its own entry.
async fn cached_block_projection(
    area: &PartArea,
    block: &Block,
    projection: &HashSet<String>,
    decoded: &mut DecodedProjection,
    metrics: &mut SeriesReadMetrics,
) -> Result<bool> {
    let tags = &block.columns[block_tag_start(block)..];
    if tags.is_empty()
        || tags.len() > projection.len()
        || area.series_index(tags[0].payload.offset).is_none()
    {
        return Ok(false);
    }
    if has_tag_groups(block) {
        // Only a projection covering every tag fills these slices: a partial one would
        // decode tags it does not read.
        if !tags
            .iter()
            .all(|column| projection.contains(column.name.as_ref()))
        {
            return Ok(false);
        }
        let mut used = false;
        for group in tags.chunks(SERIES_PROJECTION_CHUNKS) {
            if fits_projection(group.iter()) {
                let selected = group.iter().collect::<Vec<_>>();
                used |= load_block_projection(area, block, &selected, decoded, metrics).await?;
            }
        }
        return Ok(used);
    }
    // Discovery caches the TSID and all tags together, leaving row counts and time bounds
    // to their own entries. This fixed set is independent of the caller's filters.
    let columns = std::iter::once(&block.columns[0]).chain(tags);
    if tags.len() >= SERIES_PROJECTION_CHUNKS
        || !fits_projection(columns.clone())
        || !columns
            .clone()
            .all(|column| projection.contains(column.name.as_ref()))
    {
        return Ok(false);
    }
    let selected = columns.collect::<Vec<_>>();
    load_block_projection(area, block, &selected, decoded, metrics).await
}

/// The fixed tag slices of one block, each probed at most once per read and never filled.
struct TagGroups<'a> {
    block: &'a Block,
    tag_start: usize,
    probes: HashMap<usize, Option<Arc<DecodedProjection>>>,
}

impl<'a> TagGroups<'a> {
    fn new(block: &'a Block) -> Self {
        Self {
            block,
            tag_start: block_tag_start(block),
            probes: HashMap::new(),
        }
    }

    /// Returns `name` from the cache-resident slice holding the tag at `index`, whose own
    /// entry the caller already missed.
    ///
    /// Probes never fill a slice, so a partial projection decodes no tag it does not read.
    async fn resident(
        &mut self,
        area: &PartArea,
        name: &str,
        index: usize,
    ) -> Option<Arc<Decoded>> {
        if self.block.columns.len() - self.tag_start <= SERIES_PROJECTION_CHUNKS {
            return None;
        }
        // Slices follow physical tag positions, so this needs no second column search.
        let group = index.checked_sub(self.tag_start)? / SERIES_PROJECTION_CHUNKS;
        if let std::collections::hash_map::Entry::Vacant(entry) = self.probes.entry(group) {
            let slice = self
                .block
                .columns
                .get(self.tag_start..)
                .and_then(|tags| tags.chunks(SERIES_PROJECTION_CHUNKS).nth(group))
                .filter(|slice| fits_projection(slice.iter()))
                .and_then(|slice| slice.first())
                .and_then(|first| area.series_index(first.payload.offset));
            let resident = match slice {
                Some((cache, key)) => cache.lookup_series_block(key).await,
                None => None,
            };
            entry.insert(resident);
        }
        self.probes.get(&group)?.as_ref()?.get(name).cloned()
    }
}

/// A reversed range would silently prune a live series instead of failing the read, which
/// lets discovery fall back to samples.
fn check_time_bounds(mins: &[u64], maxs: &[u64]) -> Result<()> {
    require(
        mins.len() == maxs.len()
            && mins
                .iter()
                .zip(maxs)
                .all(|(min, max)| (*min as i64) <= (*max as i64)),
        "reversed series time bounds",
    )
}

#[allow(clippy::too_many_arguments)]
async fn read_block(
    area: &PartArea,
    block: &Block,
    request: &SeriesReadRequest,
    projection: &[usize],
    projected_names: &HashSet<String>,
    time_range: Option<(TimeBounds, Option<i64>, Option<i64>)>,
    schema: SchemaRef,
    metrics: &mut SeriesReadMetrics,
) -> Result<Option<ProjectedBlock>> {
    let mut decoded = HashMap::new();
    // Every tag of a wide block resolves through one shared slice probe.
    let mut groups = TagGroups::new(block);
    let mut selected: Vec<_> = (0..block.rows as usize).collect();
    if let Some(ids) = &request.ids {
        let column = get_query_column(
            area,
            block,
            TSID_COLUMN,
            block.column_index(TSID_COLUMN),
            &mut groups,
            metrics,
        )
        .await?;
        if let Decoded::Integers(values) = column.as_ref() {
            selected.retain(|&i| {
                ids.contains(&MetricSeriesId {
                    table_id: block.table_id,
                    tsid: values[i],
                })
            });
        }
        decoded.insert(TSID_COLUMN.into(), column);
    }
    // A complete block mask can be reused without hashing an arbitrary ID selection.
    let prefilter = if request.ids.is_none()
        && !request.filters.is_empty()
        && request.filters.len() == request.filter_exprs.len()
    {
        block
            .columns
            .first()
            .and_then(|column| area.prefilter(column.payload.offset, &request.filter_exprs))
    } else {
        None
    };
    if let Some(mask) = prefilter
        .as_ref()
        .and_then(|(cache, key)| cache.get_prefilter_result(key))
    {
        selected.retain(|&row| mask.value(row));
    } else {
        for filter in &request.filters {
            if selected.is_empty() {
                break;
            }
            let name = filter.column_name();
            if !decoded.contains_key(name) {
                metrics.series_filter_columns += 1;
                let index = block.column_index(name);
                decoded.insert(
                    Arc::from(name),
                    get_query_column(area, block, name, index, &mut groups, metrics).await?,
                );
            }
            let started = Instant::now();
            decoded
                .get(name)
                .ok_or_else(|| invalid("missing decoded filter column"))?
                .filter(filter, &mut selected)?;
            metrics.columnar_series_filter += started.elapsed();
        }
        if let Some((cache, key)) = prefilter {
            let mut mask = datatypes::arrow::array::BooleanBufferBuilder::new(block.rows as usize);
            mask.append_n(block.rows as usize, false);
            for &row in &selected {
                mask.set_bit(row, true);
            }
            cache.put_prefilter_result(key, Arc::new(mask.finish()));
        }
    }
    // Like the time range below, applied after the predicate mask cache so cached masks cover the
    // whole block.
    if let Some(discovered) = &request.discovered
        && !selected.is_empty()
    {
        let tsids = get_query_column(
            area,
            block,
            TSID_COLUMN,
            block.column_index(TSID_COLUMN),
            &mut groups,
            metrics,
        )
        .await?;
        let Decoded::Integers(values) = tsids.as_ref() else {
            return Err(invalid("missing series IDs"));
        };
        let before = selected.len();
        discovered.skip(&mut selected, |row| MetricSeriesId {
            table_id: block.table_id,
            tsid: values[row],
        });
        metrics.series_discovered_skipped += (before - selected.len()) as u64;
        decoded.insert(TSID_COLUMN.into(), tsids);
    }
    // Applied after the predicate mask cache so cached masks stay range-independent.
    if let Some((bounds, start, end)) = time_range
        && !selected.is_empty()
    {
        let min = get_query_column(
            area,
            block,
            MIN_TS_COLUMN,
            block.column_index(MIN_TS_COLUMN),
            &mut groups,
            metrics,
        )
        .await?;
        let max = get_query_column(
            area,
            block,
            MAX_TS_COLUMN,
            block.column_index(MAX_TS_COLUMN),
            &mut groups,
            metrics,
        )
        .await?;
        let (Decoded::Integers(min), Decoded::Integers(max)) = (min.as_ref(), max.as_ref()) else {
            return Err(invalid("missing series time bound columns"));
        };
        check_time_bounds(min, max)?;
        let before = selected.len();
        selected.retain(|&i| {
            start.is_none_or(|s| bounds.value(max[i] as i64) >= s)
                && end.is_none_or(|e| bounds.value(min[i] as i64) < e)
        });
        metrics.series_time_pruned += (before - selected.len()) as u64;
    }
    if selected.is_empty() {
        return Ok(None);
    }
    let used = cached_block_projection(area, block, projected_names, &mut decoded, metrics).await?;
    metrics.series_block_projection += u64::from(used);
    let mut columns = Vec::with_capacity(block.columns.len().min(request.projection.len()) + 1);
    // Catalog tags start at schema index 3; adaptation only appends missing tags.
    for (position, (name, &index)) in request.projection.iter().zip(projection).enumerate() {
        let name = name.as_str();
        let index = if name == TABLE_ID_COLUMN {
            None
        } else {
            let index = if index >= 3 {
                block.tag_column_index(index - 3)
            } else {
                block.column_index(name)
            };
            // A wide projection names many tags that the block does not store.
            if index.is_none() {
                continue;
            }
            index
        };
        if !decoded.contains_key(name) {
            metrics.series_projection_columns += 1;
            decoded.insert(
                Arc::from(name),
                get_query_column(area, block, name, index, &mut groups, metrics).await?,
            );
        }
        columns.push((
            position,
            decoded
                .get(name)
                .ok_or_else(|| invalid("missing decoded output column"))?
                .clone(),
        ));
    }
    Ok(Some(ProjectedBlock {
        columns,
        selected,
        schema,
        position: 0,
    }))
}

fn dictionary_labels(schema: &Schema) -> Schema {
    let fields = schema.fields().iter().map(|field| {
        if field.data_type() != &DataType::Utf8 {
            return field.clone();
        }
        Arc::new(field.as_ref().clone().with_data_type(DataType::Dictionary(
            Box::new(DataType::UInt32),
            Box::new(DataType::Utf8),
        )))
    });
    Schema::new_with_metadata(fields.collect::<Vec<_>>(), schema.metadata().clone())
}

/// Builds the selected rows of each column in the type `schema` declares for it.
///
/// A block stores the tags of its own series, while the projection can name thousands of tags of
/// the physical table. `columns` holds the ones the block has, with their positions in `schema`.
/// The others share one null array per type.
fn project_arrays(
    columns: &[(usize, Arc<Decoded>)],
    schema: &Schema,
    selected: &[usize],
) -> Result<Vec<ArrayRef>> {
    let mut nulls: Vec<ArrayRef> = Vec::new();
    let mut columns = columns.iter().peekable();
    schema
        .fields()
        .iter()
        .enumerate()
        .map(|(position, field)| {
            let data_type = field.data_type();
            match columns
                .next_if(|(stored, _)| *stored == position)
                .map(|(_, column)| column.as_ref())
            {
                None | Some(Decoded::Null(_)) => {
                    if let Some(array) = nulls.iter().find(|array| array.data_type() == data_type) {
                        return Ok(array.clone());
                    }
                    let array = new_null_array(data_type, selected.len());
                    nulls.push(array.clone());
                    Ok(array)
                }
                Some(Decoded::Strings(dict)) if matches!(data_type, DataType::Dictionary(..)) => {
                    let array = DictionaryArray::<UInt32Type>::try_new(
                        dict.keys(selected),
                        dict.values.clone(),
                    )
                    .map_err(|e| invalid(format!("invalid dictionary keys: {e}")))?;
                    Ok(Arc::new(array) as ArrayRef)
                }
                Some(column) => Ok(column.array(selected)),
            }
        })
        .collect()
}

/// Dictionary expansion can be much larger than the stored chunk. Bound each
/// materialized batch, allowing one oversized row, without expanding the block.
struct ProjectedBlock {
    /// The stored columns, by ascending position in `schema`.
    columns: Vec<(usize, Arc<Decoded>)>,
    selected: Vec<usize>,
    schema: SchemaRef,
    position: usize,
}
impl ProjectedBlock {
    fn next_measured(&mut self, metrics: &mut SeriesReadMetrics) -> Result<Option<RecordBatch>> {
        let _timer = columnar_timer(&mut metrics.columnar_series_materialize);
        self.next_batch()
    }

    fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        const TARGET_BYTES: usize = 8 * 1024 * 1024;
        if self.position == self.selected.len() {
            return Ok(None);
        }
        let start = self.position;
        let max_row_bytes = self.columns.iter().fold(0usize, |sum, (_, column)| {
            sum.saturating_add(column.max_value_bytes())
        });
        if (self.selected.len() - start).saturating_mul(max_row_bytes) <= TARGET_BYTES {
            self.position = self.selected.len();
        } else {
            let mut bytes = 0usize;
            while self.position < self.selected.len() {
                let index = self.selected[self.position];
                let row_bytes = self.columns.iter().fold(0usize, |sum, (_, column)| {
                    sum.saturating_add(column.value_bytes(index))
                });
                if self.position > start && bytes.saturating_add(row_bytes) > TARGET_BYTES {
                    break;
                }
                bytes = bytes.saturating_add(row_bytes);
                self.position += 1;
            }
        }
        let selected = &self.selected[start..self.position];
        let arrays = project_arrays(&self.columns, &self.schema, selected)?;
        Ok(Some(
            RecordBatch::try_new_with_options(
                self.schema.clone(),
                arrays,
                &RecordBatchOptions::new().with_row_count(Some(selected.len())),
            )
            .context(NewRecordBatchSnafu)?,
        ))
    }
}

/// One bulk series row without its labels: enough to decide whether to write it.
pub(crate) struct BulkSeriesRow {
    /// Logical table of the block.
    pub(crate) table_id: u32,
    /// Series identity inside the block's table.
    pub(crate) tsid: u64,
    /// Stored lower bound of the series.
    pub(crate) min: Timestamp,
    /// Stored upper bound of the series.
    pub(crate) max: Timestamp,
}

impl super::writer::EncodedSeries {
    /// Decodes one block's identities, counts and bounds, leaving labels compressed.
    pub(crate) fn block_rows(&self, index: usize) -> Result<Vec<BulkSeriesRow>> {
        let (block, chunks) = self
            .blocks
            .get(index)
            .ok_or_else(|| invalid("missing bulk series block"))?;
        let rows = block.rows as usize;
        let mut tsids = None;
        let mut mins = None;
        let mut maxs = None;
        for (column, bytes) in block.columns.iter().zip(chunks) {
            if column.ordinal.is_some() {
                continue;
            }
            let slot = match column.name.as_ref() {
                TSID_COLUMN => &mut tsids,
                MIN_TS_COLUMN => &mut mins,
                MAX_TS_COLUMN => &mut maxs,
                _ => continue,
            };
            let Decoded::Integers(values) =
                decode_column_bytes(column, rows, block.first, block.last, bytes)?
            else {
                return Err(invalid("invalid bulk series column"));
            };
            *slot = Some(values);
        }
        let (Some(tsids), Some(mins), Some(maxs)) = (tsids, mins, maxs) else {
            return Err(invalid("incomplete bulk series block"));
        };
        let unit = self.bounds.unit;
        let mut out = Vec::with_capacity(rows);
        for row in 0..rows {
            out.push(BulkSeriesRow {
                table_id: block.table_id,
                tsid: tsids[row],
                min: Timestamp::new(self.bounds.value(mins[row] as i64), unit),
                max: Timestamp::new(self.bounds.value(maxs[row] as i64), unit),
            });
        }
        Ok(out)
    }

    /// Decodes one block with its counts, per-series bounds and label dictionaries.
    ///
    /// A row-level rewrite needs all four together: the labels to rebuild the sparse key, the
    /// counts and bounds to write the row it replaces, and the identities to order it.
    pub(crate) fn block(&self, index: usize) -> Result<MergeBlock> {
        let (block, chunks) = self
            .blocks
            .get(index)
            .ok_or_else(|| invalid("missing bulk series block"))?;
        require(
            block.columns.len() == chunks.len(),
            "bulk series column and payload counts differ",
        )?;
        let rows = block.rows as usize;
        let mut tsids = None;
        let mut counts = None;
        let mut mins = None;
        let mut maxs = None;
        let mut tags = Vec::new();
        for (column, bytes) in block.columns.iter().zip(chunks) {
            let name = column.name.as_ref();
            let integer = matches!(
                name,
                TSID_COLUMN | ROW_COUNT_COLUMN | MIN_TS_COLUMN | MAX_TS_COLUMN
            );
            if !integer && column.ordinal.is_none() {
                continue;
            }
            match decode_column_bytes(column, rows, block.first, block.last, bytes)? {
                Decoded::Integers(values) => {
                    require(
                        values.len() == rows,
                        "bulk series integer column length mismatch",
                    )?;
                    let slot = match name {
                        TSID_COLUMN => &mut tsids,
                        ROW_COUNT_COLUMN => &mut counts,
                        MIN_TS_COLUMN => &mut mins,
                        MAX_TS_COLUMN => &mut maxs,
                        _ => return Err(invalid("unexpected bulk series integer column")),
                    };
                    *slot = Some(values);
                }
                Decoded::Strings(dict) => {
                    require(
                        dict.codes.len() == rows,
                        "bulk series tag column length mismatch",
                    )?;
                    let ordinal = column
                        .ordinal
                        .ok_or_else(|| invalid("missing bulk tag ordinal"))?;
                    let (column_id, name) = &self.tags[ordinal as usize];
                    tags.push((
                        Tag {
                            column_id: *column_id,
                            name: name.clone(),
                        },
                        dict,
                    ));
                }
                _ => return Err(invalid("invalid bulk series column")),
            }
        }
        let (Some(tsids), Some(counts), Some(mins), Some(maxs)) = (tsids, counts, mins, maxs)
        else {
            return Err(invalid("incomplete bulk series block"));
        };
        let unit = self.bounds.unit;
        // The columns hold the bit patterns of `i64` timestamps, so they are compared as signed
        // values: an unsigned minimum over negative timestamps would invert the range.
        let file_range = (
            Timestamp::new(
                self.bounds.value(
                    mins.iter()
                        .map(|value| *value as i64)
                        .min()
                        .ok_or_else(|| invalid("empty bulk series block"))?,
                ),
                unit,
            ),
            Timestamp::new(
                self.bounds.value(
                    maxs.iter()
                        .map(|value| *value as i64)
                        .max()
                        .unwrap_or_default(),
                ),
                unit,
            ),
        );
        tags.sort_unstable_by(|a, b| a.0.name.cmp(&b.0.name));
        Ok(MergeBlock {
            table_id: block.table_id,
            tsids,
            counts,
            tags,
            bounds: Some((self.bounds, mins, maxs)),
            file_range,
        })
    }

    /// Decode the same compressed columns as an SST, without object-store I/O.
    pub(crate) fn read_memory(
        &self,
        schema: &SchemaRef,
        request: &SeriesReadRequest,
    ) -> impl Iterator<Item = Result<RecordBatch>> {
        self.blocks.iter().filter_map(move |(block, chunks)| {
            let id = |tsid| MetricSeriesId {
                table_id: block.table_id,
                tsid,
            };
            if !matches_range(id(block.first), id(block.last), request) {
                return None;
            }
            (|| {
                let stored: HashMap<&str, _> = block
                    .columns
                    .iter()
                    .zip(chunks)
                    .map(|(column, bytes)| (column.name.as_ref(), (column, bytes)))
                    .collect();
                let mut decoded = HashMap::new();
                let mut load = |name: &str| -> Result<Arc<Decoded>> {
                    if let Some(column) = decoded.get(name) {
                        return Ok(Arc::clone(column));
                    }
                    let value = if name == TABLE_ID_COLUMN {
                        Decoded::Table(block.table_id)
                    } else if let Some((column, bytes)) = stored.get(name) {
                        decode_column_bytes(
                            column,
                            block.rows as usize,
                            block.first,
                            block.last,
                            bytes,
                        )?
                    } else {
                        Decoded::Null(block.rows as usize)
                    };
                    let value = Arc::new(value);
                    decoded.insert(name.to_string(), value.clone());
                    Ok(value)
                };
                let tsids = load(TSID_COLUMN)?;
                let Decoded::Integers(tsids) = tsids.as_ref() else {
                    return Err(invalid("missing bulk TSIDs"));
                };
                let mut selected = (0..tsids.len())
                    .filter(|&i| {
                        request
                            .ids
                            .as_ref()
                            .is_none_or(|ids| ids.contains(&id(tsids[i])))
                    })
                    .collect::<Vec<_>>();
                if let Some(discovered) = &request.discovered {
                    discovered.skip(&mut selected, |row| id(tsids[row]));
                }
                for filter in &request.filters {
                    if selected.is_empty() {
                        break;
                    }
                    load(filter.column_name())?.filter(filter, &mut selected)?;
                }
                if selected.is_empty() {
                    return Ok(None);
                }
                let columns = request
                    .projection
                    .iter()
                    .enumerate()
                    .filter(|(_, name)| {
                        name.as_str() == TABLE_ID_COLUMN || stored.contains_key(name.as_str())
                    })
                    .map(|(position, name)| Ok((position, load(name)?)))
                    .collect::<Result<Vec<_>>>()?;
                let columns = project_arrays(&columns, schema, &selected)?;
                RecordBatch::try_new(schema.clone(), columns)
                    .map(Some)
                    .context(NewRecordBatchSnafu)
            })()
            .transpose()
        })
    }

    /// Only the generic bulk iterator needs a label-bearing sparse dictionary.
    /// Keep one decoded block across consecutive sample reads.
    pub(crate) fn raw_key(
        &self,
        id: MetricSeriesId,
        cache: &mut Option<MergeBlock>,
    ) -> Result<Vec<u8>> {
        if cache.as_ref().is_none_or(|b| {
            b.table_id != id.table_id || b.tsids.last().is_none_or(|last| *last < id.tsid)
        }) {
            let pos = self
                .blocks
                .partition_point(|(b, _)| (b.table_id, b.last) < (id.table_id, id.tsid));
            let (block, chunks) = self
                .blocks
                .get(pos)
                .ok_or_else(|| invalid("missing bulk series block"))?;
            require(block.table_id == id.table_id, "missing bulk table")?;
            let mut decoded = MergeBlock {
                table_id: block.table_id,
                ..Default::default()
            };
            for (column, bytes) in block.columns.iter().zip(chunks) {
                if column.ordinal.is_none() && column.name.as_ref() != TSID_COLUMN {
                    continue;
                }
                match decode_column_bytes(
                    column,
                    block.rows as usize,
                    block.first,
                    block.last,
                    bytes,
                )? {
                    Decoded::Integers(tsids) => decoded.tsids = tsids,
                    Decoded::Strings(dict) => {
                        let ordinal = column
                            .ordinal
                            .ok_or_else(|| invalid("missing bulk tag ordinal"))?;
                        let (column_id, name) = &self.tags[ordinal as usize];
                        decoded.tags.push((
                            Tag {
                                column_id: *column_id,
                                name: name.clone(),
                            },
                            dict,
                        ));
                    }
                    _ => return Err(invalid("invalid bulk series column")),
                }
            }
            decoded
                .tags
                .sort_unstable_by(|a, b| a.0.name.cmp(&b.0.name));
            *cache = Some(decoded);
        }
        let decoded = cache
            .as_ref()
            .ok_or_else(|| invalid("missing bulk series"))?;
        let row = decoded
            .tsids
            .binary_search(&id.tsid)
            .map_err(|_| invalid("missing bulk TSID"))?;
        decoded.sparse_key(row)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn column(ordinal: Option<u32>, stored: u32, decoded: u32) -> Column {
        Column {
            name: ordinal.map_or_else(
                || TSID_COLUMN.into(),
                |ordinal| format!("tag{ordinal}").into(),
            ),
            ordinal,
            payload: metadata::PayloadReference {
                offset: u64::from(ordinal.unwrap_or_default()),
                stored,
                decoded,
                encoding: codec::INTEGER,
                compression: 0,
            },
            null_count: 0,
            bounds: None,
        }
    }

    fn wide_block(tags: u32) -> Block {
        let mut columns = vec![column(None, 16, 16), column(None, 16, 16)];
        columns.extend((0..tags).map(|ordinal| column(Some(ordinal), 16, 16)));
        Block {
            table_id: 1,
            first: 1,
            last: 1,
            rows: 1,
            columns,
        }
    }

    #[test]
    fn tags_start_after_the_fixed_columns() {
        let mut block = wide_block(70);
        assert_eq!(block_tag_start(&block), 2);
        // Per-series time bounds add two more fixed columns in front of the tags.
        block.columns.insert(2, column(None, 16, 16));
        block.columns.insert(3, column(None, 16, 16));
        assert_eq!(block_tag_start(&block), 4);
    }

    #[test]
    fn only_a_block_over_one_tag_slice_is_grouped() {
        let chunks = SERIES_PROJECTION_CHUNKS as u32;
        assert!(!has_tag_groups(&wide_block(chunks)));
        assert!(has_tag_groups(&wide_block(chunks + 1)));
    }

    #[test]
    fn a_projection_over_either_byte_limit_is_not_cached() {
        let stored = SERIES_PROJECTION_BYTES as u32;
        assert!(fits_projection([column(Some(0), stored, 1)].iter()));
        assert!(!fits_projection([column(Some(0), stored + 1, 1)].iter()));
        let decoded = SERIES_PROJECTION_DECODED_BYTES as u32;
        assert!(!fits_projection([column(Some(0), 1, decoded + 1)].iter()));
        // The limits cover the whole slice rather than one tag of it.
        let slice = [
            column(Some(0), SERIES_PROJECTION_BYTES as u32 / 2, 1),
            column(Some(1), SERIES_PROJECTION_BYTES as u32 / 2 + 1, 1),
        ];
        assert!(!fits_projection(slice.iter()));
    }
}
