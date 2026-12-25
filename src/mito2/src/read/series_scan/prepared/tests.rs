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

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use api::v1::helper::row;
use api::v1::value::ValueData;
use api::v1::{ColumnDataType, ColumnSchema, Rows};
use datafusion::execution::memory_pool::{MemoryPool, MemoryReservation};
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion_expr::{col, ident, lit};
use datatypes::arrow_array::string_array_value_at_index;
use datatypes::prelude::ConcreteDataType;
use datatypes::series::SeriesOrdering;
use datatypes::series::raw::RawSeriesChunk;
use datatypes::series::samples::SampleRef;
use store_api::codec::PrimaryKeyEncoding;
use store_api::region_engine::{
    BoundTag, PrepareRequest, QueryScanContext, RegionEngine, RegionScanner,
};
use store_api::region_request::{RegionDeleteRequest, RegionPutRequest, RegionRequest};
use store_api::storage::{ScanRequest, TimeSeriesDistribution, TimeSeriesRowSelector};

use super::*;
use crate::config::MitoConfig;
use crate::engine::MitoEngine;
use crate::read::flat_projection::FlatProjectionMapper;
use crate::read::scan_region::{PredicateGroup, ScanInput};
use crate::read::series_scan::SeriesScan;
use crate::region::MitoRegionRef;
use crate::test_util::sst_util::{new_sparse_primary_key, sst_region_metadata_with_encoding};
use crate::test_util::{TestEnv, flush_region};

#[test]
fn narthex_partition_filter_ignores_empty_and_matching_rules() {
    // Frontend-created unpartitioned regions persist Some("") rather than None.
    assert!(narthex_partition_filter(None, None).unwrap().is_none());
    assert!(narthex_partition_filter(Some(""), None).unwrap().is_none());
    let rule = partition::expr::col("tag").eq(Value::from("api"));
    let json = rule.as_json_str().unwrap();
    assert!(
        narthex_partition_filter(Some(&json), Some(&rule))
            .unwrap()
            .is_none()
    );
    assert_eq!(
        narthex_partition_filter(Some(&json), None).unwrap(),
        Some(rule)
    );
    assert!(narthex_partition_filter(Some("invalid"), None).is_err());
}

async fn fixture() -> (TestEnv, MitoEngine, MitoRegionRef) {
    indexed_fixture("last_row").await
}

async fn indexed_fixture(merge_mode: &str) -> (TestEnv, MitoEngine, MitoRegionRef) {
    let (env, engine, region) = authoritative_fixture(merge_mode).await;
    for ts in [1000, 1000, 2000] {
        write(&engine, &region, 0, ts, Some(1.0)).await;
        flush_region(&engine, region.region_id, None).await;
    }
    (env, engine, region)
}

#[rstest::rstest]
#[case::samples(false, false)]
#[case::series_indexes(true, true)]
#[case::index_waits_for_samples(true, false)]
#[tokio::test]
async fn cold_opens_overlap_and_preserve_file_order(
    #[case] first_is_index: bool,
    #[case] second_is_index: bool,
) {
    use object_store::layers::mock;
    use tokio::sync::Semaphore;

    use crate::access_layer::AccessLayer;

    struct TailReader {
        inner: mock::oio::Reader,
        first: bool,
        second_done: Arc<Semaphore>,
    }

    impl mock::oio::Read for TailReader {
        async fn open(
            &self,
            range: mock::BytesRange,
        ) -> object_store::Result<(mock::RpRead, Box<dyn mock::oio::ReadStreamDyn>)> {
            let (reply, bytes) = self.read(range).await?;
            Ok((reply, Box::new(bytes)))
        }

        async fn read(
            &self,
            range: mock::BytesRange,
        ) -> object_store::Result<(mock::RpRead, mock::Buffer)> {
            if self.first {
                drop(self.second_done.acquire().await.unwrap());
            }
            let result = self.inner.read(range).await?;
            if !self.first {
                self.second_done.add_permits(1);
            }
            Ok(result)
        }
    }

    let (_env, engine, region) = authoritative_fixture("last_row").await;
    for tsid in [1, 2] {
        write(&engine, &region, tsid, tsid as i64 * 1000, Some(1.0)).await;
        flush_region(&engine, region.region_id, None).await;
    }
    let mut input = scan_input(
        &region,
        (0..region.metadata().column_metadatas.len()).collect(),
    );
    input.files.sort_by_key(|file| file.time_range().0);
    input
        .narthex_series_indexes
        .sort_by_key(|file| file.time_range().0);
    let file_id = |is_index: bool, i: usize| {
        let files = if is_index {
            &input.narthex_series_indexes
        } else {
            &input.files
        };
        assert_eq!(files.len(), 2);
        files[i].meta_ref().file_id.to_string()
    };
    let first = file_id(first_is_index, 0);
    let second = file_id(second_is_index, 1);
    let second_done = Arc::new(Semaphore::new(0));
    let layer = mock::MockLayerBuilder::default()
        .reader_factory(Arc::new(move |path, _, inner| {
            let is_first = path.contains(&first);
            if !is_first && !path.contains(&second) {
                return inner;
            }
            Box::new(TailReader {
                inner,
                first: is_first,
                second_done: second_done.clone(),
            })
        }))
        .build()
        .unwrap();
    let access = &region.access_layer;
    input.access_layer = Arc::new(AccessLayer::new(
        access.table_dir(),
        access.path_type(),
        access.object_store().clone().layer(layer),
        access.puffin_manager_factory().clone(),
        access.intermediate_manager().clone(),
    ));
    let context = StreamContext::seq_scan_ctx(input);
    let pool: Arc<dyn MemoryPool> =
        Arc::new(datafusion::execution::memory_pool::UnboundedMemoryPool::default());
    // Serial opens deadlock on the first tail. Unordered opens return the second TSID first.
    let (sources, series) = tokio::time::timeout(
        Duration::from_secs(10),
        narthex::open_sources(&context, &context.partition_ranges(), None, &pool),
    )
    .await
    .expect("the second tail must finish while the first is blocked")
    .unwrap();
    let mut ids = Vec::new();
    for source in sources {
        use crate::series_index::format::{SampleSelection, SamplesBatch};
        let mut batches = source
            .reader
            .read(SamplesReadRequest {
                selection: SampleSelection::AllIds,
                ..Default::default()
            })
            .unwrap();
        let SamplesBatch::Metric { id, .. } = batches.try_next().await.unwrap().unwrap() else {
            panic!("expected ID-only samples");
        };
        ids.push(id.tsid);
    }
    assert_eq!(ids, [1, 2]);
    let ranges = series.iter().map(|(_, range)| *range).collect::<Vec<_>>();
    assert_eq!(ranges.len(), 2);
    assert!(ranges.is_sorted());
}

async fn parquet_fixture() -> (TestEnv, MitoEngine, MitoRegionRef) {
    let mut env = TestEnv::with_prefix("prepared-columnar").await;
    let mut metadata = sst_region_metadata_with_encoding(PrimaryKeyEncoding::Sparse);
    metadata
        .column_metadatas
        .iter_mut()
        .find(|c| c.column_id == 2)
        .unwrap()
        .column_schema
        .data_type = ConcreteDataType::float64_datatype();
    let (engine, region) = crate::series_index::prepare_region_with_metadata(
        &mut env,
        &[1000, 1000, 2000],
        MitoConfig {
            experimental_series_index_maintenance_interval: Duration::from_secs(3600),
            min_compaction_interval: Duration::from_secs(3600),
            ..Default::default()
        },
        Arc::new(metadata),
    )
    .await;
    (env, engine, region)
}

fn labels(metadata: store_api::metadata::RegionMetadataRef) -> RawLabelSource {
    RawLabelSource::PrimaryKey {
        metric_name: Arc::from("fixture"),
        physical_metadata: metadata,
        logical_tags: vec![
            BoundTag {
                column_id: 0,
                name: Arc::from("tag_0"),
            },
            BoundTag {
                column_id: 1,
                name: Arc::from("tag_1"),
            },
        ]
        .into(),
    }
}

async fn build(engine: &MitoEngine, region: &MitoRegionRef) {
    crate::test_util::reconcile_series_indexes(engine, region.region_id).await;
}

async fn write(
    engine: &MitoEngine,
    region: &MitoRegionRef,
    tsid: u64,
    timestamp: i64,
    value: Option<f64>,
) {
    write_with_tags(engine, region, tsid, timestamp, value, &["a", "x"]).await;
}

async fn write_with_tags(
    engine: &MitoEngine,
    region: &MitoRegionRef,
    tsid: u64,
    timestamp: i64,
    value: Option<f64>,
    tags: &[&str],
) {
    let metadata = region.version().metadata.clone();
    write_primary_key(
        engine,
        region,
        new_sparse_primary_key(tags, &metadata, 10, tsid),
        timestamp,
        value,
    )
    .await;
}

/// Writes one row with an explicit sparse key, so a test can force two distinct
/// series to share one tsid.
async fn write_primary_key(
    engine: &MitoEngine,
    region: &MitoRegionRef,
    primary_key: Vec<u8>,
    timestamp: i64,
    value: Option<f64>,
) {
    let request = if let Some(value) = value {
        crate::test_util::sparse_metric_put(primary_key, timestamp, Some(value))
    } else {
        let schema = vec![
            ColumnSchema {
                column_name: "__primary_key".into(),
                datatype: ColumnDataType::Binary as i32,
                semantic_type: SemanticType::Tag as i32,
                ..Default::default()
            },
            ColumnSchema {
                column_name: "ts".into(),
                datatype: ColumnDataType::TimestampMillisecond as i32,
                semantic_type: SemanticType::Timestamp as i32,
                ..Default::default()
            },
        ];
        let values = vec![
            ValueData::BinaryValue(primary_key),
            ValueData::TimestampMillisecondValue(timestamp),
        ];
        RegionRequest::Delete(RegionDeleteRequest {
            rows: Rows {
                schema,
                rows: vec![row(values)],
            },
            hint: Some(api::v1::WriteHint {
                primary_key_encoding: api::v1::PrimaryKeyEncoding::Sparse as i32,
            }),
            partition_expr_version: None,
        })
    };
    engine
        .handle_request(region.region_id, request)
        .await
        .unwrap();
}

fn verbose_metrics(scanner: &dyn RegionScanner) -> Vec<serde_json::Value> {
    let display = std::fmt::from_fn(|f| {
        scanner.fmt_as(datafusion::physical_plan::DisplayFormatType::Verbose, f)
    });
    let text = display.to_string();
    let (_, metrics) = text.split_once("\"metrics_per_partition\": ").unwrap();
    serde_json::from_str(metrics.strip_suffix('}').unwrap()).unwrap()
}

fn plan_metric(metrics: &ExecutionPlanMetricsSet, name: &str) -> usize {
    metrics
        .clone_inner()
        .iter()
        .find(|metric| metric.value().name() == name)
        .map(|metric| metric.value().as_usize())
        .unwrap_or_else(|| panic!("plan metric {name} is not registered"))
}

fn narthex_metric(reported: &[serde_json::Value], group: &str, name: &str) -> u64 {
    reported
        .iter()
        .map(|partition| {
            partition
                .pointer(&format!("/metrics/narthex_metrics/{group}/{name}"))
                .and_then(|value| value.as_u64())
                .unwrap_or_default()
        })
        .sum()
}

fn narthex_count(reported: &[serde_json::Value], name: &str) -> u64 {
    narthex_metric(reported, "counts", name)
}

fn narthex_bytes(reported: &[serde_json::Value], name: &str) -> u64 {
    narthex_metric(reported, "bytes", name)
}

/// Rows the verbose scan reported for one sample file.
fn narthex_file_rows(reported: &[serde_json::Value], file: &crate::sst::file::RegionFileId) -> u64 {
    let key = file.to_string();
    reported
        .iter()
        .map(|partition| {
            partition["metrics"]["top_file_metrics"]
                .get(&key)
                .and_then(|metrics| metrics.get("num_rows"))
                .and_then(|rows| rows.as_u64())
                .unwrap_or_default()
        })
        .sum()
}

async fn scan_rows(
    engine: &MitoEngine,
    region_id: store_api::storage::RegionId,
    request: ScanRequest,
) -> (Vec<(u32, u64, i64, f64)>, Vec<serde_json::Value>) {
    let ctx = QueryScanContext {
        explain_verbose: true,
        ..Default::default()
    };
    scan_rows_with_context(engine, region_id, request, &ctx).await
}

async fn scan_rows_with_context(
    engine: &MitoEngine,
    region_id: store_api::storage::RegionId,
    request: ScanRequest,
    ctx: &QueryScanContext,
) -> (Vec<(u32, u64, i64, f64)>, Vec<serde_json::Value>) {
    let scan = engine.handle_query(region_id, request).await.unwrap();
    let metrics = ExecutionPlanMetricsSet::new();
    let mut rows = Vec::new();
    for partition in 0..scan.properties().num_partitions().max(1) {
        let batches = common_recordbatch::RecordBatches::try_collect(
            scan.scan_partition(ctx, &metrics, partition).unwrap(),
        )
        .await
        .unwrap();
        for batch in batches.iter() {
            let table_id = batch
                .column_by_name(DATA_SCHEMA_TABLE_ID_COLUMN_NAME)
                .unwrap()
                .as_any()
                .downcast_ref::<datatypes::arrow::array::UInt32Array>()
                .unwrap();
            let tsid = batch
                .column_by_name(DATA_SCHEMA_TSID_COLUMN_NAME)
                .unwrap()
                .as_any()
                .downcast_ref::<datatypes::arrow::array::UInt64Array>()
                .unwrap();
            let time = batch
                .column_by_name("ts")
                .unwrap()
                .as_any()
                .downcast_ref::<datatypes::arrow::array::TimestampMillisecondArray>()
                .unwrap();
            let field = batch
                .column_by_name("field_0")
                .unwrap()
                .as_any()
                .downcast_ref::<datatypes::arrow::array::Float64Array>()
                .unwrap();
            rows.extend((0..batch.num_rows()).map(|row| {
                (
                    table_id.value(row),
                    tsid.value(row),
                    time.value(row),
                    field.value(row),
                )
            }));
        }
    }
    let reported = verbose_metrics(scan.as_ref());
    (rows, reported)
}

async fn last_row_scan_with_identities(
    engine: &MitoEngine,
    region_id: store_api::storage::RegionId,
    filters: Vec<datafusion_expr::Expr>,
    configure: impl FnOnce(&mut ScanRequest),
) -> (Vec<(u32, u64, i64, f64)>, Vec<serde_json::Value>) {
    let mut request = ScanRequest {
        filters,
        series_row_selector: Some(TimeSeriesRowSelector::LastRow { after_merge: true }),
        ..Default::default()
    };
    configure(&mut request);
    scan_rows(engine, region_id, request).await
}

async fn last_row_scan(
    engine: &MitoEngine,
    region_id: store_api::storage::RegionId,
    filters: Vec<datafusion_expr::Expr>,
    configure: impl FnOnce(&mut ScanRequest),
) -> (Vec<(i64, f64)>, Vec<serde_json::Value>) {
    let (rows, reported) =
        last_row_scan_with_identities(engine, region_id, filters, configure).await;
    (
        rows.into_iter()
            .map(|(_, _, time, field)| (time, field))
            .collect(),
        reported,
    )
}

async fn disjoint_last_row_fixture() -> (TestEnv, MitoEngine, MitoRegionRef) {
    let (env, engine, region) = authoritative_fixture("last_row").await;
    for batch in 0..4 {
        for offset in 0..32 {
            let timestamp = batch * 1000 + offset;
            write(
                &engine,
                &region,
                7,
                timestamp,
                Some(timestamp as f64 + 0.25),
            )
            .await;
        }
        flush_region(&engine, region.region_id, None).await;
    }
    build(&engine, &region).await;
    (env, engine, region)
}

#[tokio::test]
async fn last_row_disjoint_flushes_reduce_block_decode() {
    let (_env, engine, region) = disjoint_last_row_fixture().await;
    let (full_rows, full_reported) =
        scan_rows(&engine, region.region_id, ScanRequest::default()).await;
    assert_eq!(full_rows.len(), 128);
    let full_requested = narthex_bytes(&full_reported, "requested");
    let full_blocks = narthex_count(&full_reported, "blocks");
    assert!(full_requested > 0);
    assert!(full_blocks > 0);

    use datafusion_common::ScalarValue;
    let timestamp = |value| lit(ScalarValue::TimestampMillisecond(Some(value), None));
    let (control_rows, control_reported) = last_row_scan_with_identities(
        &engine,
        region.region_id,
        vec![
            col("ts").gt_eq(timestamp(3000)),
            col("ts").lt(timestamp(3032)),
        ],
        |_| {},
    )
    .await;
    assert_eq!(control_rows, vec![(10, 7, 3031, 3031.25)]);
    let control_requested = narthex_bytes(&control_reported, "requested");
    let control_blocks = narthex_count(&control_reported, "blocks");
    assert!(control_requested > 0);
    assert!(control_blocks > 0);
    assert!(control_requested < full_requested);
    assert!(control_blocks < full_blocks);

    let (rows, reported) =
        last_row_scan_with_identities(&engine, region.region_id, Vec::new(), |_| {}).await;
    assert_eq!(rows, vec![(10, 7, 3031, 3031.25)]);
    let requested = narthex_bytes(&reported, "requested");
    let blocks = narthex_count(&reported, "blocks");
    assert!(requested > 0);
    assert!(blocks > 0);
    assert!(
        requested < full_requested,
        "latest-only read must request fewer sample payload bytes than a full scan: {requested} >= {full_requested}"
    );
    assert!(
        requested <= control_requested,
        "latest-only read must not request more sample payload bytes than the time-bounded latest-block control: {requested} > {control_requested}"
    );
    assert!(
        blocks < full_blocks,
        "latest-only read must visit fewer sample blocks than a full scan: {blocks} >= {full_blocks}"
    );
    assert!(
        blocks <= control_blocks,
        "latest-only read must not visit more sample blocks than the time-bounded latest-block control: {blocks} > {control_blocks}"
    );
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn last_row_disjoint_flushes_keep_older_only_series() {
    let (_env, engine, region) = authoritative_fixture("last_row").await;
    for offset in 0..32 {
        let timestamp = 1000 + offset;
        write_with_tags(
            &engine,
            &region,
            1,
            timestamp,
            Some(1000.0 + offset as f64),
            &["a", "x"],
        )
        .await;
        write_with_tags(
            &engine,
            &region,
            2,
            timestamp,
            Some(2000.0 + offset as f64),
            &["b", "y"],
        )
        .await;
    }
    flush_region(&engine, region.region_id, None).await;
    for offset in 0..32 {
        let timestamp = 2000 + offset;
        write_with_tags(
            &engine,
            &region,
            1,
            timestamp,
            Some(3000.0 + offset as f64),
            &["a", "x"],
        )
        .await;
    }
    flush_region(&engine, region.region_id, None).await;
    build(&engine, &region).await;

    let (full_rows, full_reported) =
        scan_rows(&engine, region.region_id, ScanRequest::default()).await;
    assert_eq!(full_rows.len(), 96);
    let full_requested = narthex_bytes(&full_reported, "requested");
    let full_blocks = narthex_count(&full_reported, "blocks");
    assert!(full_requested > 0);
    assert!(full_blocks > 0);

    let (mut rows, reported) =
        last_row_scan_with_identities(&engine, region.region_id, Vec::new(), |_| {}).await;
    rows.sort_unstable_by_key(|(table_id, tsid, time, _)| (*table_id, *tsid, *time));
    assert_eq!(rows, vec![(10, 1, 2031, 3031.0), (10, 2, 1031, 2031.0)]);
    let requested = narthex_bytes(&reported, "requested");
    let blocks = narthex_count(&reported, "blocks");
    assert!(requested > 0);
    assert!(blocks > 0);
    assert!(
        requested < full_requested,
        "latest-only read must request fewer sample payload bytes than a full scan while keeping the older-only series: {requested} >= {full_requested}"
    );
    assert!(
        blocks < full_blocks,
        "latest-only read must visit fewer sample blocks than a full scan while keeping the older-only series: {blocks} >= {full_blocks}"
    );
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn last_row_exact_bounds_clip_before_tail_reduction() {
    let (_env, engine, region) = disjoint_last_row_fixture().await;
    use datafusion_common::ScalarValue;
    let timestamp = |value| lit(ScalarValue::TimestampMillisecond(Some(value), None));
    let (rows, reported) = last_row_scan(
        &engine,
        region.region_id,
        vec![
            col("ts").gt_eq(timestamp(2010)),
            col("ts").lt(timestamp(2025)),
        ],
        |_| {},
    )
    .await;
    assert_eq!(rows, vec![(2024, 2024.25)]);
    assert_eq!(2, narthex_count(&reported, "output_rows"));
    assert!(narthex_count(&reported, "decoded_rows") >= 32);
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn last_row_overlapping_ssts_skip_only_strictly_newer_series() {
    let (_env, engine, region) = authoritative_fixture("last_row").await;
    // The first flush has the highest upper bound, but its B@200 loses on sequence.
    for ts in 180..200 {
        write(&engine, &region, 1, ts, Some(ts as f64)).await;
    }
    write(&engine, &region, 1, 300, Some(30.0)).await;
    write_with_tags(&engine, &region, 2, 200, Some(1.0), &["b", "y"]).await;
    flush_region(&engine, region.region_id, None).await;
    for ts in 191..=200 {
        write(&engine, &region, 1, ts, Some(10.0)).await;
        write_with_tags(&engine, &region, 2, ts, Some(20.0), &["b", "y"]).await;
    }
    flush_region(&engine, region.region_id, None).await;
    build(&engine, &region).await;

    let (_, control) = scan_rows(&engine, region.region_id, ScanRequest::default()).await;
    let (mut rows, reported) =
        last_row_scan_with_identities(&engine, region.region_id, Vec::new(), |_| {}).await;
    rows.sort_unstable_by_key(|row| row.1);
    assert_eq!(rows, vec![(10, 1, 300, 30.0), (10, 2, 200, 20.0)]);
    assert_eq!(4, narthex_count(&control, "blocks"));
    assert_eq!(3, narthex_count(&reported, "blocks"));
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn witness_soft_cap_replays_in_order_and_releases_on_drop() {
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
    for early_drop in [false, true] {
        let inputs = [1, 2, 3].map(|tsid| RawInput::FloatPut {
            key: candidate_key(tsid),
            block: format::FloatPutBlock {
                time: format::SampleTimestamps::Explicit(vec![10].into()),
                values: vec![1.0].into(),
                sequence: format::PutSequence::Constant(1),
            },
        });
        // Only the first item fits. The second crosses the cap and the third stays upstream.
        let bytes = raw_input_memory(&inputs[0]) + size_of::<(RawInput, usize)>();
        let mut used = CROSS_SOURCE_SKIP_BUFFER_LIMIT - bytes;
        let reservation = Arc::new(MemoryConsumer::new("witness").register(&pool));
        let source = futures::stream::iter(inputs.map(Ok)).boxed();
        let WitnessOutcome::Stream(mut stream) =
            consume_witness_stream(source, reservation, &pool, &mut used, true, Some(5), true)
                .await
                .unwrap()
        else {
            panic!("an incomplete source must stream without a witness");
        };
        assert_eq!(used, CROSS_SOURCE_SKIP_BUFFER_LIMIT);
        assert_eq!(pool.reserved(), bytes);
        for tsid in 1..=3 {
            let RawInput::FloatPut { key, .. } = stream.try_next().await.unwrap().unwrap() else {
                panic!("expected FloatPut");
            };
            assert_eq!(key, candidate_key(tsid));
            if early_drop {
                break;
            }
        }
        if !early_drop {
            assert!(stream.try_next().await.unwrap().is_none());
            assert_eq!(pool.reserved(), 0);
        }
        drop(stream);
        assert_eq!(pool.reserved(), 0);
    }
}

#[test]
fn witness_map_growth_charges_the_next_table_before_growing() {
    use datafusion::execution::memory_pool::GreedyMemoryPool;

    let retained = witness_map_bytes(3).unwrap();
    let grown = witness_map_bytes(7).unwrap();
    // One byte short of the retained table plus the next table in full.
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(retained + grown - 1));
    let reservation = MemoryConsumer::new("ColumnarSamplesWitnesses").register(&pool);
    let mut witnesses = HashMap::new();
    for tsid in 0..3 {
        assert!(admit_witness(&mut witnesses, candidate_key(tsid), &reservation).is_some());
    }
    assert_eq!(witnesses.capacity(), 3);
    assert_eq!(reservation.size(), retained);
    assert_eq!(pool.reserved(), retained);

    // A repeated key does not need the next table.
    assert!(admit_witness(&mut witnesses, candidate_key(0), &reservation).is_some());
    assert_eq!(witnesses.capacity(), 3);
    assert_eq!(reservation.size(), retained);

    // A vacant key needs the whole next table, not only its difference from `retained`.
    assert!(admit_witness(&mut witnesses, candidate_key(3), &reservation).is_none());
    assert_eq!(witnesses.capacity(), 3);
    assert_eq!(reservation.size(), retained);
    assert_eq!(pool.reserved(), retained);

    drop(reservation);
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test]
async fn last_row_overlapping_soft_cap_reads_remaining_blocks_once() {
    use datafusion::execution::memory_pool::{MemoryPool, UnboundedMemoryPool};

    let (_env, engine, region) = authoritative_fixture("last_row").await;
    write(&engine, &region, 1, 100, Some(1.0)).await;
    // B alone exceeds the witness cap: each flat row retains at least its Float64 value,
    // timestamp and sequence, so 49152 rows are more than 1 MiB of that accounting.
    let rows = 49_152;
    let key = new_sparse_primary_key(&["b", "y"], &region.metadata(), 10, 2);
    let RegionRequest::Put(mut put) =
        crate::test_util::sparse_metric_put(key.clone(), 0, Some(0.0))
    else {
        unreachable!()
    };
    put.rows.rows.extend((1..rows).map(|ts| {
        row(vec![
            ValueData::BinaryValue(key.clone()),
            ValueData::TimestampMillisecondValue(ts),
            ValueData::F64Value(ts as f64),
        ])
    }));
    engine
        .handle_request(region.region_id, RegionRequest::Put(put))
        .await
        .unwrap();
    flush_region(&engine, region.region_id, None).await;

    // The newest SST overlaps B, but proves A's older block unnecessary.
    for ts in 20_000..20_010 {
        write(&engine, &region, 1, ts, Some(2.0)).await;
    }
    write(&engine, &region, 1, 60_000, Some(3.0)).await;
    flush_region(&engine, region.region_id, None).await;
    build(&engine, &region).await;

    let pool = Arc::new(UnboundedMemoryPool::default());
    let ctx = QueryScanContext {
        explain_verbose: true,
        memory_pool: pool.clone(),
    };
    let mut blocks = Vec::new();
    for after_merge in [false, true] {
        let request = ScanRequest {
            series_row_selector: Some(TimeSeriesRowSelector::LastRow { after_merge }),
            ..Default::default()
        };
        let (mut result, reported) =
            scan_rows_with_context(&engine, region.region_id, request, &ctx).await;
        result.sort_unstable_by_key(|row| row.1);
        assert_eq!(result, [(10, 1, 60_000, 3.0), (10, 2, 49_151, 49_151.0)]);
        assert_eq!(pool.reserved(), 0);
        if after_merge {
            // The newest file contributes 11 rows. All other decoded rows are B.
            let output_rows = narthex_count(&reported, "output_rows");
            assert_eq!(output_rows, rows as u64 + 11);
            assert!(
                (output_rows as usize - 11) * 3 * size_of::<u64>() > CROSS_SOURCE_SKIP_BUFFER_LIMIT
            );
        }
        blocks.push(narthex_count(&reported, "blocks"));
    }
    // The samples writer starts a new block every `block_rows` rows of one series, so the
    // older file holds `rows / block_rows` blocks of series B beside A's single block and
    // the newest file holds one block.
    let block_rows = crate::series_index::samples::ColumnarSamplesFormat::default().block_rows;
    let older_blocks = 1 + (rows as usize).div_ceil(block_rows) as u64;
    assert_eq!(blocks[0], older_blocks + 1);
    // The newest file's witness of A prunes exactly A's block in the older file.
    assert_eq!(blocks[0] - blocks[1], 1);
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn last_row_overlapping_memtable_newer_put_skips_sst_payloads() {
    let (_env, engine, region) = disjoint_last_row_fixture().await;
    write(&engine, &region, 7, 3020, Some(1.0)).await;
    write(&engine, &region, 7, 4000, Some(2.0)).await;
    let (rows, reported) =
        last_row_scan_with_identities(&engine, region.region_id, Vec::new(), |_| {}).await;
    assert_eq!(rows, vec![(10, 7, 4000, 2.0)]);
    assert_eq!(0, narthex_count(&reported, "blocks"));
    assert_eq!(0, narthex_bytes(&reported, "requested"));
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn last_row_overlapping_delete_prevents_later_source_from_pruning_oldest_put() {
    let (_env, engine, region) = authoritative_fixture("last_row").await;
    for ts in 91..=100 {
        write(&engine, &region, 1, ts, Some(ts as f64)).await;
    }
    flush_region(&engine, region.region_id, None).await;
    // While scanning newest upper bound first, the Delete at 200 precedes the
    // superseded Put at 200. That Put cannot prove the oldest source unnecessary.
    for end in [200, 300] {
        for ts in end - 19..=end {
            write_with_tags(&engine, &region, 2, ts, Some(ts as f64), &["b", "y"]).await;
        }
        write(&engine, &region, 1, 200, (end == 200).then_some(200.0)).await;
        flush_region(&engine, region.region_id, None).await;
    }
    build(&engine, &region).await;
    let (mut rows, _) =
        last_row_scan_with_identities(&engine, region.region_id, Vec::new(), |_| {}).await;
    rows.sort_unstable_by_key(|row| row.1);
    assert_eq!(rows, vec![(10, 1, 100, 100.0), (10, 2, 300, 300.0)]);
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn last_row_overlapping_tombstone_disables_block_tail() {
    let (_env, engine, region) = authoritative_fixture("last_row").await;
    for timestamp in 0..64 {
        write(
            &engine,
            &region,
            7,
            timestamp,
            Some(timestamp as f64 + 0.25),
        )
        .await;
    }
    flush_region(&engine, region.region_id, None).await;
    let key = new_sparse_primary_key(&["a", "x"], &region.metadata(), 10, 7);
    write_primary_key(&engine, &region, key.clone(), 62, None).await;
    write_primary_key(&engine, &region, key, 63, None).await;
    flush_region(&engine, region.region_id, None).await;
    build(&engine, &region).await;
    let (rows, reported) = last_row_scan(&engine, region.region_id, Vec::new(), |_| {}).await;
    assert_eq!(rows, vec![(61, 61.25)]);
    assert_eq!(66, narthex_count(&reported, "output_rows"));
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn last_row_active_memtable_skips_only_covered_sst_series() {
    let (_env, engine, region) = authoritative_fixture("last_row").await;
    for ts in 1000..1032 {
        write(&engine, &region, 1, ts, Some(ts as f64)).await;
        write_with_tags(
            &engine,
            &region,
            2,
            ts,
            Some(ts as f64 + 1000.0),
            &["b", "y"],
        )
        .await;
    }
    flush_region(&engine, region.region_id, None).await;
    build(&engine, &region).await;
    write(&engine, &region, 1, 2000, Some(42.0)).await;

    use datafusion_common::ScalarValue;
    let cutoff = lit(ScalarValue::TimestampMillisecond(Some(2000), None));
    let (mut rows, before) = last_row_scan_with_identities(
        &engine,
        region.region_id,
        vec![col("ts").lt(cutoff)],
        |_| {},
    )
    .await;
    rows.sort_unstable_by_key(|row| row.1);
    assert_eq!(rows, vec![(10, 1, 1031, 1031.0), (10, 2, 1031, 2031.0)]);
    assert!(narthex_bytes(&before, "requested") > 0);

    let (_, control) =
        last_row_scan_with_identities(&engine, region.region_id, Vec::new(), |request| {
            request.series_row_selector =
                Some(TimeSeriesRowSelector::LastRow { after_merge: false });
        })
        .await;
    let (mut rows, partial) =
        last_row_scan_with_identities(&engine, region.region_id, Vec::new(), |_| {}).await;
    rows.sort_unstable_by_key(|row| row.1);
    assert_eq!(rows, vec![(10, 1, 2000, 42.0), (10, 2, 1031, 2031.0)]);
    let blocks = narthex_count(&partial, "blocks");
    let bytes = narthex_bytes(&partial, "requested");
    assert!(blocks > 0 && blocks < narthex_count(&control, "blocks"));
    assert!(bytes > 0 && bytes < narthex_bytes(&control, "requested"));

    write_with_tags(&engine, &region, 2, 2001, Some(43.0), &["b", "y"]).await;
    let (mut rows, covered) =
        last_row_scan_with_identities(&engine, region.region_id, Vec::new(), |_| {}).await;
    rows.sort_unstable_by_key(|row| row.1);
    assert_eq!(rows, vec![(10, 1, 2000, 42.0), (10, 2, 2001, 43.0)]);
    assert_eq!(0, narthex_count(&covered, "blocks"));
    assert_eq!(0, narthex_bytes(&covered, "requested"));
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn last_row_active_memtable_delete_only_keeps_older_put() {
    let (_env, engine, region) = authoritative_fixture("last_row").await;
    for ts in 1000..1032 {
        write(&engine, &region, 1, ts, Some(ts as f64)).await;
    }
    flush_region(&engine, region.region_id, None).await;
    build(&engine, &region).await;
    write(&engine, &region, 1, 2000, None).await;
    let (rows, reported) =
        last_row_scan_with_identities(&engine, region.region_id, Vec::new(), |_| {}).await;
    assert_eq!(rows, vec![(10, 1, 1031, 1031.0)]);
    assert!(narthex_bytes(&reported, "requested") > 0);
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn last_row_overlapping_memtable_disables_block_tail() {
    let (_env, engine, region) = disjoint_last_row_fixture().await;
    let key = new_sparse_primary_key(&["a", "x"], &region.metadata(), 10, 7);
    write_primary_key(&engine, &region, key.clone(), 3030, None).await;
    write_primary_key(&engine, &region, key, 3031, None).await;
    let (rows, reported) = last_row_scan(&engine, region.region_id, Vec::new(), |_| {}).await;
    assert_eq!(rows, vec![(3029, 3029.25)]);
    assert_eq!(128, narthex_count(&reported, "output_rows"));
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn last_row_snapshot_sequence_disables_block_tail() {
    let (_env, engine, region) = disjoint_last_row_fixture().await;
    let (rows, reported) = last_row_scan(&engine, region.region_id, Vec::new(), |request| {
        request.snapshot_on_scan = true;
        request.memtable_max_sequence = Some(1_000_000);
    })
    .await;
    assert_eq!(rows, vec![(3031, 3031.25)]);
    assert_eq!(128, narthex_count(&reported, "output_rows"));
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn last_row_time_replay_disables_block_tail() {
    let (_env, engine, region) = disjoint_last_row_fixture().await;
    use datafusion_common::ScalarValue;
    let timestamp = |value| lit(ScalarValue::TimestampMillisecond(Some(value), None));
    let (rows, reported) = last_row_scan(
        &engine,
        region.region_id,
        vec![
            col("ts").not_eq(timestamp(3030)),
            col("ts").not_eq(timestamp(3031)),
        ],
        |_| {},
    )
    .await;
    assert_eq!(rows, vec![(3029, 3029.25)]);
    assert_eq!(128, narthex_count(&reported, "output_rows"));
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn last_row_field_residual_disables_block_tail() {
    let (_env, engine, region) = disjoint_last_row_fixture().await;
    let (rows, reported) = last_row_scan(
        &engine,
        region.region_id,
        vec![col("field_0").gt(lit(0.0))],
        |_| {},
    )
    .await;
    assert_eq!(rows, vec![(3031, 3031.25)]);
    assert_eq!(128, narthex_count(&reported, "output_rows"));
    engine.stop().await.unwrap();
}

fn scanner(region: &MitoRegionRef) -> SeriesScan {
    SeriesScan::new(scan_input(
        region,
        (0..region.metadata().column_metadatas.len()).collect(),
    ))
}

fn scan_input(region: &MitoRegionRef, projection: Vec<usize>) -> ScanInput {
    let version = region.version();
    let mapper = FlatProjectionMapper::new(&version.metadata, projection).unwrap();
    ScanInput::builder(region.access_layer.clone(), mapper)
        .with_files(
            version
                .ssts
                .levels()
                .iter()
                .flat_map(|level| level.files())
                .cloned()
                .collect(),
        )
        .with_merge_mode(version.options.merge_mode())
        .with_narthex_format(version.options.sst_format == Some(crate::sst::FormatType::Narthex))
        .with_narthex_series_indexes(version.ssts.series_indexes().values().cloned().collect())
        .with_predicate(
            PredicateGroup::new(
                &version.metadata,
                &[col("tag_0").eq(lit("a")), col("field_0").gt(lit(0.0))],
            )
            .unwrap(),
        )
        .build()
}

fn id_bytes(chunk: &RawSeriesChunk) -> Vec<u8> {
    match &chunk.identity {
        SeriesIdentity::Metric(id) => [
            id.table_id.to_be_bytes().as_slice(),
            id.tsid.to_be_bytes().as_slice(),
        ]
        .concat(),
        SeriesIdentity::PrimaryKey(bytes) => bytes.to_vec(),
    }
}

fn rows(chunks: &[RawSeriesChunk]) -> Vec<(Vec<u8>, i64, f64)> {
    chunks
        .iter()
        .flat_map(|chunk| {
            (0..chunk.time.len()).map(move |i| {
                let SampleRef::Float(value) = chunk.fields.get(0).unwrap().sample(i) else {
                    panic!("expected float");
                };
                (
                    {
                        let (table, tsid) = match &chunk.identity {
                            SeriesIdentity::Metric(id) => (id.table_id, id.tsid),
                            SeriesIdentity::PrimaryKey(bytes) => {
                                SparsePrimaryKeyCodec::schemaless()
                                    .decode_ids(bytes)
                                    .unwrap()
                            }
                        };
                        [
                            table.to_be_bytes().as_slice(),
                            tsid.to_be_bytes().as_slice(),
                        ]
                        .concat()
                    },
                    chunk.time.timestamp(i).unwrap(),
                    value,
                )
            })
        })
        .collect()
}

fn samples(chunks: &[RawSeriesChunk]) -> Vec<(i64, f64)> {
    rows(chunks)
        .into_iter()
        .map(|(_, time, value)| (time, value))
        .collect()
}

/// Reads the raw path of every partition, checks each stream declares `ordering`, and returns the
/// samples ordered by time so a check does not depend on how range grouping spread a memtable.
async fn all_raw_samples(
    scanner: &dyn RegionScanner,
    ctx: &QueryScanContext,
    metrics: &ExecutionPlanMetricsSet,
    binding: &RawLabelSource,
    ordering: SeriesOrdering,
) -> Vec<(i64, f64)> {
    let mut collected = Vec::new();
    for partition in 0..scanner.properties().num_partitions().max(1) {
        let stream = scanner
            .scan_series_partition(ctx, metrics, partition, binding)
            .unwrap()
            .unwrap();
        assert_eq!(ordering, stream.ordering());
        collected.extend(samples(&stream.try_collect::<Vec<_>>().await.unwrap()));
    }
    collected.sort_unstable_by_key(|(time, _)| *time);
    collected
}

#[derive(Debug)]
struct CandidateReservationPool {
    current: AtomicUsize,
    peak: AtomicUsize,
    positive_growth: AtomicUsize,
    fail_grow: AtomicBool,
    released: tokio::sync::Notify,
    label_bytes: AtomicUsize,
    labels_released: tokio::sync::Notify,
}

impl std::fmt::Display for CandidateReservationPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("candidate-reservation-test")
    }
}

impl CandidateReservationPool {
    fn new() -> Self {
        Self {
            current: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            positive_growth: AtomicUsize::new(0),
            fail_grow: AtomicBool::new(false),
            released: tokio::sync::Notify::new(),
            label_bytes: AtomicUsize::new(0),
            labels_released: tokio::sync::Notify::new(),
        }
    }

    fn account_grow(&self, reservation: &MemoryReservation, amount: usize) {
        match reservation.consumer().name() {
            "ColumnarPreparedSource" => {
                let current = self.current.fetch_add(amount, Ordering::Relaxed) + amount;
                self.peak.fetch_max(current, Ordering::Relaxed);
                self.positive_growth.fetch_add(amount, Ordering::Relaxed);
            }
            "ColumnarSeriesLabelBatch" => {
                self.label_bytes.fetch_add(amount, Ordering::Relaxed);
            }
            _ => {}
        }
    }
}

impl MemoryPool for CandidateReservationPool {
    fn name(&self) -> &str {
        "candidate-reservation-test"
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.account_grow(reservation, additional);
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        match reservation.consumer().name() {
            "ColumnarPreparedSource" => {
                self.current.fetch_sub(shrink, Ordering::Relaxed);
                self.released.notify_one();
            }
            "ColumnarSeriesLabelBatch" => {
                self.label_bytes.fetch_sub(shrink, Ordering::Relaxed);
                self.labels_released.notify_one();
            }
            _ => {}
        }
    }

    fn try_grow(
        &self,
        reservation: &MemoryReservation,
        additional: usize,
    ) -> datafusion::common::Result<()> {
        if self.fail_grow.load(Ordering::Acquire)
            && matches!(
                reservation.consumer().name(),
                "ColumnarPreparedSource" | "ColumnarSeriesLabelBatch"
            )
        {
            return Err(datafusion::common::DataFusionError::ResourcesExhausted(
                "injected late discovery failure".to_string(),
            ));
        }
        self.account_grow(reservation, additional);
        Ok(())
    }

    fn reserved(&self) -> usize {
        self.current.load(Ordering::Relaxed)
    }
}

#[tokio::test]
#[allow(clippy::print_stderr)]
async fn narthex_single_partition_streams_windows_and_cancels_after_first_chunk() {
    const SERIES: u64 = 20_000;
    let (_env, engine, region) = narthex_region(
        "prepared-window-streaming",
        store_api::storage::RegionId::new(94, 0),
        false,
    )
    .await;
    let key = new_sparse_primary_key(&["a", "x"], &region.metadata(), 10, 0);
    let RegionRequest::Put(mut put) = crate::test_util::sparse_metric_put(key, 1_000, Some(1.0))
    else {
        unreachable!();
    };
    let template = put.rows.rows[0].clone();
    put.rows.rows.clear();
    put.rows.rows.reserve(SERIES as usize);
    for tsid in 0..SERIES {
        let mut row = template.clone();
        let host = format!("host-{tsid:05}");
        row.values[0].value_data = Some(ValueData::BinaryValue(new_sparse_primary_key(
            &[&host, "x"],
            &region.metadata(),
            10,
            tsid,
        )));
        row.values[1].value_data = Some(ValueData::TimestampMillisecondValue(tsid as i64 + 1_000));
        row.values[2].value_data = Some(ValueData::F64Value(tsid as f64 + 1.0));
        put.rows.rows.push(row);
    }
    engine
        .handle_request(region.region_id, RegionRequest::Put(put))
        .await
        .unwrap();
    flush_region(&engine, region.region_id, None).await;
    assert_eq!(1, region.version().ssts.series_indexes().len());

    let warmup = engine
        .handle_query(
            region.region_id,
            ScanRequest {
                distribution: Some(TimeSeriesDistribution::PerSeries),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let warmup_binding = labels(warmup.metadata());
    let warmup_metrics = ExecutionPlanMetricsSet::new();
    let warmup_source = warmup
        .prepare_series(
            &QueryScanContext::default(),
            &warmup_metrics,
            &warmup_binding,
        )
        .await
        .unwrap()
        .unwrap();
    let warmup_stream = warmup_source
        .read_series(0..warmup_source.num_series())
        .unwrap();
    let warmup_chunks = warmup_stream.try_collect::<Vec<_>>().await.unwrap();
    assert_eq!(SERIES as usize, warmup_chunks.len());
    drop(warmup_chunks);
    drop(warmup_source);
    drop(warmup);

    let reference = engine
        .handle_query(
            region.region_id,
            ScanRequest {
                distribution: Some(TimeSeriesDistribution::PerSeries),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let reference_binding = labels(reference.metadata());
    let reference_metrics = ExecutionPlanMetricsSet::new();
    let reference_context = QueryScanContext {
        explain_verbose: true,
        ..Default::default()
    };
    let reference_started = std::time::Instant::now();
    let reference_source = reference
        .prepare_series(&reference_context, &reference_metrics, &reference_binding)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(SERIES as usize, reference_source.num_series());
    let mut reference_stream = reference_source
        .read_series(0..reference_source.num_series())
        .unwrap();
    let mut expected = Vec::new();
    let reference_first = reference_stream
        .try_next()
        .await
        .unwrap()
        .expect("reference first chunk");
    let reference_first_result = reference_started.elapsed();
    expected.push(reference_first);
    expected.extend(reference_stream.try_collect::<Vec<_>>().await.unwrap());
    let reference_eof = reference_started.elapsed();
    let reference_reported = verbose_metrics(reference.as_ref());

    let scan = engine
        .handle_query(
            region.region_id,
            ScanRequest {
                distribution: Some(TimeSeriesDistribution::PerSeries),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let binding = labels(scan.metadata());
    let pool = Arc::new(CandidateReservationPool::new());
    let context = QueryScanContext {
        memory_pool: pool.clone(),
        ..Default::default()
    };
    assert_eq!(1, scan.properties().num_partitions());
    assert_eq!(SERIES as usize, expected.len());
    assert!(expected.iter().all(|chunk| chunk.metric.is_some()));
    let first_tags = expected[0].metric.as_ref().unwrap().tags();
    let last_tags = expected.last().unwrap().metric.as_ref().unwrap().tags();
    assert_ne!(first_tags, last_tags);
    let expected_rows = rows(&expected);
    let window_metrics = ExecutionPlanMetricsSet::new();
    let window_started = std::time::Instant::now();
    let stream = scan
        .scan_series_partition(
            &QueryScanContext {
                explain_verbose: true,
                ..context
            },
            &window_metrics,
            0,
            &binding,
        )
        .unwrap()
        .unwrap();
    assert_eq!(SeriesOrdering::KeyThenTime, stream.ordering());
    assert!(same_labels(stream.label_source(), &binding));
    let mut stream = Box::pin(stream);
    let first = stream.try_next().await.unwrap().expect("first chunk");
    let window_first_result = window_started.elapsed();
    let candidate_growth_at_first = pool.positive_growth.load(Ordering::Relaxed);
    let candidate_peak_at_first = pool.peak.load(Ordering::Relaxed);
    assert!(first.is_last);
    assert_eq!(expected[0].identity, first.identity);
    assert_eq!(
        expected[0].metric.as_ref().unwrap().tags(),
        first.metric.as_ref().unwrap().tags()
    );
    let lower_bound = SERIES as usize * size_of::<Candidate>();
    assert!(candidate_growth_at_first > 0);
    assert!(
        candidate_peak_at_first < lower_bound,
        "candidate reservation peak at first chunk {candidate_peak_at_first} reached full-candidate slot lower bound {lower_bound}"
    );
    assert!(
        candidate_growth_at_first < lower_bound,
        "positive candidate-reservation growth at first chunk {candidate_growth_at_first} reached full-candidate slot lower bound {lower_bound}"
    );
    drop(stream);
    drop(scan);
    // Streamed-window metrics land in the plan set before the stream reaches EOF.
    let cancelled_early_windows = plan_metric(&window_metrics, "narthex_prepare_early_windows");
    assert!(
        cancelled_early_windows >= 1,
        "a streamed scan cancelled after one chunk must report its early windows, got {cancelled_early_windows}"
    );
    assert!(
        plan_metric(&window_metrics, "narthex_prepare_first_chunk_ns") > 0,
        "a streamed scan cancelled after one chunk must report a positive first chunk time"
    );
    let cancelled_max_series = plan_metric(&window_metrics, "narthex_prepare_window_max_series");
    assert!(
        (1..=4096).contains(&cancelled_max_series),
        "streamed window series gauge {cancelled_max_series} must be positive and within one window"
    );
    tokio::time::timeout(Duration::from_secs(10), async {
        while pool.current.load(Ordering::Relaxed) != 0 {
            pool.released.notified().await;
        }
    })
    .await
    .expect("candidate reservations must be released after dropping the scan");

    // Candidate slots are gone, but the held chunk still owns its label batch.
    let held_candidates = pool.current.load(Ordering::Relaxed);
    let held_label_bytes = pool.label_bytes.load(Ordering::Relaxed);
    assert_eq!(0, held_candidates);
    assert!(
        held_label_bytes > 0,
        "the held first chunk must retain ColumnarSeriesLabelBatch bytes, got {held_label_bytes} after cancellation"
    );
    assert_eq!(
        expected[0].metric.as_ref().unwrap().tags(),
        first.metric.as_ref().unwrap().tags()
    );
    drop(first);
    tokio::time::timeout(Duration::from_secs(10), async {
        while pool.label_bytes.load(Ordering::Relaxed) != 0 {
            pool.labels_released.notified().await;
        }
    })
    .await
    .expect("label batch reservations must be released after dropping the held chunk");

    let scan = engine
        .handle_query(
            region.region_id,
            ScanRequest {
                distribution: Some(TimeSeriesDistribution::PerSeries),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let actual_binding = labels(scan.metadata());
    let actual_metrics = ExecutionPlanMetricsSet::new();
    let actual_started = std::time::Instant::now();
    let actual_stream = scan
        .scan_series_partition(
            &QueryScanContext {
                explain_verbose: true,
                ..Default::default()
            },
            &actual_metrics,
            0,
            &actual_binding,
        )
        .unwrap()
        .unwrap();
    let mut actual_stream = Box::pin(actual_stream);
    let actual_first = actual_stream
        .try_next()
        .await
        .unwrap()
        .expect("windowed full-scan first chunk");
    let actual_first_result = actual_started.elapsed();
    let mut actual = vec![actual_first];
    actual.extend(actual_stream.try_collect::<Vec<_>>().await.unwrap());
    let actual_eof = actual_started.elapsed();
    // The plan metrics set itself, not rendered text, must report the streamed windows.
    let actual_early_windows = plan_metric(&actual_metrics, "narthex_prepare_early_windows");
    assert!(
        actual_early_windows >= 1,
        "a streamed 20k-series scan must report early windows, got {actual_early_windows}"
    );
    let actual_first_chunk_ns = plan_metric(&actual_metrics, "narthex_prepare_first_chunk_ns");
    assert!(
        actual_first_chunk_ns > 0,
        "the streamed scan must report a positive first chunk time"
    );
    let actual_max_series = plan_metric(&actual_metrics, "narthex_prepare_window_max_series");
    assert!(
        (1..=4096).contains(&actual_max_series),
        "streamed window series gauge {actual_max_series} must be positive and within one window"
    );
    let actual_reported = verbose_metrics(scan.as_ref());
    assert_eq!(1, scan.properties().num_partitions());
    assert_eq!(expected_rows, rows(&actual));
    assert_eq!(expected.len(), actual.len());
    for (expected, actual) in expected.iter().zip(&actual) {
        assert_eq!(expected.identity, actual.identity);
        assert_eq!(
            expected.metric.as_ref().unwrap().tags(),
            actual.metric.as_ref().unwrap().tags()
        );
        assert_eq!(expected.is_last, actual.is_last);
    }
    assert!(expected.iter().all(|chunk| chunk.is_last));
    assert_eq!(1, reference_reported.len());
    assert!(reference_reported[0]["metrics"]["narthex_metrics"].is_object());
    assert_eq!(1, actual_reported.len());
    assert!(actual_reported[0]["metrics"]["narthex_metrics"].is_object());
    eprintln!(
        "narthex_window_scan_diagnostic={}",
        serde_json::json!({
            "reference": {
                "narthex_metrics": reference_reported[0]["metrics"]["narthex_metrics"],
                "chunks": expected.len(),
                "rows": expected.iter().map(|chunk| chunk.time.len()).sum::<usize>(),
                "first_result_ms": reference_first_result.as_secs_f64() * 1000.0,
                "eof_ms": reference_eof.as_secs_f64() * 1000.0,
            },
            "windowed_full": {
                "narthex_metrics": actual_reported[0]["metrics"]["narthex_metrics"],
                "chunks": actual.len(),
                "rows": actual.iter().map(|chunk| chunk.time.len()).sum::<usize>(),
                "first_result_ms": actual_first_result.as_secs_f64() * 1000.0,
                "cancelled_first_chunk_ms": window_first_result.as_secs_f64() * 1000.0,
                "candidate_growth_at_cancelled_first": candidate_growth_at_first,
                "candidate_peak_at_cancelled_first": candidate_peak_at_first,
                "eof_ms": actual_eof.as_secs_f64() * 1000.0,
                "plan_early_windows": actual_early_windows,
                "plan_first_chunk_ns": actual_first_chunk_ns,
                "plan_window_max_series": actual_max_series,
            },
            "limitation": "sample counts describe selected sample payload operations; fetched bytes are cache-sensitive, not physical object-store bytes"
        })
    );
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn parquet_raw_scan_preserves_key_then_time_order() {
    let (_env, engine, region) = parquet_fixture().await;
    for round in 0..3 {
        for tsid in 0..4 {
            for offset in 0..3 {
                write(
                    &engine,
                    &region,
                    tsid,
                    round * 10_000 + offset * 1_000,
                    Some((tsid + 1) as f64),
                )
                .await;
            }
        }
        flush_region(&engine, region.region_id, None).await;
    }
    // The residual field predicate must buffer past its 4096-row batch boundary while
    // retaining a single series' ordered stream.
    for offset in 0..4_100 {
        write(&engine, &region, 0, 50_000 + offset, Some(1.0)).await;
    }
    flush_region(&engine, region.region_id, None).await;

    let mut scanner = SeriesScan::new(scan_input(
        &region,
        (0..region.version().metadata.column_metadatas.len()).collect(),
    ));
    assert_eq!("legacy", scanner.mode.as_str());
    let binding = labels(scanner.metadata());
    assert_eq!(
        SeriesOrdering::KeyThenTime,
        scanner.raw_series_ordering().unwrap()
    );
    let ctx = QueryScanContext::default();
    let metrics = ExecutionPlanMetricsSet::new();
    assert!(
        scanner
            .prepare_series(&ctx, &metrics, &binding)
            .await
            .unwrap()
            .is_none()
    );
    let ranges = scanner
        .properties()
        .partitions
        .iter()
        .flatten()
        .copied()
        .collect::<Vec<_>>();
    assert!(
        ranges.len() >= 2,
        "fixture must produce multiple candidate assignment ranges"
    );
    scanner
        .prepare(PrepareRequest::default().with_ranges(vec![
            ranges.iter().step_by(2).copied().collect(),
            ranges.iter().skip(1).step_by(2).copied().collect(),
        ]))
        .unwrap();
    assert_eq!(2, scanner.properties().num_partitions());

    let mut owners = std::collections::HashMap::new();
    for partition in 0..2 {
        let stream = scanner
            .scan_series_partition(&ctx, &metrics, partition, &binding)
            .unwrap()
            .unwrap();
        assert_eq!(SeriesOrdering::KeyThenTime, stream.ordering());
        let mut previous_key: Option<Vec<u8>> = None;
        let mut previous_time = None;
        for chunk in stream.try_collect::<Vec<_>>().await.unwrap() {
            let key = id_bytes(&chunk);
            if previous_key.as_ref().is_some_and(|prev| prev != &key) {
                assert!(previous_key.as_ref().unwrap() < &key);
                previous_time = None;
            }
            if let Some(time) = previous_time {
                assert!(chunk.time.timestamp(0).unwrap() > time);
            }
            for i in 0..chunk.time.len() {
                let time = chunk.time.timestamp(i).unwrap();
                if i > 0 {
                    assert!(time > chunk.time.timestamp(i - 1).unwrap());
                }
                previous_time = Some(time);
            }
            assert!(
                owners
                    .insert(key.clone(), partition)
                    .is_none_or(|owner| owner == partition)
            );
            previous_key = Some(key);
        }
    }
    assert_eq!(4, owners.len());
    engine.stop().await.unwrap();
}

struct SamplesReadRecorder {
    inner: Arc<dyn SamplesFormatReader>,
    requests: Arc<Mutex<Vec<SamplesReadRequest>>>,
}

impl SamplesFormatReader for SamplesReadRecorder {
    fn schema(&self) -> datatypes::arrow::datatypes::SchemaRef {
        self.inner.schema()
    }

    fn read(
        &self,
        request: SamplesReadRequest,
    ) -> Result<
        futures::stream::BoxStream<'static, Result<crate::series_index::format::SamplesBatch>>,
    > {
        self.requests.lock().unwrap().push(request.clone());
        self.inner.read(request)
    }
}

fn partition_zero_convert_cost(metrics: &ExecutionPlanMetricsSet) -> usize {
    // DataFusion's Time aggregation adds at least 1 ns even for a zero timer.
    let recorded = metrics.clone_inner();
    let mut costs = recorded
        .iter()
        .filter(|metric| metric.partition() == Some(0) && metric.value().name() == "convert_cost");
    let cost = costs.next().expect("missing partition 0 convert_cost");
    assert!(costs.next().is_none());
    cost.value().as_usize()
}

#[tokio::test]
async fn ordinal_range_batches_sample_requests_and_pushes_time_bounds() {
    use common_time::{Timestamp, range::TimestampRange};

    let (_env, engine, region) = fixture().await;
    write(&engine, &region, 1, 1500, Some(2.0)).await;
    write(&engine, &region, 2, 1600, Some(3.0)).await;
    write(&engine, &region, 0, 1000, Some(4.0)).await;
    write(&engine, &region, 0, 2000, None).await;
    flush_region(&engine, region.region_id, None).await;
    build(&engine, &region).await;
    let make_scan = || {
        let mut input = scan_input(
            &region,
            (0..region.version().metadata.column_metadatas.len()).collect(),
        );
        // Bounds in a finer unit must round up for both inclusive start and exclusive end.
        input.time_range = TimestampRange::new(
            Timestamp::new_microsecond(1_000_001),
            Timestamp::new_microsecond(1_600_001),
        );
        SeriesScan::new(input)
    };
    let ctx = QueryScanContext::default();
    let metrics = ExecutionPlanMetricsSet::new();
    let scan = make_scan();
    scan.prepare_series(&ctx, &metrics, &labels(scan.metadata()))
        .await
        .unwrap()
        .unwrap();
    // Discovery belongs to the preparing partition even before any ordinal read.
    let recorded = metrics.clone_inner();
    let discovery = recorded.sum_by_name("build_parts_cost").unwrap().as_usize();
    assert!(discovery > 0);
    assert_eq!(
        discovery,
        recorded.sum_by_name("scan_cost").unwrap().as_usize()
    );
    assert_eq!(Some(discovery), recorded.elapsed_compute());
    let source = scan.prepared.source.get().unwrap().as_ref().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let data = PreparedData {
        samples: Arc::new(
            source
                .samples
                .iter()
                .map(|source| PreparedSamplesSource {
                    reader: Arc::new(SamplesReadRecorder {
                        inner: source.reader.clone(),
                        requests: requests.clone(),
                    }),
                    file_id: source.file_id,
                    time_range: source.time_range,
                })
                .collect(),
        ),
        ..source.as_ref().clone()
    };
    assert!(!data.direct_raw_output());
    let metrics = ExecutionPlanMetricsSet::new();
    let source = ColumnarPreparedSource {
        data: Arc::new(data),
        metrics: crate::read::series_scan::new_partition_metrics(
            &scan.stream_ctx,
            ctx.explain_verbose,
            &metrics,
            0,
            &scan.metrics_list,
        ),
    };
    let stream = source.read_series(0..source.num_series()).unwrap();
    assert!(requests.lock().unwrap().is_empty());
    let result = stream.try_collect::<Vec<_>>().await.unwrap();
    let recorded = metrics.clone_inner();
    let nanos = |name| recorded.sum_by_name(name).unwrap().as_usize();
    assert!(partition_zero_convert_cost(&metrics) > 0);
    assert_eq!(
        recorded.elapsed_compute().unwrap(),
        nanos("scan_cost") + nanos("yield_cost")
    );
    let id = |tsid: u64| {
        [
            10u32.to_be_bytes().as_slice(),
            tsid.to_be_bytes().as_slice(),
        ]
        .concat()
    };
    let expected = vec![(id(1), 1500, 2.0), (id(2), 1600, 3.0)];
    assert_eq!(expected, rows(&result));
    assert_eq!(
        vec![1500, 1600],
        rows(&result).iter().map(|(_, t, _)| *t).collect::<Vec<_>>()
    );
    {
        let requests = requests.lock().unwrap();
        assert_eq!(source.data.samples.len(), requests.len());
        // All sample readers share the same sorted, distinct IDs.
        let keys = source
            .data
            .candidates
            .iter()
            .map(|c| c.key)
            .collect::<BTreeSet<_>>();
        for request in requests.iter() {
            let requested = request.selection.ids().unwrap();
            assert_eq!(keys, requested.iter().copied().collect());
            assert!(std::ptr::eq(
                requested,
                requests[0].selection.ids().unwrap()
            ));
            assert_eq!(Some(1001), request.start);
            assert_eq!(Some(1601), request.end);
        }
    }
    requests.lock().unwrap().clear();
    assert!(
        source
            .read_series(1..1)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .is_empty()
    );
    assert!(requests.lock().unwrap().is_empty());
    assert!(source.read_series(0..source.num_series() + 1).is_err());
    let snapshot = || verbose_metrics(&scan)[0]["metrics"].clone();
    let empty = snapshot();
    assert_eq!(empty["stream_eof"], true);
    let stream = source.read_series(1..3).unwrap();
    assert_eq!(snapshot()["stream_eof"], false);
    let chunks = stream.try_collect::<Vec<_>>().await.unwrap();
    let drained = snapshot();
    assert_eq!(drained["stream_eof"], true);
    assert_ne!(empty["total_cost"], drained["total_cost"]);
    assert_eq!(rows(&result), rows(&chunks));

    let mut first = source.read_series(1..3).unwrap();
    let second = source.read_series(1..3).unwrap();
    assert!(first.try_next().await.unwrap().is_some());
    second.try_collect::<Vec<_>>().await.unwrap();
    assert_eq!(snapshot()["stream_eof"], false);
    first.try_collect::<Vec<_>>().await.unwrap();
    assert_eq!(snapshot()["stream_eof"], true);
    assert!(
        requests
            .lock()
            .unwrap()
            .iter()
            .all(|r| r.selection.ids().unwrap().len() == 2)
    );
    engine.stop().await.unwrap();
}

/// Scans the region through the columnar prepared batch path with
/// `ts >= 1500 AND ts <= 3500` over `range`, and returns the `(time, field_0)` rows
/// together with the number of time-only filters the sample blocks replay.
async fn scan_time_predicate_rows(
    region: &MitoRegionRef,
    range: Option<common_time::range::TimestampRange>,
) -> (Vec<(i64, f64)>, usize) {
    use datafusion_common::ScalarValue;

    let time_lit = |value: i64| lit(ScalarValue::TimestampMillisecond(Some(value), None));
    let version = region.version();
    let mapper = FlatProjectionMapper::new(
        &version.metadata,
        0..version.metadata.column_metadatas.len(),
    )
    .unwrap();
    let input = ScanInput::builder(region.access_layer.clone(), mapper)
        .with_files(
            version
                .ssts
                .levels()
                .iter()
                .flat_map(|level| level.files())
                .cloned()
                .collect(),
        )
        .with_merge_mode(version.options.merge_mode())
        .with_narthex_format(true)
        .with_narthex_series_indexes(version.ssts.series_indexes().values().cloned().collect())
        .with_predicate(
            PredicateGroup::new(
                &version.metadata,
                &[
                    col("ts").gt_eq(time_lit(1500)),
                    col("ts").lt_eq(time_lit(3500)),
                ],
            )
            .unwrap(),
        )
        .with_time_range(range)
        .build();
    let scan = SeriesScan::new(input);
    let stream = scan
        .scan_partition(
            &QueryScanContext::default(),
            &ExecutionPlanMetricsSet::new(),
            0,
        )
        .unwrap();
    let batches = common_recordbatch::RecordBatches::try_collect(stream)
        .await
        .unwrap();
    let mut rows = batches
        .iter()
        .flat_map(|batch| {
            let time = batch
                .column_by_name("ts")
                .unwrap()
                .as_any()
                .downcast_ref::<datatypes::arrow::array::TimestampMillisecondArray>()
                .unwrap();
            let field = batch
                .column_by_name("field_0")
                .unwrap()
                .as_any()
                .downcast_ref::<datatypes::arrow::array::Float64Array>()
                .unwrap();
            (0..batch.num_rows())
                .map(|row| (time.value(row), field.value(row)))
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    rows.sort_unstable_by_key(|(time, _)| *time);
    let (time_filters, residuals) = scan
        .prepared
        .source
        .get()
        .expect("the scan prepares its sample sources")
        .as_ref()
        .unwrap()
        .compile_predicates()
        .unwrap();
    assert_eq!(0, residuals.len(), "both conjuncts are time-only");
    (rows, time_filters.len())
}

/// A scan range that already implies the time conjuncts makes their per-block replay
/// redundant; a wider (or absent) range keeps it, and both shapes return the same rows.
#[tokio::test]
async fn time_conjuncts_replay_only_when_the_scan_range_is_wider() {
    use common_time::Timestamp;
    use common_time::range::TimestampRange;

    let (_env, engine, region) = authoritative_fixture("last_row").await;
    for (tsid, timestamp, value) in [
        (0, 1000, 1.0),
        (0, 2000, 2.0),
        (0, 3000, 3.0),
        (0, 4000, 4.0),
        (1, 2500, 25.0),
    ] {
        write(&engine, &region, tsid, timestamp, Some(value)).await;
    }
    flush_region(&engine, region.region_id, None).await;
    build(&engine, &region).await;

    // Exactly what `ts >= 1500 AND ts <= 3500` implies, so the range enforces both bounds.
    let (rows, time_filters) = scan_time_predicate_rows(
        &region,
        TimestampRange::new(
            Timestamp::new_millisecond(1500),
            Timestamp::new_millisecond(3501),
        ),
    )
    .await;
    assert_eq!(0, time_filters, "a covering range leaves nothing to replay");
    let expected = vec![(2000, 2.0), (2500, 25.0), (3000, 3.0)];
    assert_eq!(expected, rows);

    // A wider range, and no range at all, leave both bounds to the replay: it must run and
    // drop the rows outside them.
    for range in [
        TimestampRange::new(
            Timestamp::new_millisecond(0),
            Timestamp::new_millisecond(10_000),
        ),
        None,
    ] {
        let (rows, time_filters) = scan_time_predicate_rows(&region, range).await;
        assert_eq!(2, time_filters, "range {range:?} must keep the replay");
        assert_eq!(expected, rows, "range {range:?}");
    }
    engine.stop().await.unwrap();
}

#[rstest::rstest]
#[case(common_time::timestamp::TimeUnit::Second)]
#[case(common_time::timestamp::TimeUnit::Millisecond)]
#[case(common_time::timestamp::TimeUnit::Microsecond)]
#[case(common_time::timestamp::TimeUnit::Nanosecond)]
#[tokio::test]
async fn visibility_uses_named_columns_and_region_time_unit(
    #[case] unit: common_time::timestamp::TimeUnit,
) {
    use common_time::{Timestamp, range::TimestampRange};
    use datatypes::arrow::array::Int64Array;
    use datatypes::arrow::datatypes::{DataType, Field, Schema};
    use store_api::storage::SequenceRange;

    let (_env, engine, region) = fixture().await;
    let mut metadata = (*region.version().metadata).clone();
    let time_name = metadata.time_index_column().column_schema.name.clone();
    metadata
        .column_metadatas
        .iter_mut()
        .find(|c| c.column_schema.name == time_name)
        .unwrap()
        .column_schema
        .data_type = ConcreteDataType::timestamp_datatype(unit);
    let mapper = FlatProjectionMapper::new(&Arc::new(metadata), vec![]).unwrap();
    let input = ScanInput::builder(region.access_layer.clone(), mapper)
        .with_snapshot_sequence(Some(4))
        .with_sequence_range(SequenceRange::new(Some(1), Some(5)))
        .with_time_range(TimestampRange::new(
            Timestamp::new(-1, unit),
            Timestamp::new(2, unit),
        ))
        .build();
    let context = StreamContext::seq_scan_ctx(input);
    let time_type = DataType::Timestamp(unit.into(), None);
    let values: ArrayRef = Arc::new(Int64Array::from(vec![-2, -1, 0, 1, 2]));
    let time = cast(&values, &time_type).unwrap();
    // Neither internal column is at its normal flat-format offset.
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new(&time_name, time_type, false),
            Field::new("other", DataType::Int64, false),
            Field::new(SEQUENCE_COLUMN_NAME, DataType::UInt64, false),
        ])),
        vec![
            time,
            values,
            Arc::new(UInt64Array::from(vec![1, 2, 3, 4, 5])),
        ],
    )
    .unwrap();
    let filtered = filter_visibility(batch.clone(), &context, false).unwrap();
    assert_eq!(3, filtered.num_rows());
    assert_eq!(
        &[2, 3, 4],
        filtered
            .column_by_name(SEQUENCE_COLUMN_NAME)
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .values()
            .as_ref()
    );
    assert!(
        filter_visibility(batch.project(&[0, 1]).unwrap(), &context, false)
            .unwrap_err()
            .to_string()
            .contains("missing sequence")
    );
    assert!(
        filter_visibility(batch.project(&[1, 2]).unwrap(), &context, false)
            .unwrap_err()
            .to_string()
            .contains("missing time index")
    );
    let wrong_time = RecordBatch::try_from_iter(vec![
        (time_name.as_str(), batch.column(1).clone()),
        (SEQUENCE_COLUMN_NAME, batch.column(2).clone()),
    ])
    .unwrap();
    assert!(
        filter_visibility(wrong_time, &context, false)
            .unwrap_err()
            .to_string()
            .contains("must be a timestamp")
    );
    let wrong_unit = if unit == common_time::timestamp::TimeUnit::Second {
        common_time::timestamp::TimeUnit::Millisecond
    } else {
        common_time::timestamp::TimeUnit::Second
    };
    let wrong_time = RecordBatch::try_from_iter(vec![
        (
            time_name.as_str(),
            cast(
                batch.column(1),
                &DataType::Timestamp(wrong_unit.into(), None),
            )
            .unwrap(),
        ),
        (SEQUENCE_COLUMN_NAME, batch.column(2).clone()),
    ])
    .unwrap();
    assert!(
        filter_visibility(wrong_time, &context, false)
            .unwrap_err()
            .to_string()
            .contains("expected")
    );
    engine.stop().await.unwrap();
}

#[test]
fn prefilter_distinguishes_colliding_debug_strings() {
    use datatypes::arrow::datatypes::{DataType, Field};
    let schema = Schema::new(vec![Field::new("x", DataType::Utf8, true)]);
    let predicate = |a: &str, b: &str| col("x").eq(lit(a)).or(col("x").eq(lit(b)));
    // UTF-8 literals can contain the punctuation separating two Debug operands.
    let template = format!("{:?}", predicate("FIRST", "LAST"));
    let (_, suffix) = template.split_once("FIRST").unwrap();
    let (separator, _) = suffix.split_once("LAST").unwrap();
    let left = predicate(&format!("a{separator}b"), "c");
    let right = predicate("a", &format!("b{separator}c"));
    assert_eq!(format!("{left:?}"), format!("{right:?}"));
    let (left, accepted_left) = series_read_request(&schema, &[&left]);
    let (right, accepted_right) = series_read_request(&schema, &[&right]);
    assert_eq!((accepted_left, accepted_right), (vec![true], vec![true]));
    assert_ne!(left.filter_exprs, right.filter_exprs);
}

fn series_schema() -> Arc<Schema> {
    use datatypes::arrow::datatypes::{DataType, Field};
    Arc::new(Schema::new(vec![
        Field::new(DATA_SCHEMA_TABLE_ID_COLUMN_NAME, DataType::UInt32, false),
        Field::new(DATA_SCHEMA_TSID_COLUMN_NAME, DataType::UInt64, false),
        Field::new(ROW_COUNT_COLUMN, DataType::UInt64, false),
        Field::new("tag", DataType::Utf8, true),
    ]))
}

#[test]
fn series_pushdown_preserves_predicate_semantics() {
    use datafusion_expr::{Expr, Operator};
    use datatypes::arrow::datatypes::DataType;
    let schema = series_schema();
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(UInt32Array::from(vec![10, 10, 20, 20])),
            Arc::new(UInt64Array::from(vec![1, 2, 1, 2])),
            Arc::new(UInt64Array::from(vec![1, 1, 1, 1])),
            Arc::new(StringArray::from(vec![
                None,
                Some(""),
                Some("alpha"),
                Some("beta"),
            ])),
        ],
    )
    .unwrap();
    let table = col(DATA_SCHEMA_TABLE_ID_COLUMN_NAME);
    let cases = vec![
        table.clone().eq(lit(10u32)).and(col("tag").is_null()),
        lit(20u32).eq(table.clone()).and(col("tag").not_eq(lit(""))),
        col("tag").is_null().or(col("tag").eq(lit(""))),
        datafusion_expr::binary_expr(col("tag"), Operator::RegexMatch, lit("^a.*")),
        datafusion_expr::cast(col("tag"), DataType::Utf8).eq(lit("alpha")),
        table
            .clone()
            .eq(lit(10u32))
            .and(table.clone().eq(lit(20u32))),
    ];
    for expr in cases {
        let expected = common_recordbatch::filter::batch_filter(
            &batch,
            &Predicate::to_physical_expr(&expr, &schema).unwrap(),
        )
        .unwrap();
        let predicate = Predicate::new(vec![expr]);
        let conjuncts = predicate_conjuncts(Some(&predicate));
        let (request, accepted) = series_read_request(&schema, &conjuncts);
        // Accepted flags stay aligned with the conjuncts and describe `request.filters`.
        assert_eq!(conjuncts.len(), accepted.len());
        let pushed: Vec<_> = accepted
            .iter()
            .zip(&conjuncts)
            .filter(|(accepted, _)| **accepted)
            .map(|(_, expr)| {
                let columns = expr.column_refs();
                assert_eq!(1, columns.len());
                columns.into_iter().next().unwrap().name.clone()
            })
            .collect();
        assert_eq!(
            pushed,
            request
                .filters
                .iter()
                .map(|filter| filter.column_name().to_owned())
                .collect::<Vec<_>>()
        );
        assert!(
            !request
                .projection
                .iter()
                .any(|name| name == ROW_COUNT_COLUMN)
        );
        let mut actual = batch.clone();
        for filter in request.filters {
            let mask = filter
                .evaluate_array(actual.column_by_name(filter.column_name()).unwrap())
                .unwrap();
            actual = filter_record_batch(&actual, &BooleanArray::new(mask, None)).unwrap();
        }
        assert_eq!(expected, actual);
    }
    // A field-dependent OR cannot contribute either branch as an index restriction.
    let mixed = table.clone().eq(lit(10u32)).or(col("field_0").gt(lit(0.0)));
    let predicate = Predicate::new(vec![mixed]);
    let conjuncts = predicate_conjuncts(Some(&predicate));
    let (request, accepted) = series_read_request(&schema, &conjuncts);
    assert_eq!(vec![false], accepted);
    assert!(request.filters.is_empty());
    assert!(request.table_ids.is_unrestricted());
    // A conjunct the reader cannot apply exactly is kept for the residual filters.
    let unsupported = Expr::Not(Box::new(col("tag").eq(lit("alpha"))));
    let predicate = Predicate::new(vec![unsupported]);
    let conjuncts = predicate_conjuncts(Some(&predicate));
    let (request, accepted) = series_read_request(&schema, &conjuncts);
    assert_eq!(vec![false], accepted);
    assert!(request.filters.is_empty());
    // A pushed conjunct and a visible rejected conjunct: only the latter needs the residual.
    let visible_mixed = table
        .clone()
        .eq(lit(10u32))
        .and(Expr::Not(Box::new(col("tag").eq(lit("alpha")))));
    let predicate = Predicate::new(vec![visible_mixed]);
    let conjuncts = predicate_conjuncts(Some(&predicate));
    assert_eq!(2, conjuncts.len());
    let (request, accepted) = series_read_request(&schema, &conjuncts);
    assert_eq!(vec![true, false], accepted);
    assert_eq!(
        vec![DATA_SCHEMA_TABLE_ID_COLUMN_NAME.to_owned()],
        request
            .filters
            .iter()
            .map(|filter| filter.column_name().to_owned())
            .collect::<Vec<_>>()
    );
    assert!(matches!(conjuncts[1], Expr::Not(_)));
    let projection: Vec<_> = request
        .projection
        .iter()
        .map(|name| schema.index_of(name).unwrap())
        .collect();
    let projected = Arc::new(schema.project(&projection).unwrap());
    assert!(Predicate::to_physical_expr(conjuncts[1], &projected).is_ok());
    let predicate = Predicate::new(vec![lit(20u32).eq(table)]);
    let conjuncts = predicate_conjuncts(Some(&predicate));
    let request = series_read_request(&schema, &conjuncts).0;
    assert!(!request.table_ids.contains(10));
    assert!(request.table_ids.contains(20));
}

#[test]
fn table_id_in_list_extracts_exact_table_restriction_for_both_expression_forms() {
    use datafusion_common::ScalarValue;

    let schema = series_schema();
    let table_id = col(DATA_SCHEMA_TABLE_ID_COLUMN_NAME);
    let raw_in = table_id
        .clone()
        .in_list(vec![lit(11u32), lit(7u32), lit(11u32)], false);
    let rewritten = table_id
        .clone()
        .eq(lit(7u32))
        .or(table_id.clone().eq(lit(11u32)));
    let admitted = |request: &SeriesReadRequest| {
        [3u32, 7, 9, 11]
            .into_iter()
            .filter(|&table_id| request.table_ids.contains(table_id))
            .collect::<Vec<_>>()
    };

    for expr in [&raw_in, &rewritten] {
        let (request, _) = series_read_request(&schema, &[expr]);
        assert_eq!(vec![7, 11], admitted(&request));
    }

    for single in [
        table_id.clone().in_list(vec![lit(7u32)], false),
        table_id.clone().eq(lit(7u32)),
    ] {
        let (request, _) = series_read_request(&schema, &[&single]);
        assert_eq!(vec![7], admitted(&request));
    }

    for residual in [
        table_id.clone().in_list(Vec::new(), false),
        table_id
            .clone()
            .in_list(vec![lit(7u32), lit(ScalarValue::UInt32(None))], false),
    ] {
        let (request, accepted) = series_read_request(&schema, &[&residual]);
        assert_eq!(vec![3, 7, 9, 11], admitted(&request));
        assert_eq!(vec![false], accepted);
        assert!(request.filters.is_empty());
    }

    let nullable_or = table_id
        .clone()
        .eq(lit(7u32))
        .or(table_id.clone().eq(lit(ScalarValue::UInt32(None))));
    let (request, accepted) = series_read_request(&schema, &[&nullable_or]);
    assert!(request.table_ids.is_unrestricted());
    assert_eq!(vec![true], accepted);
    assert!(request.filter_exprs.contains(&nullable_or));

    for unrestricted in [
        table_id.clone().in_list(vec![lit(7u32), lit(11u32)], true),
        table_id.clone().in_list(vec![col("tag")], false),
        col("tag").in_list(vec![lit("a")], false),
    ] {
        let (request, _) = series_read_request(&schema, &[&unrestricted]);
        assert_eq!(vec![3, 7, 9, 11], admitted(&request));
    }
}

#[test]
fn table_id_in_list_does_not_widen_equality_in_either_order() {
    let schema = series_schema();
    let table_id = col(DATA_SCHEMA_TABLE_ID_COLUMN_NAME);
    let equality = table_id.clone().eq(lit(7u32));
    let in_list = table_id
        .clone()
        .in_list(vec![lit(7u32), lit(9u32), lit(11u32)], false);
    for conjuncts in [[&equality, &in_list], [&in_list, &equality]] {
        let (request, accepted) = series_read_request(&schema, &conjuncts);
        assert_eq!(TableIdSelection::Singleton(7), request.table_ids);
        assert_eq!(vec![true, true], accepted);
        assert_eq!(2, request.filters.len());
        assert_eq!(2, request.filter_exprs.len());
        assert!(request.filter_exprs.contains(&equality));
        assert!(request.filter_exprs.contains(&in_list));
    }
}

#[tokio::test]
async fn raw_merge_requires_scan_range_to_satisfy_residuals() {
    use common_time::{Timestamp, range::TimestampRange};
    use datafusion_common::ScalarValue;

    let (_env, engine, region) = fixture().await;
    build(&engine, &region).await;
    let metadata = region.version().metadata.clone();
    let time = ident(&metadata.time_index_column().column_schema.name);
    let range_start = Timestamp::new_millisecond(1000);
    let range_end = Timestamp::new_millisecond(3000);
    let timestamp = |value| lit(ScalarValue::TimestampMillisecond(Some(value), None));
    let lower_bound = time.clone().gt_eq(timestamp(1000));
    let upper_bound = time.lt(timestamp(3000));
    let field = metadata
        .column_metadatas
        .iter()
        .find(|column| column.semantic_type == api::v1::SemanticType::Field)
        .unwrap();
    let field_filter = ident(&field.column_schema.name).gt(lit(0.0f64));
    for (scan_start, residuals, covered) in [
        (
            range_start,
            vec![lower_bound.clone(), upper_bound.clone()],
            true,
        ),
        (
            Timestamp::new_millisecond(999),
            vec![lower_bound.clone(), upper_bound],
            false,
        ),
        (range_start, vec![lower_bound, field_filter], false),
    ] {
        let mut input = scan_input(&region, (0..metadata.column_metadatas.len()).collect());
        input.predicate = PredicateGroup::new(&metadata, &residuals).unwrap();
        input.time_range = TimestampRange::new(scan_start, range_end);
        let scan = SeriesScan::new(input);
        scan.prepare_series(
            &QueryScanContext::default(),
            &ExecutionPlanMetricsSet::new(),
            &labels(scan.metadata()),
        )
        .await
        .unwrap()
        .unwrap();
        let source = scan.prepared.source.get().unwrap().as_ref().unwrap();
        assert!(!source.raw.predicates.is_empty());
        assert_eq!(source.scan_range_covers_residuals(false), covered);
    }
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn raw_series_scan_applies_safe_last_row_after_merge() {
    use datafusion_common::ScalarValue;
    use table::predicate::build_time_range_predicate;

    let (_env, engine, region) = fixture().await;
    write(&engine, &region, 0, 1500, Some(2.0)).await;
    write(&engine, &region, 0, 2500, Some(3.0)).await;
    flush_region(&engine, region.region_id, None).await;
    build(&engine, &region).await;

    let metadata = region.version().metadata.clone();
    let lower = col("ts").gt(lit(ScalarValue::TimestampMillisecond(Some(500), None)));
    let upper = col("ts").lt_eq(lit(ScalarValue::TimestampMillisecond(Some(1500), None)));
    let unit = metadata.time_index_type().unit();
    let time_name = &metadata.time_index_column().column_schema.name;
    let bounds = [lower.clone(), upper.clone()];
    let time_range = build_time_range_predicate(time_name, unit, &bounds);
    let make_scan = || {
        let mut input = scan_input(&region, (0..metadata.column_metadatas.len()).collect());
        input.predicate = PredicateGroup::new(
            &metadata,
            &[col("tag_0").eq(lit("a")), lower.clone(), upper.clone()],
        )
        .unwrap();
        input.time_range = Some(time_range);
        input.series_row_selector = Some(TimeSeriesRowSelector::LastRow { after_merge: true });
        SeriesScan::new(input)
    };

    let scan = make_scan();
    let binding = labels(scan.metadata());
    assert!(scan.raw_series_schema(&binding).unwrap().is_some());
    let stream = scan
        .scan_series_partition(
            &QueryScanContext::default(),
            &ExecutionPlanMetricsSet::new(),
            0,
            &binding,
        )
        .unwrap()
        .unwrap();
    let chunks = stream.try_collect::<Vec<_>>().await.unwrap();
    assert_eq!(samples(&chunks), vec![(1500, 2.0)]);
    engine.stop().await.unwrap();
}

#[rstest::rstest]
#[case::direct(false)]
#[case::flat(true)]
#[tokio::test]
async fn append_last_row_skips_historical_delete(#[case] force_flat: bool) {
    let (_env, engine, region) = authoritative_fixture("last_row").await;
    write(&engine, &region, 0, 1000, Some(7.0)).await;
    write(&engine, &region, 0, 2000, Some(9.0)).await;
    flush_region(&engine, region.region_id, None).await;
    write(&engine, &region, 0, 2000, None).await;
    flush_region(&engine, region.region_id, None).await;
    build(&engine, &region).await;

    if force_flat {
        // A sample partition disables direct output but admits both timestamps.
        let mut metadata = region.metadata().as_ref().clone();
        metadata.partition_expr = Some(before_first_minute().as_json_str().unwrap());
        region.version_control.alter_metadata(Arc::new(metadata));
    }
    let metadata = region.version().metadata.clone();
    let mut input = scan_input(&region, (0..metadata.column_metadatas.len()).collect());
    // Enabling append mode does not remove deletes from existing files.
    input.append_mode = true;
    input.predicate = PredicateGroup::new(&metadata, &[col("tag_0").eq(lit("a"))]).unwrap();
    input.series_row_selector = Some(TimeSeriesRowSelector::LastRow { after_merge: true });
    let scan = SeriesScan::new(input);
    let rows = all_raw_samples(
        &scan,
        &QueryScanContext::default(),
        &ExecutionPlanMetricsSet::new(),
        &labels(scan.metadata()),
        SeriesOrdering::KeyThenTime,
    )
    .await;
    assert_eq!(rows, vec![(1000, 7.0)]);
    let data = scan.prepared.source.get().unwrap().as_ref().unwrap();
    assert_eq!(data.direct_raw_output(), !force_flat);
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn raw_series_scan_uses_direct_path_for_safe_last_row_after_merge() {
    let (_env, engine, region) = authoritative_fixture("last_row").await;
    for timestamp in (1000..=8000).step_by(1000) {
        for tsid in [0, 1] {
            write(&engine, &region, tsid, timestamp, Some(1.0)).await;
        }
    }
    write(&engine, &region, 0, 9000, Some(2.0)).await;
    write(&engine, &region, 1, 8500, Some(3.0)).await;
    flush_region(&engine, region.region_id, None).await;
    build(&engine, &region).await;

    let metadata = region.version().metadata.clone();
    let mut input = scan_input(&region, (0..metadata.column_metadatas.len()).collect());
    input.predicate = PredicateGroup::new(&metadata, &[col("tag_0").eq(lit("a"))]).unwrap();
    input.series_row_selector = Some(TimeSeriesRowSelector::LastRow { after_merge: true });
    let scan = SeriesScan::new(input);
    let binding = labels(scan.metadata());
    let ctx = QueryScanContext {
        explain_verbose: true,
        ..Default::default()
    };
    let metrics = ExecutionPlanMetricsSet::new();
    assert!(scan.raw_series_schema(&binding).unwrap().is_some());
    let stream = scan
        .scan_series_partition(&ctx, &metrics, 0, &binding)
        .unwrap()
        .unwrap();
    let chunks = stream.try_collect::<Vec<_>>().await.unwrap();
    assert_eq!(samples(&chunks), vec![(9000, 2.0), (8500, 3.0)]);
    assert_eq!(2, chunks.len());
    assert!(chunks.iter().all(|chunk| chunk.is_last));

    let reported = verbose_metrics(&scan);
    let metrics = &reported[0]["metrics"];
    let counts = &metrics["narthex_metrics"]["counts"];
    assert!(counts["float_put_blocks"].as_u64().unwrap() > 0);
    assert!(metrics["num_sst_batches"].as_u64().unwrap() > 0);
    assert_eq!(0, metrics["num_sst_record_batches"].as_u64().unwrap());
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn direct_last_row_raw_output_matches_ordinary_scan_with_skipped_inputs() {
    let (_env, engine, region) = authoritative_fixture("last_row").await;
    for offset in 0..32 {
        write_with_tags(
            &engine,
            &region,
            1,
            1000 + offset,
            Some(10_000.0 + offset as f64),
            &["a", "x"],
        )
        .await;
        write_with_tags(
            &engine,
            &region,
            2,
            1000 + offset,
            Some(20_000.0 + offset as f64),
            &["b", "y"],
        )
        .await;
    }
    flush_region(&engine, region.region_id, None).await;
    for offset in 0..32 {
        write_with_tags(
            &engine,
            &region,
            1,
            2000 + offset,
            Some(30_000.0 + offset as f64),
            &["a", "x"],
        )
        .await;
    }
    flush_region(&engine, region.region_id, None).await;
    build(&engine, &region).await;

    let (full_rows, full_reported) =
        scan_rows(&engine, region.region_id, ScanRequest::default()).await;
    assert_eq!(96, full_rows.len());
    let full_requested = narthex_bytes(&full_reported, "requested");
    let full_blocks = narthex_count(&full_reported, "blocks");
    assert!(full_requested > 0);
    assert!(full_blocks > 0);

    let metadata = region.version().metadata.clone();
    let mut input = scan_input(&region, (0..metadata.column_metadatas.len()).collect());
    input.predicate = PredicateGroup::new(&metadata, &[]).unwrap();
    input.series_row_selector = Some(TimeSeriesRowSelector::LastRow { after_merge: true });
    let scan = SeriesScan::new(input);
    let binding = labels(scan.metadata());
    let ctx = QueryScanContext {
        explain_verbose: true,
        ..Default::default()
    };
    let metrics = ExecutionPlanMetricsSet::new();
    assert!(scan.raw_series_schema(&binding).unwrap().is_some());
    let stream = scan
        .scan_series_partition(&ctx, &metrics, 0, &binding)
        .unwrap()
        .unwrap();
    let chunks = stream.try_collect::<Vec<_>>().await.unwrap();
    let data = scan.prepared.source.get().unwrap().as_ref().unwrap();
    assert!(data.direct_raw_output());

    let mut direct = Vec::new();
    for chunk in &chunks {
        let SeriesIdentity::Metric(id) = &chunk.identity else {
            panic!("expected metric identity");
        };
        for row in 0..chunk.time.len() {
            let SampleRef::Float(value) = chunk.fields.get(0).unwrap().sample(row) else {
                panic!("expected float field");
            };
            direct.push((
                id.table_id,
                id.tsid,
                chunk.time.timestamp(row).unwrap(),
                value,
            ));
        }
    }
    direct.sort_unstable_by_key(|(table_id, tsid, time, _)| (*table_id, *tsid, *time));
    let expected: Vec<(u32, u64, i64, f64)> =
        vec![(10, 1, 2031, 30_031.0), (10, 2, 1031, 20_031.0)];
    assert_eq!(expected, direct);

    let reported = verbose_metrics(&scan);
    let requested = narthex_bytes(&reported, "requested");
    let blocks = narthex_count(&reported, "blocks");
    assert!(requested > 0 && requested < full_requested);
    assert!(blocks > 0 && blocks < full_blocks);
    assert_eq!(0, partition_zero_convert_cost(&metrics));

    let (mut ordinary, _) = scan_rows(
        &engine,
        region.region_id,
        ScanRequest {
            series_row_selector: Some(TimeSeriesRowSelector::LastRow { after_merge: true }),
            ..Default::default()
        },
    )
    .await;
    ordinary.sort_unstable_by_key(|(table_id, tsid, time, _)| (*table_id, *tsid, *time));
    assert_eq!(expected, ordinary);

    let direct_metrics = ExecutionPlanMetricsSet::new();
    let partition_metrics = crate::read::series_scan::new_partition_metrics(
        &scan.stream_ctx,
        false,
        &direct_metrics,
        0,
        &scan.metrics_list,
    );
    let mut outputs = data
        .read_output(
            0..data.candidates.len(),
            data.direct_raw_output(),
            partition_metrics,
        )
        .unwrap();
    let mut raw_outputs = 0;
    while let Some(output) = outputs.try_next().await.unwrap() {
        assert!(matches!(output, PreparedOutput::Raw(_)));
        raw_outputs += 1;
    }
    assert!(raw_outputs > 0);

    engine.stop().await.unwrap();
}

#[tokio::test]
async fn raw_series_scan_rejects_unsafe_last_row_selectors() {
    use datafusion_common::ScalarValue;

    let (_env, engine, region) = fixture().await;
    build(&engine, &region).await;
    let metadata = region.version().metadata.clone();
    let cases = [
        (
            TimeSeriesRowSelector::LastRow { after_merge: false },
            vec![],
            None,
        ),
        (
            TimeSeriesRowSelector::LastRow { after_merge: true },
            vec![col("field_0").gt(lit(0.0))],
            None,
        ),
        (
            TimeSeriesRowSelector::LastRow { after_merge: true },
            vec![col("ts").not_eq(lit(ScalarValue::TimestampMillisecond(Some(1500), None)))],
            Some(common_time::range::TimestampRange::min_to_max()),
        ),
    ];
    for (selector, filters, time_range) in cases {
        let mut input = scan_input(&region, (0..metadata.column_metadatas.len()).collect());
        input.predicate = PredicateGroup::new(&metadata, &filters).unwrap();
        input.time_range = time_range;
        input.series_row_selector = Some(selector);
        let scan = SeriesScan::new(input);
        let binding = labels(scan.metadata());
        assert!(!matches!(scan.raw_series_schema(&binding), Ok(Some(_))));
    }
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn residual_conjuncts_still_filter_discovered_series() {
    let (_env, engine, region) = fixture().await;
    // The first series has `tag_1 = "x"` and fails the residual; the second (`"y"`) survives.
    write_with_tags(&engine, &region, 2, 3000, Some(2.0), &["a", "y"]).await;
    flush_region(&engine, region.region_id, None).await;
    build(&engine, &region).await;
    let predicate = col("tag_0")
        .eq(lit("a"))
        .and(Expr::Not(Box::new(col("tag_1").eq(lit("x")))));
    {
        let mut input = scan_input(
            &region,
            (0..region.version().metadata.column_metadatas.len()).collect(),
        );
        input.predicate =
            PredicateGroup::new(&region.version().metadata, std::slice::from_ref(&predicate))
                .unwrap();
        let scanner = SeriesScan::new(input);
        let binding = labels(scanner.metadata());
        let ctx = QueryScanContext::default();
        let metrics = ExecutionPlanMetricsSet::new();
        let stream = scanner
            .scan_series_partition(&ctx, &metrics, 0, &binding)
            .unwrap()
            .unwrap();
        let chunks = stream.try_collect::<Vec<_>>().await.unwrap();
        assert_eq!(vec![(3000, 2.0)], samples(&chunks));
        // Streamed windows are transient, so discovery is asserted on an explicit
        // materialization of the same binding instead of the shared cell.
        scanner
            .prepare_series(&ctx, &metrics, &binding)
            .await
            .unwrap()
            .expect("materialized preparation must exist");
        let prepared = scanner.prepared.source.get().unwrap().as_ref().unwrap();
        // `tag_0 = 'a'` matches both series; only the residual drops `tag_1 = 'x'`.
        assert_eq!(1, prepared.candidates.len());
        assert_eq!(2, prepared.candidates[0].key.tsid);
    }
    engine.stop().await.unwrap();
}

#[rstest::rstest]
#[case::last_row(false)]
#[case::last_non_null(true)]
#[tokio::test]
async fn identity_merge_preserves_tag_and_mixed_predicates(#[case] last_non_null: bool) {
    let mode = if last_non_null {
        "last_non_null"
    } else {
        "last_row"
    };
    let (_env, engine, region) = indexed_fixture(mode).await;
    if last_non_null {
        // A newer null in the first field must recover the older value across SSTs.
        let metadata = region.version().metadata.clone();
        engine
            .handle_request(
                region.region_id,
                RegionRequest::Put(RegionPutRequest {
                    rows: Rows {
                        schema: vec![
                            ColumnSchema {
                                column_name: "__primary_key".into(),
                                datatype: ColumnDataType::Binary as i32,
                                semantic_type: SemanticType::Tag as i32,
                                ..Default::default()
                            },
                            ColumnSchema {
                                column_name: "ts".into(),
                                datatype: ColumnDataType::TimestampMillisecond as i32,
                                semantic_type: SemanticType::Timestamp as i32,
                                ..Default::default()
                            },
                            ColumnSchema {
                                column_name: "field_0".into(),
                                datatype: ColumnDataType::Float64 as i32,
                                semantic_type: SemanticType::Field as i32,
                                ..Default::default()
                            },
                        ],
                        rows: vec![api::v1::Row {
                            values: vec![
                                api::v1::Value {
                                    value_data: Some(ValueData::BinaryValue(
                                        new_sparse_primary_key(&["a", "x"], &metadata, 10, 0),
                                    )),
                                },
                                api::v1::Value {
                                    value_data: Some(ValueData::TimestampMillisecondValue(1000)),
                                },
                                api::v1::Value { value_data: None },
                            ],
                        }],
                    },
                    skip_wal: false,
                    hint: Some(api::v1::WriteHint {
                        primary_key_encoding: api::v1::PrimaryKeyEncoding::Sparse as i32,
                    }),
                    partition_expr_version: None,
                }),
            )
            .await
            .unwrap();
        flush_region(&engine, region.region_id, None).await;
    }
    build(&engine, &region).await;
    let cases = [
        (col("tag_0").eq(lit("a")), true),
        (col("tag_0").is_null().or(col("tag_0").eq(lit(""))), true),
        (
            col("tag_0").eq(lit("a")).or(col("field_0").gt(lit(0.0))),
            false,
        ),
        (col("field_0").gt(lit(0.0)), true),
        (
            col("tag_0").eq(lit("a")).and(col("field_0").gt(lit(0.0))),
            true,
        ),
    ];
    for (predicate, identity_only) in cases {
        {
            let mut input = scan_input(
                &region,
                (0..region.version().metadata.column_metadatas.len()).collect(),
            );
            input.predicate =
                PredicateGroup::new(&region.version().metadata, std::slice::from_ref(&predicate))
                    .unwrap();
            let scanner = SeriesScan::new(input);
            let binding = labels(scanner.metadata());
            let schema = scanner.raw_series_schema(&binding).unwrap().unwrap();
            let explicit = scanner.raw_series_has_explicit_labels(&binding).unwrap();
            assert!(explicit);
            let ctx = QueryScanContext::default();
            let metrics = ExecutionPlanMetricsSet::new();
            let stream = scanner
                .scan_series_partition(&ctx, &metrics, 0, &binding)
                .unwrap()
                .unwrap();
            assert_eq!(schema.as_ref(), stream.schema().as_ref());
            assert!(same_labels(stream.label_source(), &binding));
            assert_eq!(explicit, stream.label_decode_spec().is_none());
            assert_eq!(
                scanner.raw_series_identity_encoding(),
                stream.identity_encoding()
            );
            assert_eq!(SeriesOrdering::KeyThenTime, stream.ordering());
            assert_eq!(scanner.raw_series_ordering().unwrap(), stream.ordering());
            let chunks = stream.try_collect::<Vec<_>>().await.unwrap();
            assert!(
                chunks
                    .iter()
                    .all(|chunk| chunk.metric.is_some() == explicit)
            );
            if predicate == col("tag_0").is_null().or(col("tag_0").eq(lit(""))) {
                assert!(chunks.is_empty());
            } else {
                assert_eq!(samples(&chunks), vec![(1000, 1.0), (2000, 1.0)]);
            }
            // Streamed windows are transient, so the shared cell fills only on an explicit
            // materialization, whose sample schema is asserted apart from the stream.
            scanner
                .prepare_series(&ctx, &metrics, &binding)
                .await
                .unwrap()
                .expect("materialized preparation must exist");
            let prepared = scanner
                .prepared
                .source
                .get()
                .expect("columnar source must be prepared");
            assert_eq!(
                identity_only,
                prepared.as_ref().unwrap().sample_schema.is_some()
            );
        }
    }
    engine.stop().await.unwrap();
}

#[test]
fn sparse_labels_prune_unused_large_value_and_preserve_null_and_empty() {
    let giant = "x".repeat(8192);
    let values: ArrayRef = Arc::new(StringArray::from(vec![
        None,
        Some(&giant[..]),
        Some(""),
        Some("small"),
    ]));
    let keys = UInt32Array::from(vec![Some(1), Some(2), None, Some(3), Some(3)]);
    let dict: ArrayRef = Arc::new(DictionaryArray::<UInt32Type>::try_new(keys, values).unwrap());
    let dense = RecordBatch::try_from_iter([("tag", dict.clone())]).unwrap();
    let dense = compact_label_dictionaries(dense).unwrap();
    assert!(Arc::ptr_eq(dense.column(0), &dict));
    let fresh = take_record_batch(&dense, &UInt64Array::from(vec![1, 2, 3, 4])).unwrap();
    // More rows than non-null slots, but the largest value is no longer referenced.
    for sparse in [fresh, dense.slice(1, 4)] {
        let retained = compact_label_dictionaries(sparse).unwrap();
        assert!(Arc::ptr_eq(retained.schema_ref(), dense.schema_ref()));
        let dict = retained
            .column(0)
            .as_any()
            .downcast_ref::<DictionaryArray<UInt32Type>>()
            .unwrap();
        let strings = dict
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(strings.len(), 2);
        assert_eq!(
            dict.keys_iter()
                .map(|k| k.map(|i| strings.value(i)))
                .collect::<Vec<_>>(),
            [Some(""), None, Some("small"), Some("small")]
        );
        assert!(dict.get_buffer_memory_size() < giant.len());
    }
}

#[test]
fn label_dictionary_shares_dense_values_and_prunes_sparse_values() {
    let values: ArrayRef = Arc::new(StringArray::from_iter_values(
        (0..1024).map(|id| format!("{id:0256}")),
    ));
    let keys = UInt32Array::from_iter_values(0..1024);
    let dict: ArrayRef =
        Arc::new(DictionaryArray::<UInt32Type>::try_new(keys, values.clone()).unwrap());
    let batch = RecordBatch::try_from_iter([("tag", dict)]).unwrap();
    for (rows, shared) in [(768, true), (512, true), (256, false)] {
        let retained = compact_label_dictionaries(batch.slice(0, rows)).unwrap();
        let dict = retained
            .column(0)
            .as_any()
            .downcast_ref::<DictionaryArray<UInt32Type>>()
            .unwrap();
        assert_eq!(Arc::ptr_eq(dict.values(), &values), shared, "rows={rows}");
        assert_eq!(dict.values().len(), if shared { 1024 } else { rows });
    }
}

#[test]
fn one_fresh_label_does_not_pin_a_dense_dictionary() {
    let values: ArrayRef = Arc::new(StringArray::from(vec![
        None,
        Some("a"),
        Some("b"),
        Some("c"),
    ]));
    let keys = UInt32Array::from(vec![1, 2, 3]);
    let dict: ArrayRef = Arc::new(DictionaryArray::<UInt32Type>::try_new(keys, values).unwrap());
    let batch = RecordBatch::try_from_iter([("tag", dict.clone())]).unwrap();
    let full = compact_label_dictionaries(batch).unwrap();
    assert!(Arc::ptr_eq(full.column(0), &dict));
    let fresh = take_record_batch(&full, &UInt64Array::from(vec![2])).unwrap();
    for sparse in [fresh, full.slice(2, 1)] {
        let retained = compact_label_dictionaries(sparse).unwrap();
        let dict = retained
            .column(0)
            .as_any()
            .downcast_ref::<DictionaryArray<UInt32Type>>()
            .unwrap();
        assert_eq!(dict.values().len(), 1);
        assert_eq!(dict.key(0), Some(0));
        assert_eq!(
            dict.values()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "c"
        );
    }
}

#[test]
fn small_key_slice_keeps_shared_label_values() {
    let values: ArrayRef = Arc::new(StringArray::from(vec![None, Some("a")]));
    let keys = UInt32Array::from(vec![1; 1024]);
    let dict: ArrayRef =
        Arc::new(DictionaryArray::<UInt32Type>::try_new(keys, values.clone()).unwrap());
    let batch = RecordBatch::try_from_iter([("tag", dict)]).unwrap();
    let retained = compact_label_dictionaries(batch.slice(0, 1)).unwrap();
    let dict = retained
        .column(0)
        .as_any()
        .downcast_ref::<DictionaryArray<UInt32Type>>()
        .unwrap();
    assert!(Arc::ptr_eq(dict.values(), &values));
    assert_eq!(dict.key(0), Some(1));
    assert!(dict.keys().get_buffer_memory_size() < 1024 * size_of::<u32>());
}

#[tokio::test]
async fn prepared_labels_share_repeated_values_with_sample_time_filter() {
    use datafusion::execution::memory_pool::GreedyMemoryPool;
    use datafusion_common::ScalarValue;

    use crate::cache::{CacheManager, CacheStrategy};

    let (_env, engine, region) = authoritative_fixture("last_row").await;
    let repeated = "x".repeat(256);
    for id in 0..4 {
        write_with_tags(
            &engine,
            &region,
            id,
            1000 + id as i64,
            Some(1.0),
            &["a", &repeated],
        )
        .await;
    }
    flush_region(&engine, region.region_id, None).await;
    build(&engine, &region).await;
    let metadata = region.metadata();
    let strategy = CacheStrategy::EnableAll(Arc::new(
        CacheManager::builder()
            .index_result_cache_size(1024 * 1024)
            .build(),
    ));
    let ctx = QueryScanContext {
        explain_verbose: false,
        memory_pool: Arc::new(GreedyMemoryPool::new(16 * 1024 * 1024)),
    };
    let prepare = async || {
        let mut input = scan_input(&region, (0..metadata.column_metadatas.len()).collect());
        input.cache_strategy = strategy.clone();
        input.predicate = PredicateGroup::new(
            &metadata,
            &[
                col("tag_0").eq(lit("a")),
                col("ts").gt(lit(ScalarValue::TimestampMillisecond(Some(1000), None))),
            ],
        )
        .unwrap();
        let scan = SeriesScan::new(input);
        let source = scan
            .prepare_series(
                &ctx,
                &ExecutionPlanMetricsSet::new(),
                &labels(scan.metadata()),
            )
            .await
            .unwrap()
            .unwrap();
        let chunks = source
            .read_series(0..source.num_series())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(
            samples(&chunks),
            vec![(1001, 1.0), (1002, 1.0), (1003, 1.0)]
        );
        let tags = chunks
            .iter()
            .map(|chunk| chunk.metric.as_ref().unwrap().get("tag_1").unwrap())
            .collect::<Vec<_>>();
        assert_eq!(tags.len(), 3);
        assert!(
            tags.iter()
                .all(|tag| *tag == repeated && tag.as_ptr() == tags[0].as_ptr())
        );
        chunks[0].metric.clone().unwrap()
    };

    let old = prepare().await;
    let original = old.get("tag_1").unwrap().as_ptr() as usize;
    let shared = prepare().await;
    assert_eq!(shared.get("tag_1").unwrap().as_ptr() as usize, original);
    drop(shared);
    strategy
        .index_result_cache()
        .unwrap()
        .invalidate_all()
        .await;
    let fresh = prepare().await;
    assert_ne!(fresh.get("tag_1").unwrap().as_ptr() as usize, original);
    drop(fresh);

    // Only the original label still owns a query reservation, independently of the cache.
    assert_eq!(old.get("tag_1"), Some(repeated.as_str()));
    assert_eq!(old.get("tag_1").unwrap().as_ptr() as usize, original);
    assert!(ctx.memory_pool.reserved() > 0);
    drop(old);
    assert_eq!(ctx.memory_pool.reserved(), 0);
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn overlapping_indexes_retain_only_new_label_rows() {
    let (_env, engine, region) = fixture().await;
    const LATER: i64 = 6 * 86_400_000;
    for timestamp in [3000, LATER] {
        for id in 1..=32 {
            let tag = format!("tag-{id}");
            write_with_tags(&engine, &region, id, timestamp, Some(1.0), &["a", &tag]).await;
        }
        flush_region(&engine, region.region_id, None).await;
    }
    write_with_tags(&engine, &region, 33, LATER, Some(1.0), &["a", "tag-33"]).await;
    flush_region(&engine, region.region_id, None).await;
    build(&engine, &region).await;
    assert!(region.version().ssts.series_indexes().len() >= 2);
    let scan = scanner(&region);
    let source = scan
        .prepare_series(
            &QueryScanContext::default(),
            &ExecutionPlanMetricsSet::new(),
            &labels(scan.metadata()),
        )
        .await
        .unwrap()
        .unwrap();
    let prepared = scan.prepared.source.get().unwrap().as_ref().unwrap();
    assert_eq!(34, prepared.candidates.len());
    // Duplicate rows from an overlapping index are dropped before labels are retained, so no
    // series keeps the same timestamp twice. Asserted on this preparation's own rows instead of
    // on the process-global counters: concurrent preparations in the same process move those
    // counters too, which made a delta comparison fail under parallel test runs.
    let chunks = source
        .read_series(0..source.num_series())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    for chunk in &chunks {
        let mut seen = std::collections::BTreeSet::new();
        for i in 0..chunk.time.len() {
            let timestamp = chunk.time.timestamp(i).unwrap();
            assert!(
                seen.insert(timestamp),
                "series retained two rows at the same timestamp {timestamp}"
            );
        }
    }
    for candidate in prepared.candidates.iter() {
        let expected = if candidate.key.tsid == 0 {
            "x".to_string()
        } else {
            format!("tag-{}", candidate.key.tsid)
        };
        assert_eq!(
            candidate.metric.as_ref().unwrap().get("tag_1"),
            Some(expected.as_str())
        );
    }
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn overlapping_indexes_deduplicate_by_id() {
    let (_env, engine, region) = authoritative_fixture("last_row").await;
    for value in [1.0, 2.0] {
        write(&engine, &region, 7, 1000, Some(value)).await;
        flush_region(&engine, region.region_id, None).await;
    }
    assert_eq!(region.version().ssts.series_indexes().len(), 2);
    build(&engine, &region).await;
    let chunks = prepared_raw_chunks(&engine, region.region_id).await;
    assert_eq!(samples(&chunks), vec![(1000, 2.0)]);
    engine.stop().await.unwrap();
}

/// A key past 8 KiB must prepare and read like any other: the series-index writer, the
/// samples writer, and preparation all accept the same key, so no artifact can be published
/// that preparation then refuses.
#[tokio::test]
async fn long_keys_prepare_and_read() {
    let (_env, engine, region) = fixture().await;
    let metadata = region.version().metadata.clone();
    let label = "x".repeat(8 * 1024);
    let key = new_sparse_primary_key(&[label.as_str(), "z"], &metadata, 10, 1);
    assert!(key.len() > 8 * 1024, "{}", key.len());
    for (timestamp, value) in [(1000, 1.0), (2000, 2.0)] {
        write_primary_key(&engine, &region, key.clone(), timestamp, Some(value)).await;
    }
    flush_region(&engine, region.region_id, None).await;
    build(&engine, &region).await;

    let mut input = scan_input(&region, (0..metadata.column_metadatas.len()).collect());
    // The fixture's default predicate would hide this series.
    input.predicate = PredicateGroup::new(&metadata, &[]).unwrap();
    let scan = SeriesScan::new(input);
    let ctx = QueryScanContext::default();
    let metrics = ExecutionPlanMetricsSet::new();
    let binding = labels(scan.metadata());
    let source = scan
        .prepare_series(&ctx, &metrics, &binding)
        .await
        .unwrap()
        .unwrap();
    let ordinal = (0..source.num_series())
        .find(|ordinal| {
            source.series_info(*ordinal).unwrap().identity
                == SeriesIdentity::Metric(MetricSeriesId {
                    table_id: 10,
                    tsid: 1,
                })
        })
        .expect("preparation must keep the series whose key is longer than 8 KiB");
    let chunks = source
        .read_series(ordinal..ordinal + 1)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(
        rows(&chunks)
            .into_iter()
            .map(|(_, timestamp, value)| (timestamp, value))
            .collect::<Vec<_>>(),
        vec![(1000, 1.0), (2000, 2.0)]
    );
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn visibility_fast_path_preserves_buffers_and_partial_filtering() {
    use common_time::{Timestamp, range::TimestampRange};
    use datatypes::arrow::array::TimestampMillisecondArray;
    use store_api::storage::SequenceRange;

    let (_env, engine, region) = fixture().await;
    let metadata = region.version().metadata.clone();
    let time_name = metadata.time_index_column().column_schema.name.clone();
    // Deliberately unordered: first/last values alone cannot prove visibility.
    let sequences = vec![Some(3), Some(5), Some(2), Some(4)];
    let times = vec![Some(0), Some(2), Some(-1), Some(1)];
    let cases = [
        (None, None, None),
        (Some(5), SequenceRange::new(Some(1), Some(5)), Some((-1, 3))),
        (Some(5), SequenceRange::new(Some(1), None), None),
        (None, SequenceRange::new(None, Some(5)), None),
        (Some(4), None, None),
        (None, SequenceRange::new(Some(2), None), None),
        (None, SequenceRange::new(None, Some(4)), None),
        (None, SequenceRange::new(Some(5), Some(5)), None),
        (None, None, Some((-1, 2))),
        (None, None, Some((0, 3))),
    ];
    for nulls in [false, true] {
        for (snapshot, range, bounds) in cases {
            let mut sequences = sequences.clone();
            let mut times = times.clone();
            if nulls {
                sequences[0] = None;
                times[1] = None;
            }
            let input = ScanInput::builder(
                region.access_layer.clone(),
                FlatProjectionMapper::new(&metadata, vec![]).unwrap(),
            )
            .with_snapshot_sequence(snapshot)
            .with_sequence_range(range)
            .with_time_range(bounds.and_then(|(start, end)| {
                TimestampRange::new(
                    Timestamp::new_millisecond(start),
                    Timestamp::new_millisecond(end),
                )
            }))
            .build();
            let context = StreamContext::seq_scan_ctx(input);
            let batch = RecordBatch::try_from_iter(vec![
                (
                    time_name.as_str(),
                    Arc::new(TimestampMillisecondArray::from(times.clone())) as ArrayRef,
                ),
                (
                    SEQUENCE_COLUMN_NAME,
                    Arc::new(UInt64Array::from(sequences.clone())) as ArrayRef,
                ),
            ])
            .unwrap();
            let expected = sequences
                .iter()
                .zip(&times)
                .filter_map(|(seq, time)| {
                    let (seq, time) = ((*seq)?, (*time)?);
                    let visible = snapshot.is_none_or(|max| seq <= max)
                        && range.is_none_or(|range| match range {
                            SequenceRange::Gt { min } => seq > min,
                            SequenceRange::LtEq { max } => seq <= max,
                            SequenceRange::GtLtEq { min, max } => seq > min && seq <= max,
                        })
                        && bounds.is_none_or(|(start, end)| time >= start && time < end);
                    visible.then_some(seq)
                })
                .collect::<Vec<_>>();
            let filtered = filter_visibility(batch.clone(), &context, false).unwrap();
            let actual = filtered
                .column(1)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap();
            assert_eq!(expected.as_slice(), actual.values().as_ref());
            if expected.len() == batch.num_rows() {
                assert!(Arc::ptr_eq(batch.column(0), filtered.column(0)));
                assert!(Arc::ptr_eq(batch.column(1), filtered.column(1)));
            }
        }
    }
    engine.stop().await.unwrap();
}

/// A label binding that carries the same labels over a distinct pinned metadata snapshot.
fn rebuilt_binding(binding: &RawLabelSource) -> RawLabelSource {
    let RawLabelSource::PrimaryKey {
        metric_name,
        physical_metadata,
        logical_tags,
    } = binding
    else {
        unreachable!("the fixture binds a primary key source");
    };
    RawLabelSource::PrimaryKey {
        metric_name: metric_name.clone(),
        physical_metadata: Arc::new((**physical_metadata).clone()),
        logical_tags: logical_tags.clone(),
    }
}

/// One execution asks the bound scanner for the same preflight from every output partition, in the
/// order `SeriesScanExec::execute` uses: `raw_series_schema`, then
/// `raw_series_has_explicit_labels`, then `scan_series_partition`. All three validate the same
/// pinned state and label binding, so the whole execution must run the preflight once, not once
/// per partition per call.
#[tokio::test]
async fn preflight_runs_once_for_every_partition_of_one_execution() {
    let (_env, engine, region) = fixture().await;
    write(&engine, &region, 0, 1000, Some(1.0)).await;
    write(&engine, &region, 0, 2000, Some(1.0)).await;
    write(&engine, &region, 1, 1000, Some(2.0)).await;
    flush_region(&engine, region.region_id, None).await;
    build(&engine, &region).await;

    let mut scanner = scanner(&region);
    let binding = labels(scanner.metadata());
    let ranges = scanner.properties().partitions[0].clone();
    scanner
        .prepare(PrepareRequest::default().with_ranges(vec![ranges, vec![], vec![]]))
        .unwrap();
    let partitions = scanner.properties().num_partitions();
    assert!(
        partitions > 1,
        "several partitions are what makes repeated preflights observable"
    );
    let ctx = QueryScanContext {
        explain_verbose: true,
        ..Default::default()
    };
    let metrics = ExecutionPlanMetricsSet::new();
    let mut streams = Vec::new();
    for partition in 0..partitions {
        assert!(scanner.raw_series_schema(&binding).unwrap().is_some());
        assert!(scanner.raw_series_has_explicit_labels(&binding).unwrap());
        let stream = scanner
            .scan_series_partition(&ctx, &metrics, partition, &binding)
            .unwrap()
            .expect("the fixture prepares its columnar sources");
        streams.push(stream.try_collect::<Vec<_>>());
        assert_eq!(
            1,
            scanner.preflight_runs(),
            "partition {partition} re-ran a preflight the execution already answered"
        );
    }
    let output = futures::future::try_join_all(streams).await.unwrap();
    let reported = verbose_metrics(&scanner);
    assert_eq!(partitions, reported.len());
    let mut preparations = 0;
    for (partition, chunks) in output.iter().enumerate() {
        let metrics = &reported[partition]["metrics"];
        let rows: usize = chunks.iter().map(|chunk| chunk.time.len()).sum();
        assert_eq!(metrics["num_rows"], rows);
        assert_eq!(metrics["num_batches"], chunks.len());
        assert_eq!(metrics["stream_eof"], true);
        let counts = &metrics["narthex_metrics"]["counts"];
        preparations += counts["prepare_executions"].as_u64().unwrap_or_default();
        if rows > 0 {
            assert!(metrics["num_sst_rows"].as_u64().unwrap() >= rows as u64);
            assert_eq!(counts["output_rows"], metrics["num_sst_rows"]);
            assert_eq!(counts["batches"], metrics["num_sst_batches"]);
            assert!(counts["decoded_rows"].as_u64().unwrap() >= rows as u64);
            assert!(metrics["top_file_metrics"].is_object());
        }
    }
    assert_eq!(1, preparations);
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn batch_scan_excludes_shared_discovery_wait() {
    let (_env, engine, region) = fixture().await;
    write(&engine, &region, 0, 1000, Some(1.0)).await;
    flush_region(&engine, region.region_id, None).await;
    build(&engine, &region).await;

    let mut scan = scanner(&region);
    let ranges = scan.properties().partitions[0].clone();
    scan.prepare(PrepareRequest::default().with_ranges(vec![ranges, vec![]]))
        .unwrap();
    let ctx = QueryScanContext::default();
    let owner = ExecutionPlanMetricsSet::new();
    let waiter = ExecutionPlanMetricsSet::new();
    let mut first = scan.scan_partition(&ctx, &owner, 0).unwrap();
    let mut second = scan.scan_partition(&ctx, &waiter, 1).unwrap();

    // Hold the initializer across both first polls, then drive only the owner.
    let mut hold = Box::pin(scan.prepared.source.get_or_init(std::future::pending));
    assert!(futures::poll!(&mut hold).is_pending());
    assert!(futures::poll!(first.next()).is_pending());
    assert!(futures::poll!(second.next()).is_pending());
    drop(hold);
    let wait_start = Instant::now();
    while let Some(batch) = first.next().await {
        batch.unwrap();
    }
    let wait = wait_start.elapsed();
    let resumed = Instant::now();
    while let Some(batch) = second.next().await {
        batch.unwrap();
    }
    let output = resumed.elapsed();
    let owner = owner.clone_inner();
    let waiter = waiter.clone_inner();
    let discovery = owner.sum_by_name("build_parts_cost").unwrap().as_usize();
    assert!(discovery > 0);
    assert!(owner.sum_by_name("scan_cost").unwrap().as_usize() >= discovery);
    // DataFusion rounds zero up to one nanosecond when aggregating timers.
    let build = waiter
        .iter()
        .find(|m| m.value().name() == "build_parts_cost")
        .unwrap();
    assert_eq!(0, build.value().as_usize());
    let scan_cost = waiter.sum_by_name("scan_cost").unwrap().as_usize();
    assert!(
        scan_cost <= output.as_nanos() as usize,
        "{scan_cost} includes {wait:?} of waiting"
    );
    engine.stop().await.unwrap();
}

/// The memoized preflight must not outlive the state it was derived from, and it must never answer
/// for another binding: the preflight validates the pinned metadata snapshot, so a look-alike
/// binding is still rejected on every call.
#[tokio::test]
async fn reset_state_and_other_bindings_drop_the_preflight_cache() {
    let (_env, engine, region) = fixture().await;
    write(&engine, &region, 0, 1000, Some(1.0)).await;
    flush_region(&engine, region.region_id, None).await;
    build(&engine, &region).await;

    let mut scanner = scanner(&region);
    let binding = labels(scanner.metadata());
    assert!(scanner.raw_series_schema(&binding).unwrap().is_some());
    assert_eq!(1, scanner.preflight_runs());
    // An unchanged binding is served from the cache.
    assert!(scanner.raw_series_schema(&binding).unwrap().is_some());
    assert_eq!(1, scanner.preflight_runs());

    // A look-alike binding is not a cache hit, and its rejection is not cached either.
    let look_alike = rebuilt_binding(&binding);
    assert!(scanner.raw_series_schema(&look_alike).is_err());
    assert_eq!(2, scanner.preflight_runs());
    assert!(scanner.raw_series_schema(&look_alike).is_err());
    assert_eq!(3, scanner.preflight_runs());

    // `reset_state` rewrites the state the preflight read, so it must drop the cached answer.
    scanner.reset_state();
    assert!(scanner.raw_series_schema(&binding).unwrap().is_some());
    assert_eq!(
        4,
        scanner.preflight_runs(),
        "reset_state must drop the memoized preflight"
    );
    assert!(scanner.raw_series_schema(&binding).unwrap().is_some());
    assert_eq!(4, scanner.preflight_runs());

    // `prepare` rewrites the partition assignment the preflight read as well.
    scanner.prepare(PrepareRequest::default()).unwrap();
    assert!(scanner.raw_series_schema(&binding).unwrap().is_some());
    assert_eq!(
        5,
        scanner.preflight_runs(),
        "prepare must drop the memoized preflight"
    );
    engine.stop().await.unwrap();
}

/// A dynamic filter joins the predicate group the preflight inspects, and the preflight rejects
/// every dynamic filter because a fresh execution cannot promise to keep its semantics. An
/// execution that already holds an answer must therefore recompute it once a filter is added:
/// replaying the cached preparation would keep sending rows through the raw path that ignores the
/// new predicate.
#[tokio::test]
async fn added_dynamic_filters_drop_the_preflight_cache() {
    use datafusion::physical_plan::expressions::{DynamicFilterPhysicalExpr, lit as physical_lit};

    let (_env, engine, region) = parquet_fixture().await;
    let mut scanner = scanner(&region);
    let binding = labels(scanner.metadata());
    // The fixture's static filters pass the preflight, and the second ask is served from the cache
    // the first one filled.
    assert!(scanner.raw_series_schema(&binding).unwrap().is_some());
    assert!(scanner.raw_series_schema(&binding).unwrap().is_some());

    // Only the presence of a dynamic filter matters to the preflight, not its contents.
    let dynamic_filter = Arc::new(DynamicFilterPhysicalExpr::new(vec![], physical_lit(true)));
    assert_eq!(
        vec![true],
        scanner.add_dyn_filter_to_predicate(vec![dynamic_filter])
    );

    // The cached answer no longer describes the scan's predicate, so asking again must reject the
    // raw path instead of replaying the preparation that ignored the filter.
    assert!(
        scanner.raw_series_schema(&binding).unwrap().is_none(),
        "an added dynamic filter must reach the next preflight"
    );
    assert!(!scanner.raw_series_has_explicit_labels(&binding).unwrap());
    assert!(
        scanner
            .prepare_series(
                &QueryScanContext::default(),
                &ExecutionPlanMetricsSet::new(),
                &binding,
            )
            .await
            .unwrap()
            .is_none(),
        "the ordinary scan covers a scan that added a dynamic filter"
    );
    engine.stop().await.unwrap();
}

#[rstest::rstest]
#[case::raw_bulk(false, false, "narthex")]
#[case::raw_parquet(false, false, "flat")]
#[case::encoded_bulk(true, false, "narthex")]
#[case::append_bulk(false, true, "narthex")]
#[case::append_raw_parquet(false, true, "flat")]
#[case::append_encoded_bulk(true, true, "narthex")]
#[tokio::test]
async fn authoritative_narthex_preparation_without_sidecars(
    #[case] encoded: bool,
    #[case] append: bool,
    #[case] format: &str,
) {
    let mut env = TestEnv::with_prefix("narthex-prepared-authoritative").await;
    let engine = env
        .create_engine(MitoConfig {
            ..Default::default()
        })
        .await;
    let mut metadata = sst_region_metadata_with_encoding(PrimaryKeyEncoding::Sparse);
    metadata
        .column_metadatas
        .iter_mut()
        .find(|column| column.column_id == 2)
        .unwrap()
        .column_schema
        .data_type = ConcreteDataType::float64_datatype();
    let mut create = crate::test_util::CreateRequestBuilder::new()
        .insert_option("primary_key_encoding", "sparse")
        .insert_option("sst_format", format)
        .insert_option("memtable.type", "bulk")
        .build();
    create.column_metadatas = metadata.column_metadatas;
    create.primary_key = metadata.primary_key;
    // Encoded writes must work and raw writes must be rejected regardless of metadata order.
    create.primary_key[2..].reverse();
    create
        .options
        .insert("append_mode".into(), append.to_string());
    if encoded {
        for (key, value) in [
            ("memtable.bulk.merge_threshold", "2"),
            ("memtable.bulk.encode_row_threshold", "1"),
            ("memtable.bulk.encode_bytes_threshold", "1"),
        ] {
            create.options.insert(key.into(), value.into());
        }
    }
    let id = store_api::storage::RegionId::new(42, 0);
    let raw_schema = crate::test_util::rows_schema(&create);
    let reopen = create.clone();
    engine
        .handle_request(id, RegionRequest::Create(create))
        .await
        .unwrap();
    let region = engine.get_region(id).unwrap();
    let raw_count = 1;
    if encoded {
        write(&engine, &region, 7, 1000, Some(10.0)).await;
    } else {
        let values = raw_schema
            .iter()
            .map(|column| match column.column_name.as_str() {
                "__table_id" => ValueData::U32Value(10),
                "__tsid" => ValueData::U64Value(7),
                "tag_0" => ValueData::StringValue("a".into()),
                "tag_1" => ValueData::StringValue("x".into()),
                "ts" => ValueData::TimestampMillisecondValue(1000),
                "field_0" => ValueData::F64Value(10.0),
                other => panic!("unexpected column {other}"),
            })
            .collect::<Vec<_>>();
        let error = engine
            .handle_request(
                id,
                RegionRequest::Put(store_api::region_request::RegionPutRequest {
                    rows: Rows {
                        schema: raw_schema.clone(),
                        rows: vec![row(values)],
                    },
                    hint: None,
                    partition_expr_version: None,
                    skip_wal: false,
                }),
            )
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("sparse regions require pre-encoded primary keys"),
            "{error}"
        );
        engine.stop().await.unwrap();
        return;
    }
    write_with_tags(&engine, &region, 8, 1000, Some(20.0), &["b", "x"]).await;
    // Synchronous compaction makes the encoded reader independent of background scheduling.
    let memtable = region.version().memtables.list_memtables().pop().unwrap();
    memtable.compact(false).unwrap();
    let ranges = memtable.ranges(None, Default::default()).unwrap();
    assert!(ranges.ranges.values().any(|range| matches!(
        range.encoded().map(|range| range.data),
        Some(crate::memtable::EncodedData::Narthex(_))
    )));
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
    let pool = Arc::new(GreedyMemoryPool::new(32 * 1024 * 1024));
    let ctx = QueryScanContext {
        explain_verbose: true,
        memory_pool: pool.clone(),
    };
    let metrics = ExecutionPlanMetricsSet::new();
    for stage in 0..3 {
        if stage == 1 {
            flush_region(&engine, id, None).await;
            crate::test_util::reopen_region(
                &engine,
                id,
                reopen.table_dir.clone(),
                true,
                reopen.options.clone(),
            )
            .await;
        }
        if stage == 2 {
            write(&engine, &region, 7, 1000, Some(1.0)).await;
        }
        let request = ScanRequest {
            distribution: Some(TimeSeriesDistribution::PerSeries),
            filters: vec![col("field_0").gt(lit(5.0))],
            ..Default::default()
        };
        let constrained = engine.handle_query(id, request.clone()).await.unwrap();
        let limited = QueryScanContext {
            memory_pool: Arc::new(GreedyMemoryPool::new(1)),
            ..Default::default()
        };
        assert!(
            constrained
                .prepare_series(&limited, &metrics, &labels(constrained.metadata()))
                .await
                .is_err()
        );
        drop(constrained);
        assert_eq!(limited.memory_pool.reserved(), 0);
        let scan = engine.handle_query(id, request.clone()).await.unwrap();
        let binding = labels(scan.metadata());
        let prepared = scan
            .prepare_series(&ctx, &metrics, &binding)
            .await
            .unwrap()
            .expect("narthex reads must prepare without sidecars, including live memory");
        assert!(pool.reserved() > 0);
        let mut cancelled = prepared.read_series(0..prepared.num_series()).unwrap();
        assert!(cancelled.try_next().await.unwrap().is_some());
        drop(cancelled);
        let partial = &verbose_metrics(scan.as_ref())[0]["metrics"];
        assert_eq!(partial["stream_eof"], false);
        assert_ne!(partial["total_cost"], "0ns");
        assert_eq!(partial["num_batches"], 1);
        assert_ne!(partial["yield_cost"], "0ns");
        let chunks = prepared
            .read_series(0..prepared.num_series())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let mut actual = samples(&chunks);
        actual.sort_by(|a, b| a.1.total_cmp(&b.1));
        let expected = if stage < 2 {
            vec![(1000, 10.0), (1000, 20.0)]
        } else {
            vec![(1000, 20.0)]
        };
        assert_eq!(expected, actual, "raw stage {stage}");
        let scan = engine.handle_query(id, request).await.unwrap();
        let mut rows = 0;
        for partition in 0..scan.properties().num_partitions() {
            let batches = scan
                .scan_partition(&ctx, &metrics, partition)
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            rows += batches.iter().map(|batch| batch.num_rows()).sum::<usize>();
        }
        assert_eq!(
            if append {
                raw_count + 1
            } else {
                expected.len()
            },
            rows,
            "batch stage {stage}"
        );
        let reported = verbose_metrics(scan.as_ref());
        let sum = |key: &str| {
            reported
                .iter()
                .map(|p| p["metrics"][key].as_u64().unwrap_or_default())
                .sum::<u64>()
        };
        assert_eq!(rows as u64, sum("num_rows"));
        assert_eq!(stage != 1, sum("num_mem_ranges") > 0);
        if stage == 0 {
            assert_eq!(sum("mem_rows"), 2);
            assert!(sum("mem_batches") > 0);
            assert!(
                reported
                    .iter()
                    .any(|p| p["metrics"]["mem_scan_cost"].is_string())
            );
        }
        assert_eq!(stage != 0, sum("num_sst_rows") > 0);
    }
    assert_eq!(pool.reserved(), 0);
    engine.stop().await.unwrap();
}

#[rstest::rstest]
#[case::open(false)]
#[case::stream(true)]
#[tokio::test]
async fn narthex_samples_require_a_readable_series_index(#[case] stream_failure: bool) {
    use crate::test_util::{sparse_metric_create_request, sparse_metric_put};

    use object_store::layers::mock::{self, MockLayerBuilder, oio};
    struct FailingReader {
        inner: mock::Reader,
        catalog_start: Option<u64>,
    }
    impl FailingReader {
        fn fails(&self, range: mock::BytesRange) -> bool {
            self.catalog_start
                .is_none_or(|start| range.offset() != 0 && range.offset() < start)
        }
    }
    impl mock::Read for FailingReader {
        async fn read(
            &self,
            range: mock::BytesRange,
        ) -> object_store::Result<(mock::RpRead, object_store::Buffer)> {
            if self.fails(range) {
                return Err(injected_failure());
            }
            self.inner.read(range).await
        }

        async fn open(
            &self,
            range: mock::BytesRange,
        ) -> object_store::Result<(mock::RpRead, Box<dyn oio::ReadStreamDyn>)> {
            if self.fails(range) {
                return Err(injected_failure());
            }
            self.inner.open(range).await
        }
    }

    fn injected_failure() -> mock::Error {
        mock::Error::new(
            mock::ErrorKind::Unexpected,
            "injected series manifest read failure",
        )
    }

    let failed_path = Arc::new(Mutex::new(String::new()));
    let observed = failed_path.clone();
    let catalog_start = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let observed_start = catalog_start.clone();
    let failures = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counter = failures.clone();
    let layer = MockLayerBuilder::default()
        .reader_factory(Arc::new(move |path, _, inner| {
            if path.trim_start_matches('/') == observed.lock().unwrap().trim_start_matches('/') {
                counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                Box::new(FailingReader {
                    inner,
                    catalog_start: stream_failure
                        .then(|| observed_start.load(std::sync::atomic::Ordering::Relaxed)),
                })
            } else {
                inner
            }
        }))
        .build()
        .unwrap();
    let mut env = TestEnv::new().await.with_mock_layer(layer);
    let engine = env
        .create_engine(MitoConfig {
            sst_meta_cache_size: common_base::readable_size::ReadableSize(0),
            ..Default::default()
        })
        .await;
    let id = store_api::storage::RegionId::new(1024, 0);
    engine
        .handle_request(
            id,
            RegionRequest::Create(sparse_metric_create_request("narthex")),
        )
        .await
        .unwrap();
    let region = engine.get_region(id).unwrap();
    for label in ["east", "west"] {
        let key = new_sparse_primary_key(&[label], &region.metadata(), 42, 7);
        engine
            .handle_request(id, sparse_metric_put(key, 1000, Some(1.0)))
            .await
            .unwrap();
        flush_region(&engine, id, None).await;
    }
    let version = region.version();
    let index = version.ssts.series_indexes().values().next().unwrap();
    let dir = region.access_layer.build_region_dir(id);
    let (path, size) = index
        .meta_ref()
        .narthex_objects(&dir)
        .unwrap()
        .pop()
        .unwrap();
    let crate::sst::file::FileFormat::NarthexSeriesIndex(meta) = &index.meta_ref().format else {
        panic!("expected series index");
    };
    catalog_start.store(
        size - meta.catalog_tail_size,
        std::sync::atomic::Ordering::Relaxed,
    );
    *failed_path.lock().unwrap() = path;
    let error = match engine.scan_to_stream(id, ScanRequest::default()).await {
        Err(error) => format!("{error:?}"),
        Ok(stream) => {
            let error = common_recordbatch::RecordBatches::try_collect(stream)
                .await
                .expect_err("index errors must reach the scan");
            format!("{error:?}")
        }
    };
    assert!(
        error.contains("injected series manifest read failure"),
        "{error}"
    );
    assert!(failures.load(std::sync::atomic::Ordering::Relaxed) > 0);
    engine.stop().await.unwrap();
}

#[rstest::rstest]
#[case::ordinary(1, true)]
#[case::large(2 * 1024 * 1024, false)]
#[case::large_minus_one(2 * 1024 * 1024 - 1, true)]
#[tokio::test]
async fn explicit_ipc_pages_keep_label_rows(#[case] tag_length: usize, #[case] expect_pages: bool) {
    use datafusion::execution::memory_pool::GreedyMemoryPool;

    let (_env, engine, region) = authoritative_fixture("last_row").await;
    let tag_1 = "a".repeat(tag_length);
    write_with_tags(&engine, &region, 1, 1000, Some(1.0), &["a", &tag_1]).await;
    write_with_tags(&engine, &region, 1, 2000, Some(2.0), &["a", &tag_1]).await;
    write_with_tags(&engine, &region, 2, 1000, Some(3.0), &["a", ""]).await;
    write_with_tags(&engine, &region, 2, 2000, Some(4.0), &["a", ""]).await;
    write_with_tags(&engine, &region, 3, 1000, Some(5.0), &["a"]).await;
    write_with_tags(&engine, &region, 3, 2000, Some(6.0), &["a"]).await;
    flush_region(&engine, region.region_id, None).await;
    build(&engine, &region).await;

    for (dictionary, pool, expect_pages) in [
        (true, QueryScanContext::default().memory_pool, expect_pages),
        (
            true,
            Arc::new(GreedyMemoryPool::new(32 * 1024 * 1024)),
            false,
        ),
        (false, QueryScanContext::default().memory_pool, false),
    ] {
        let projection = (0..region.metadata().column_metadatas.len()).collect::<Vec<_>>();
        let mut input = scan_input(&region, projection.clone());
        if dictionary {
            input.mapper = Arc::new(
                FlatProjectionMapper::new(&region.metadata(), projection)
                    .unwrap()
                    .with_pk_dictionary_encoding(),
            );
        }
        let scan = SeriesScan::new(input);
        let prepare_set = ExecutionPlanMetricsSet::new();
        let prepare_metrics = crate::read::series_scan::new_partition_metrics(
            &scan.stream_ctx,
            true,
            &prepare_set,
            0,
            &scan.metrics_list,
        );
        let ranges = scan
            .properties()
            .partitions
            .iter()
            .flatten()
            .copied()
            .collect::<Vec<_>>();
        let source = scan
            .prepared
            .prepare_batches(
                scan.stream_ctx.clone(),
                ranges,
                prepare_metrics,
                pool.clone(),
            )
            .await
            .unwrap();
        let batches = source
            .read_batches(0..source.num_series())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        drop(source);
        let reported = verbose_metrics(&scan);
        let counts = &reported[0]["metrics"]["narthex_metrics"]["counts"];
        assert!(counts["batches"].as_u64().unwrap() > 0);
        let pages = counts["ipc_flat_batches"].as_u64().unwrap_or_default();
        assert_eq!(expect_pages, pages > 0);
        let schema = batches.first().expect("rows").schema();
        assert_eq!(
            schema.field_with_name("tag_1").unwrap().data_type(),
            &DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8))
        );
        let mut rows = Vec::new();
        for batch in batches {
            let tsid = batch
                .column_by_name(DATA_SCHEMA_TSID_COLUMN_NAME)
                .unwrap()
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap();
            let time = batch
                .column_by_name("ts")
                .unwrap()
                .as_any()
                .downcast_ref::<datatypes::arrow::array::TimestampMillisecondArray>()
                .unwrap();
            let value = batch
                .column_by_name("field_0")
                .unwrap()
                .as_any()
                .downcast_ref::<datatypes::arrow::array::Float64Array>()
                .unwrap();
            let tag_0 = batch.column_by_name("tag_0").unwrap();
            let tag_1 = batch.column_by_name("tag_1").unwrap();
            for row in 0..batch.num_rows() {
                rows.push((
                    tsid.value(row),
                    time.value(row),
                    value.value(row),
                    string_array_value_at_index(tag_0, row).map(str::to_owned),
                    tag_1.is_null(row),
                    string_array_value_at_index(tag_1, row).map(str::to_owned),
                ));
            }
        }
        let expected = vec![
            (
                1,
                1000,
                1.0,
                Some("a".to_string()),
                false,
                Some(tag_1.clone()),
            ),
            (
                1,
                2000,
                2.0,
                Some("a".to_string()),
                false,
                Some(tag_1.clone()),
            ),
            (
                2,
                1000,
                3.0,
                Some("a".to_string()),
                false,
                Some(String::new()),
            ),
            (
                2,
                2000,
                4.0,
                Some("a".to_string()),
                false,
                Some(String::new()),
            ),
            (3, 1000, 5.0, Some("a".to_string()), true, None),
            (3, 2000, 6.0, Some("a".to_string()), true, None),
        ];
        assert!(rows == expected);
        drop(scan);
        assert_eq!(0, pool.reserved());
    }
    engine.stop().await.unwrap();
}

async fn authoritative_fixture(merge_mode: &str) -> (TestEnv, MitoEngine, MitoRegionRef) {
    let mut env = TestEnv::with_prefix("narthex-review").await;
    let engine = env
        .create_engine(MitoConfig {
            schedule_compaction_after_edit: false,
            min_compaction_interval: Duration::from_secs(3600),
            ..Default::default()
        })
        .await;
    let mut metadata = sst_region_metadata_with_encoding(PrimaryKeyEncoding::Sparse);
    metadata
        .column_metadatas
        .iter_mut()
        .find(|c| c.column_id == 2)
        .unwrap()
        .column_schema
        .data_type = ConcreteDataType::float64_datatype();
    let mut create = crate::test_util::CreateRequestBuilder::new()
        .insert_option("primary_key_encoding", "sparse")
        .insert_option("sst_format", "narthex")
        .insert_option("merge_mode", merge_mode)
        .build();
    create.column_metadatas = metadata.column_metadatas;
    create.primary_key = metadata.primary_key;
    let id = store_api::storage::RegionId::new(43, 0);
    engine
        .handle_request(id, RegionRequest::Create(create))
        .await
        .unwrap();
    let region = engine.get_region(id).unwrap();
    (env, engine, region)
}

fn before_first_minute() -> partition::expr::PartitionExpr {
    partition::expr::col("ts").lt(Value::Timestamp(common_time::Timestamp::new_millisecond(
        60_000,
    )))
}

/// Queries can resolve tags from the series index. Sample compaction can only
/// reapply rules on IDs and sample columns to an inherited file.
#[rstest::rstest]
#[case::time(before_first_minute(), 1, false)]
#[case::tag(partition::expr::col("tag_0").eq(Value::from("a")), 2, true)]
#[case::tag_and_time(partition::expr::col("tag_0").eq(Value::from("a")).and(before_first_minute()), 1, true)]
#[case::tsid_and_time(
    partition::expr::col(DATA_SCHEMA_TSID_COLUMN_NAME).eq(Value::UInt64(7)).and(before_first_minute()), 1, false)]
#[case::table_id_and_time(
    partition::expr::col(DATA_SCHEMA_TABLE_ID_COLUMN_NAME).eq(Value::UInt32(10)).and(before_first_minute()), 1, false)]
#[tokio::test]
async fn authoritative_partition_filters_inherited_samples(
    #[case] rule: partition::expr::PartitionExpr,
    #[case] expected_rows: usize,
    #[case] needs_labels: bool,
) {
    let (_env, engine, region) = authoritative_fixture("last_row").await;
    for timestamp in [1000, 61_000] {
        write(&engine, &region, 7, timestamp, Some(7.0)).await;
    }
    write_with_tags(&engine, &region, 8, 62_000, Some(8.0), &["b", "x"]).await;
    flush_region(&engine, region.region_id, None).await;

    // Simulate repartition after flush. The file must retain its old scope.
    let mut metadata = region.metadata().as_ref().clone();
    metadata.partition_expr = Some(rule.as_json_str().unwrap());
    region.version_control.alter_metadata(Arc::new(metadata));

    let stream = engine
        .scan_to_stream(region.region_id, ScanRequest::default())
        .await
        .unwrap();
    let batches = common_recordbatch::RecordBatches::try_collect(stream)
        .await
        .unwrap();
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        expected_rows
    );

    let before = region.version();
    let result = engine
        .handle_request(
            region.region_id,
            RegionRequest::Compact(store_api::region_request::RegionCompactRequest {
                options: api::v1::region::compact_request::Options::StrictWindow(
                    api::v1::region::StrictWindow { window_seconds: 60 },
                ),
                parallelism: None,
                time_range: None,
            }),
        )
        .await;
    if needs_labels {
        let err = result.unwrap_err();
        assert!(
            format!("{err:?}").contains("missing partition tag"),
            "{err:?}"
        );
        let files = |version: &crate::region::version::Version| {
            version
                .ssts
                .levels()
                .iter()
                .flat_map(|level| level.files())
                .map(|f| f.file_id())
                .collect::<Vec<_>>()
        };
        assert_eq!(files(&before), files(&region.version()));
        engine.stop().await.unwrap();
        return;
    }
    result.unwrap();
    let version = region.version();
    let rows = version
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files.values())
        .map(|file| {
            assert_eq!(file.meta_ref().partition_expr.as_deref(), Some(&rule));
            file.meta_ref().num_rows
        })
        .sum::<u64>();
    assert_eq!(rows, expected_rows as u64);
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn authoritative_strict_windows_preserve_rows() {
    let (_env, engine, region) = authoritative_fixture("last_row").await;
    for timestamp in [1000, 59_999, 60_000, 61_000] {
        write(&engine, &region, 7, timestamp, Some(7.0)).await;
    }
    flush_region(&engine, region.region_id, None).await;
    use store_api::region_request::{AlterKind, ModifyColumnType, RegionAlterRequest};
    engine
        .handle_request(
            region.region_id,
            RegionRequest::Alter(RegionAlterRequest {
                kind: AlterKind::ModifyColumnTypes {
                    columns: vec![ModifyColumnType {
                        column_name: "ts".into(),
                        target_type: ConcreteDataType::timestamp_microsecond_datatype(),
                    }],
                },
            }),
        )
        .await
        .unwrap();

    let ts = |value| {
        lit(datafusion_common::ScalarValue::TimestampMicrosecond(
            Some(value),
            None,
        ))
    };
    for (start, expected) in [(1_000_000, 1), (1_000_001, 0)] {
        let stream = engine
            .scan_to_stream(
                region.region_id,
                ScanRequest {
                    filters: vec![col("ts").gt_eq(ts(start)), col("ts").lt(ts(start + 1))],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let batches = common_recordbatch::RecordBatches::try_collect(stream)
            .await
            .unwrap();
        assert_eq!(
            batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
            expected
        );
    }
    engine
        .handle_request(
            region.region_id,
            RegionRequest::Compact(store_api::region_request::RegionCompactRequest {
                options: api::v1::region::compact_request::Options::StrictWindow(
                    api::v1::region::StrictWindow { window_seconds: 60 },
                ),
                parallelism: None,
                time_range: None,
            }),
        )
        .await
        .unwrap();
    let version = region.version();
    let files: Vec<_> = version
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files.values())
        .collect();
    assert_eq!(files.len(), 2);
    assert_eq!(
        files
            .iter()
            .map(|file| file.meta_ref().num_rows)
            .sum::<u64>(),
        4
    );
    let mut windows = files
        .iter()
        .map(|file| {
            let (start, end) = file.meta_ref().time_range;
            (start, end, file.meta_ref().num_rows)
        })
        .collect::<Vec<_>>();
    windows.sort_unstable();
    use common_time::Timestamp;
    assert_eq!(
        windows,
        vec![
            (
                Timestamp::new_millisecond(1000),
                Timestamp::new_millisecond(59_999),
                2
            ),
            (
                Timestamp::new_millisecond(60_000),
                Timestamp::new_millisecond(61_000),
                2
            ),
        ]
    );
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn authoritative_compaction_and_raw_reads_use_last_non_null() {
    let (_env, engine, region) = authoritative_fixture("last_non_null").await;
    use mito_codec::row_converter::{PrimaryKeyCodec, SparsePrimaryKeyCodec};
    use store_api::storage::consts::ReservedColumnId;
    let mut key = Vec::new();
    SparsePrimaryKeyCodec::schemaless()
        .encode_values(
            &[
                (
                    ReservedColumnId::table_id(),
                    datatypes::value::Value::UInt32(10),
                ),
                (ReservedColumnId::tsid(), datatypes::value::Value::UInt64(7)),
                (0, datatypes::value::Value::from("a")),
            ],
            &mut key,
        )
        .unwrap();
    write_primary_key(&engine, &region, key.clone(), 1000, Some(7.0)).await;
    flush_region(&engine, region.region_id, None).await;
    engine
        .handle_request(
            region.region_id,
            crate::test_util::sparse_metric_put(key, 1000, None),
        )
        .await
        .unwrap();
    flush_region(&engine, region.region_id, None).await;
    let scan = engine
        .handle_query(
            region.region_id,
            ScanRequest {
                distribution: Some(TimeSeriesDistribution::PerSeries),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let source = scan
        .prepare_series(
            &QueryScanContext::default(),
            &ExecutionPlanMetricsSet::new(),
            &labels(scan.metadata()),
        )
        .await
        .unwrap()
        .unwrap();
    let chunks = source
        .read_series(0..source.num_series())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(samples(&chunks), vec![(1000, 7.0)]);
    let version = region.version();
    let inputs: Vec<_> = version
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files.values().cloned())
        .collect();
    let mut source = crate::compaction::CompactionSstReaderBuilder {
        #[cfg(feature = "enterprise")]
        remote_read: None,
        metadata: region.metadata(),
        sst_layer: region.access_layer.clone(),
        cache: engine.cache_manager(),
        inputs: &inputs,
        append_mode: false,
        narthex_format: true,
        filter_deleted: false,
        time_range: None,
        merge_mode: crate::region::options::MergeMode::LastNonNull,
        read_parallelism: 1,
        ignore_file_not_found: false,
    }
    .build_flat_sst_reader()
    .await
    .unwrap();
    let batch = source.next_batch().await.unwrap().unwrap();
    let values = batch
        .column_by_name("field_0")
        .unwrap()
        .as_any()
        .downcast_ref::<datatypes::arrow::array::Float64Array>()
        .unwrap();
    assert_eq!(values.len(), 1);
    assert_eq!(values.value(0), 7.0);
    assert!(source.next_batch().await.unwrap().is_none());
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn authoritative_compaction_opener_uses_persisted_format() {
    use crate::compaction::compactor::{CompactionRegionOpener, OpenCompactionRegionRequest};
    let (env, engine, region) = authoritative_fixture("last_row").await;
    write(&engine, &region, 7, 1000, Some(7.0)).await;
    flush_region(&engine, region.region_id, None).await;
    let mut config = MitoConfig::default();
    config.index.aux_path = env
        .data_home()
        .join("remote-compaction")
        .display()
        .to_string();
    let opener = CompactionRegionOpener::new(config, env.get_object_store_manager().unwrap())
        .await
        .unwrap();
    for format in [
        None,
        Some(crate::sst::FormatType::Narthex),
        Some(crate::sst::FormatType::Flat),
    ] {
        let request = OpenCompactionRegionRequest {
            region_id: region.region_id,
            table_dir: region.table_dir().to_string(),
            path_type: region.path_type(),
            region_options: crate::region::options::RegionOptions {
                sst_format: format,
                ..Default::default()
            },
            max_parallelism: 1,
            plugins: common_base::Plugins::new(),
        };
        let opened = opener
            .open(
                &request,
                either::Either::Left(common_time::TimeToLive::default()),
            )
            .await
            .unwrap();
        assert_eq!(
            opened.region_options.sst_format,
            Some(crate::sst::FormatType::Narthex)
        );
        opened.stop_purger_scheduler().await.unwrap();
    }
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn authoritative_copy_failure_cleans_only_planned_objects() {
    use crate::region::{FileDescriptor, RegionFileCopier};
    let (_env, engine, region) = authoritative_fixture("last_row").await;
    let store = region.access_layer.object_store();
    store.write("copy/source", "payload").await.unwrap();
    store
        .write("copy/target/existing", "payload")
        .await
        .unwrap();
    let descriptor = |source: &str, target: &str| FileDescriptor::NarthexObject {
        source: source.into(),
        target: target.into(),
        size: 7,
    };
    let copier = RegionFileCopier::new(region.access_layer.clone());
    assert!(
        copier
            .copy_files(
                store_api::storage::RegionId::new(43, 1),
                region.region_id,
                vec![
                    descriptor("copy/source", "copy/target/new"),
                    descriptor("copy/missing", "copy/target/failing")
                ],
                1,
            )
            .await
            .is_err()
    );
    assert_eq!(
        store
            .read("copy/target/existing")
            .await
            .unwrap()
            .to_bytes()
            .as_ref(),
        b"payload"
    );
    assert!(!store.exists("copy/target/new").await.unwrap());
    engine.stop().await.unwrap();
}

#[rstest::rstest]
#[case::newer_put(false)]
#[case::newer_delete(true)]
#[tokio::test]
async fn authoritative_copy_preserves_source_order(#[case] delete: bool) {
    let (_env, engine, source) = authoritative_fixture("last_row").await;
    write(&engine, &source, 7, 1000, Some(7.0)).await;
    flush_region(&engine, source.region_id, None).await;
    write(
        &engine,
        &source,
        7,
        1000,
        if delete { None } else { Some(9.0) },
    )
    .await;
    flush_region(&engine, source.region_id, None).await;
    let metadata = source.metadata();
    let mut create = crate::test_util::CreateRequestBuilder::new()
        .table_dir(source.table_dir())
        .insert_option("primary_key_encoding", "sparse")
        .insert_option("sst_format", "narthex")
        .build();
    create.column_metadatas = metadata.column_metadatas.clone();
    create.primary_key = metadata.primary_key.clone();
    let target = store_api::storage::RegionId::new(43, 1);
    engine
        .handle_request(target, RegionRequest::Create(create.clone()))
        .await
        .unwrap();
    engine
        .copy_region_from(
            target,
            store_api::region_engine::MitoCopyRegionFromRequest {
                source_region_id: source.region_id,
                parallelism: 2,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        engine
            .get_region(target)
            .unwrap()
            .version_control
            .committed_sequence(),
        2
    );
    for reopen in [false, true] {
        if reopen {
            crate::test_util::reopen_region(
                &engine,
                target,
                create.table_dir.clone(),
                true,
                create.options.clone(),
            )
            .await;
        }
        let scan = engine
            .handle_query(
                target,
                ScanRequest {
                    distribution: Some(TimeSeriesDistribution::PerSeries),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let values = all_raw_samples(
            scan.as_ref(),
            &QueryScanContext::default(),
            &ExecutionPlanMetricsSet::new(),
            &labels(scan.metadata()),
            SeriesOrdering::KeyThenTime,
        )
        .await;
        assert_eq!(values, if delete { vec![] } else { vec![(1000, 9.0)] });
        assert!(
            engine
                .handle_query(
                    target,
                    ScanRequest {
                        exact_sequence_range: true,
                        memtable_min_sequence: Some(0),
                        memtable_max_sequence: Some(1),
                        ..Default::default()
                    }
                )
                .await
                .is_err()
        );
    }
    engine.stop().await.unwrap();
}

/// Creates an empty sparse Narthex region over the fixture schema.
///
/// Reserving the internal id columns is what lets a test hold two distinct series under one table
/// id; the memtable stays implicit because sparse encoding already selects the bulk memtable that
/// the Narthex readers understand.
async fn narthex_region(
    name: &str,
    region_id: store_api::storage::RegionId,
    append: bool,
) -> (TestEnv, MitoEngine, MitoRegionRef) {
    let mut env = TestEnv::with_prefix(name).await;
    let engine = env
        .create_engine(MitoConfig {
            // Flushes and edits are asserted right away, so no background work may race them.
            schedule_compaction_after_edit: false,
            min_compaction_interval: Duration::from_secs(3600),
            ..Default::default()
        })
        .await;
    let mut metadata = sst_region_metadata_with_encoding(PrimaryKeyEncoding::Sparse);
    metadata
        .column_metadatas
        .iter_mut()
        .find(|column| column.column_id == 2)
        .unwrap()
        .column_schema
        .data_type = ConcreteDataType::float64_datatype();
    let mut create = crate::test_util::CreateRequestBuilder::new()
        .insert_option("primary_key_encoding", "sparse")
        .insert_option("sst_format", "narthex")
        .insert_option("append_mode", if append { "true" } else { "false" })
        .build();
    create.column_metadatas = metadata.column_metadatas;
    create.primary_key = metadata.primary_key;
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    (env, engine, region)
}

/// Reads every series of `region_id` through the bound-label prepared path and returns the chunks
/// in the order the stream yields them.
async fn prepared_raw_chunks(
    engine: &MitoEngine,
    region_id: store_api::storage::RegionId,
) -> Vec<RawSeriesChunk> {
    let scan = engine
        .handle_query(
            region_id,
            ScanRequest {
                distribution: Some(TimeSeriesDistribution::PerSeries),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let binding = labels(scan.metadata());
    let prepared = scan
        .prepare_series(
            &QueryScanContext::default(),
            &ExecutionPlanMetricsSet::new(),
            &binding,
        )
        .await
        .unwrap()
        .expect("Narthex reads prepare without sidecars");
    prepared
        .read_series(0..prepared.num_series())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
}

/// Flattens chunks into `(identity bytes, timestamp, value)` rows in stream order.
fn keyed_rows(chunks: &[RawSeriesChunk]) -> Vec<(Vec<u8>, i64, f64)> {
    chunks
        .iter()
        .flat_map(|chunk| {
            (0..chunk.time.len()).map(move |i| {
                let SampleRef::Float(value) = chunk.fields.get(0).unwrap().sample(i) else {
                    panic!("expected float");
                };
                (id_bytes(chunk), chunk.time.timestamp(i).unwrap(), value)
            })
        })
        .collect()
}

/// Prepared Narthex raw reads must close every series exactly once, and at its last chunk.
///
/// A regression that places the flag where the key changes but on the chunk that *opens* the next
/// series, or that closes a series at every batch boundary, still passes a samples-only assertion:
/// the values are untouched, only finality moves. The fixture therefore splits one series across
/// chunks, which is what makes a misplaced flag observable, and puts the second series' rows in the
/// same final part as the first series' last row, so the last chunk of the stream is not the only
/// one that can be right by accident.
#[tokio::test]
async fn narthex_prepared_raw_closes_each_series_at_its_last_chunk() {
    let (_env, engine, region) = narthex_region(
        "narthex-finality",
        store_api::storage::RegionId::new(91, 0),
        false,
    )
    .await;
    write(&engine, &region, 7, 1000, Some(1.0)).await;
    write(&engine, &region, 7, 2000, Some(2.0)).await;
    flush_region(&engine, region.region_id, None).await;
    // Force a chunk boundary even when the raw merge coalesces the two SSTs.
    let key = new_sparse_primary_key(&["a", "x"], &region.metadata(), 10, 7);
    let RegionRequest::Put(mut put) = crate::test_util::sparse_metric_put(key, 3000, Some(3.0))
    else {
        unreachable!();
    };
    let template = put.rows.rows.pop().unwrap();
    put.rows.rows.extend(
        (0..crate::sst::parquet::DEFAULT_READ_BATCH_SIZE).map(|index| {
            let mut row = template.clone();
            row.values[1].value_data =
                Some(ValueData::TimestampMillisecondValue(3000 + index as i64));
            row
        }),
    );
    engine
        .handle_request(region.region_id, RegionRequest::Put(put))
        .await
        .unwrap();
    write_with_tags(&engine, &region, 8, 2500, Some(5.0), &["b", "x"]).await;
    write_with_tags(&engine, &region, 8, 3500, Some(6.0), &["b", "x"]).await;
    flush_region(&engine, region.region_id, None).await;

    let chunks = prepared_raw_chunks(&engine, region.region_id).await;
    let mut series = BTreeMap::<Vec<u8>, Vec<usize>>::new();
    for (index, chunk) in chunks.iter().enumerate() {
        series.entry(id_bytes(chunk)).or_default().push(index);
    }
    assert_eq!(2, series.len(), "two series are written");
    assert!(
        chunks.len() > series.len(),
        "the fixture must split a series across chunks, otherwise a misplaced flag is invisible: \
         {} chunks for {} series",
        chunks.len(),
        series.len()
    );
    for (key, positions) in &series {
        let closed: Vec<usize> = positions
            .iter()
            .copied()
            .filter(|index| chunks[*index].is_last)
            .collect();
        assert_eq!(
            vec![*positions.last().unwrap()],
            closed,
            "the series of {} bytes occupying chunks {:?} must be closed once, by its last chunk",
            key.len(),
            positions
        );
    }
    assert_eq!(
        series.len(),
        chunks.iter().filter(|chunk| chunk.is_last).count(),
        "each series contributes exactly one final chunk"
    );
    engine.stop().await.unwrap();
}

/// Prepared Narthex raw reads must keep `(key, time)` increasing across parts.
///
/// PromQL's merge rejects any run that does not move forward ("merge input runs are not
/// increasing"), yet nothing proved a Narthex prepared read keeps that promise: the timestamp
/// `1500` is written to two SSTs and a reader that concatenates parts instead of merging them
/// emits it again after `2000`.
#[tokio::test]
async fn narthex_prepared_raw_orders_same_timestamp_across_parts() {
    let (_env, engine, region) = narthex_region(
        "narthex-order",
        store_api::storage::RegionId::new(92, 0),
        false,
    )
    .await;
    write(&engine, &region, 7, 1000, Some(1.0)).await;
    write(&engine, &region, 7, 1500, Some(1.5)).await;
    write(&engine, &region, 7, 2000, Some(2.0)).await;
    write_with_tags(&engine, &region, 8, 1000, Some(8.0), &["b", "x"]).await;
    flush_region(&engine, region.region_id, None).await;
    // `1500` exists in both parts, and the remaining rows sort before the first part's tail.
    write(&engine, &region, 7, 1500, Some(9.0)).await;
    write(&engine, &region, 7, 2500, Some(2.5)).await;
    write(&engine, &region, 7, 3000, Some(3.0)).await;
    write_with_tags(&engine, &region, 8, 1500, Some(8.5), &["b", "x"]).await;
    flush_region(&engine, region.region_id, None).await;

    let rows = keyed_rows(&prepared_raw_chunks(&engine, region.region_id).await);
    for pair in rows.windows(2) {
        let ((previous_key, previous_time, _), (key, time, _)) = (&pair[0], &pair[1]);
        assert!(
            previous_key < key || (previous_key == key && previous_time < time),
            "prepared Narthex raw rows must increase by key and then by time: {} bytes at {} \
             followed by {} bytes at {}",
            previous_key.len(),
            previous_time,
            key.len(),
            time
        );
    }
    // The duplicate keeps the newest write, which is what a single increasing run requires.
    assert_eq!(
        vec![
            (1000, 1.0),
            (1500, 9.0),
            (2000, 2.0),
            (2500, 2.5),
            (3000, 3.0),
            (1000, 8.0),
            (1500, 8.5),
        ],
        rows.iter()
            .map(|(_, time, value)| (*time, *value))
            .collect::<Vec<_>>()
    );
    engine.stop().await.unwrap();
}

/// Append-mode Narthex raw reads must keep one row per `(key, timestamp)`, with the newest write.
///
/// Append mode skips deduplication in the merge reader and relies on the raw path to deduplicate
/// again; a regression there reports both the flushed `1.0` and the in-memory `2.0`, which no
/// samples-only assertion over a single write can see.
#[tokio::test]
async fn narthex_appended_raw_read_keeps_the_last_write_across_memtable() {
    let (_env, engine, region) = narthex_region(
        "narthex-append-dedup",
        store_api::storage::RegionId::new(93, 0),
        true,
    )
    .await;
    write(&engine, &region, 7, 1000, Some(1.0)).await;
    write_with_tags(&engine, &region, 8, 1000, Some(1.0), &["b", "x"]).await;
    flush_region(&engine, region.region_id, None).await;
    // Neither row is flushed: the newer writes stay in the memtable, so deduplication has to
    // look across the memory and persisted sources.
    write(&engine, &region, 7, 1000, Some(2.0)).await;
    write_with_tags(&engine, &region, 8, 1000, Some(2.0), &["b", "x"]).await;

    let rows = keyed_rows(&prepared_raw_chunks(&engine, region.region_id).await);
    assert_eq!(
        2,
        rows.len(),
        "one row per series and timestamp, not one per write: {:?}",
        rows.iter()
            .map(|(_, time, value)| (*time, *value))
            .collect::<Vec<_>>()
    );
    assert_ne!(
        rows[0].0, rows[1].0,
        "the two retained rows belong to distinct series"
    );
    for (key, time, value) in &rows {
        assert_eq!(
            1000,
            *time,
            "the series of {} bytes lost its timestamp",
            key.len()
        );
        assert_eq!(
            2.0,
            *value,
            "the newest write must win for the series of {} bytes",
            key.len()
        );
    }
    engine.stop().await.unwrap();
}

/// A tag value constant over the block reads back on every row, and an absent value is null on
/// every row: a valid key pointing at a null dictionary entry would decode the same `None`, so
/// only the physical-null check separates the two shapes.
#[test]
fn constant_tag_array_holds_one_value_per_row() {
    let dictionary = DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8));
    for value in [Some("dc01"), None] {
        let built = constant_tag_array(value, 3, &dictionary).unwrap();
        assert_eq!(built.data_type(), &dictionary);
        assert_eq!(built.len(), 3);
        for row in 0..3 {
            assert_eq!(string_array_value_at_index(&built, row), value, "row {row}");
            assert_eq!(built.is_null(row), value.is_none(), "row {row}");
        }
    }
    // A non-dictionary tag keeps the plain string array, which the caller then casts.
    assert_eq!(
        constant_tag_array(Some("a"), 2, &DataType::Utf8)
            .unwrap()
            .data_type(),
        &DataType::Utf8
    );
}

fn candidate_key(tsid: u64) -> MetricSeriesId {
    MetricSeriesId { table_id: 1, tsid }
}

/// Feeds readers the way `prepare_inner` does and returns the candidate TSIDs.
fn collect_candidates(readers: &[Vec<u64>]) -> Vec<u64> {
    let pool: Arc<dyn MemoryPool> =
        Arc::new(datafusion::execution::memory_pool::UnboundedMemoryPool::default());
    let reservation = MemoryConsumer::new("test").register(&pool);
    let mut runs = candidates::CandidateRuns::default();
    for reader in readers {
        runs.finish_run(&reservation).unwrap();
        for &tsid in reader {
            let key = candidate_key(tsid);
            if !runs.contains(key) {
                runs.push(tsid_candidate(tsid), &reservation).unwrap();
            }
        }
    }
    let candidates = runs.into_sorted(&reservation).unwrap();
    // The reservation holds exactly the survivors and the slots of the returned vector.
    assert_eq!(candidates.capacity(), candidates.len());
    assert_eq!(
        reservation.size(),
        candidates.iter().map(Candidate::heap_bytes).sum::<usize>()
            + candidates.capacity() * size_of::<Candidate>()
    );
    candidates.into_iter().map(|c| c.key.tsid).collect()
}

#[test]
fn candidate_runs_handle_unsorted_and_repeated_input() {
    // In the second reader 3 moves every cursor past 2 before 2 is looked up.
    assert_eq!(collect_candidates(&[vec![2, 4], vec![3, 2]]), [2, 3, 4]);
    // An unsorted reader repeating its own fresh key keeps one copy.
    assert_eq!(
        collect_candidates(&[vec![2, 4], vec![5, 3, 5, 3], vec![1]]),
        [1, 2, 3, 4, 5]
    );
    assert_eq!(
        collect_candidates(&[vec![1, 1, 2, 2], vec![2, 2, 3]]),
        [1, 2, 3]
    );
}

fn tsid_candidate(tsid: u64) -> Candidate {
    Candidate {
        key: candidate_key(tsid),
        tags: HashMap::new(),
        metric: None,
    }
}

#[test]
fn candidate_runs_charge_growth_before_allocating() {
    use datafusion::execution::memory_pool::GreedyMemoryPool;

    const SLOT: usize = size_of::<Candidate>();
    let heap = tsid_candidate(0).heap_bytes();
    // Room for 16 candidates and their 16 slots, plus one more candidate's heap bytes but
    // not the 16 slots its push would add.
    let limit = 16 * (heap + SLOT) + heap + 15 * SLOT;
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(limit));
    let reservation = MemoryConsumer::new("test").register(&pool);
    let mut runs = candidates::CandidateRuns::default();
    for tsid in 0..16 {
        runs.push(tsid_candidate(tsid), &reservation).unwrap();
    }
    assert!(runs.push(tsid_candidate(16), &reservation).is_err());
    assert!(pool.reserved() <= limit);

    // Two runs of 16 merge into a 32-slot buffer that does not fit either.
    let limit = 32 * (heap + SLOT) + 31 * SLOT;
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(limit));
    let reservation = MemoryConsumer::new("test").register(&pool);
    let mut runs = candidates::CandidateRuns::default();
    for reader in [0..16, 16..32] {
        runs.finish_run(&reservation).unwrap();
        for tsid in reader {
            runs.push(tsid_candidate(tsid), &reservation).unwrap();
        }
    }
    assert!(runs.finish_run(&reservation).is_err());
    assert!(pool.reserved() <= limit);
}

#[test]
fn candidate_runs_match_a_set_across_many_readers() {
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut next = |bound: u64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state % bound
    };
    for round in 0..50 {
        let readers: Vec<Vec<u64>> = (0..1 + next(70))
            .map(|_| {
                let mut keys: Vec<u64> = (0..next(60)).map(|_| next(300)).collect();
                if next(4) != 0 {
                    keys.sort_unstable();
                }
                keys
            })
            .collect();
        let expected: Vec<u64> = readers
            .iter()
            .flatten()
            .copied()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        assert_eq!(collect_candidates(&readers), expected, "round {round}");
    }
}

type SeriesFacts = (
    Option<String>,
    Vec<datatypes::series::Label>,
    Vec<(i64, f64)>,
);

type SeriesOutputFuture = futures::future::BoxFuture<
    'static,
    std::result::Result<(usize, Vec<RawSeriesChunk>), common_error::ext::BoxedError>,
>;

fn series_facts(chunks: &[RawSeriesChunk]) -> BTreeMap<Vec<u8>, SeriesFacts> {
    let mut facts: BTreeMap<Vec<u8>, SeriesFacts> = BTreeMap::new();
    for chunk in chunks {
        let metric = chunk
            .metric
            .as_ref()
            .expect("raw chunks carry explicit labels");
        let mut samples = Vec::with_capacity(chunk.time.len());
        for index in 0..chunk.time.len() {
            let SampleRef::Float(value) = chunk.fields.get(0).unwrap().sample(index) else {
                panic!("expected float sample");
            };
            samples.push((chunk.time.timestamp(index).unwrap(), value));
        }
        let entry = facts.entry(id_bytes(chunk)).or_insert_with(|| {
            (
                metric.name().map(str::to_owned),
                metric.tags().to_vec(),
                Vec::new(),
            )
        });
        assert_eq!(entry.0.as_deref(), metric.name());
        assert!(entry.1.iter().eq(metric.tags()));
        entry.2.extend(samples);
    }
    for (_, _, samples) in facts.values_mut() {
        samples.sort_by_key(|(time, _)| *time);
    }
    facts
}

async fn wait_for_candidates_released(pool: &CandidateReservationPool) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while pool.current.load(Ordering::Relaxed) != 0 {
            pool.released.notified().await;
        }
    })
    .await
    .expect("candidate reservations must be released");
}

async fn wait_for_labels_released(pool: &CandidateReservationPool) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while pool.label_bytes.load(Ordering::Relaxed) != 0 {
            pool.labels_released.notified().await;
        }
    })
    .await
    .expect("label reservations must be released");
}

fn sum_plan_metric(metrics: &ExecutionPlanMetricsSet, name: &str) -> usize {
    metrics
        .clone_inner()
        .iter()
        .filter(|metric| metric.value().name() == name)
        .map(|metric| metric.value().as_usize())
        .sum()
}

fn plan_metric_count(metrics: &ExecutionPlanMetricsSet, name: &str) -> usize {
    metrics
        .clone_inner()
        .iter()
        .filter(|metric| metric.value().name() == name)
        .count()
}

fn prepare_partition_groups(scanner: &mut dyn RegionScanner, partitions: usize) {
    let ranges = scanner
        .properties()
        .partitions
        .iter()
        .flatten()
        .copied()
        .collect::<Vec<_>>();
    assert!(
        !ranges.is_empty(),
        "the fixture must expose at least one scan range"
    );
    let mut groups = vec![Vec::new(); partitions];
    for (index, range) in ranges.into_iter().enumerate() {
        groups[(partitions - 1 + index) % partitions].push(range);
    }
    scanner
        .prepare(
            PrepareRequest::default()
                .with_ranges(groups)
                .with_target_partitions(partitions),
        )
        .unwrap();
    assert_eq!(partitions, scanner.properties().num_partitions());
}

async fn prepared_narthex_scan(
    engine: &MitoEngine,
    region_id: store_api::storage::RegionId,
    partitions: usize,
) -> (Box<dyn RegionScanner>, RawLabelSource) {
    let mut scan = engine
        .handle_query(
            region_id,
            ScanRequest {
                distribution: Some(TimeSeriesDistribution::PerSeries),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let binding = labels(scan.metadata());
    prepare_partition_groups(&mut *scan, partitions);
    (scan, binding)
}

async fn write_narthex_series(
    engine: &MitoEngine,
    region: &MitoRegionRef,
    series: u64,
    extra: &[u64],
    repeat: Option<(u64, usize)>,
) {
    let metadata = region.metadata();
    let key = new_sparse_primary_key(&["a", "x"], &metadata, 10, 0);
    let RegionRequest::Put(mut put) = crate::test_util::sparse_metric_put(key, 1_000, Some(1.0))
    else {
        unreachable!();
    };
    let template = put.rows.rows[0].clone();
    put.rows.rows.clear();
    put.rows
        .rows
        .reserve(series as usize + extra.len() + repeat.map_or(0, |(_, count)| count));
    for tsid in 0..series {
        let host = format!("host-{tsid:05}");
        let mut row = template.clone();
        row.values[0].value_data = Some(ValueData::BinaryValue(new_sparse_primary_key(
            &[&host, "x"],
            &metadata,
            10,
            tsid,
        )));
        row.values[1].value_data = Some(ValueData::TimestampMillisecondValue(tsid as i64 + 1_000));
        row.values[2].value_data = Some(ValueData::F64Value(tsid as f64 + 1.0));
        put.rows.rows.push(row);
        if let Some(index) = extra.iter().position(|candidate| *candidate == tsid) {
            let mut row = template.clone();
            row.values[0].value_data = Some(ValueData::BinaryValue(new_sparse_primary_key(
                &[&host, "x"],
                &metadata,
                10,
                tsid,
            )));
            row.values[1].value_data =
                Some(ValueData::TimestampMillisecondValue(50_000 + index as i64));
            row.values[2].value_data = Some(ValueData::F64Value(tsid as f64 + 100.0));
            put.rows.rows.push(row);
        }
        if let Some((repeat_tsid, count)) = repeat
            && repeat_tsid == tsid
        {
            for index in 0..count {
                let mut row = template.clone();
                row.values[0].value_data = Some(ValueData::BinaryValue(new_sparse_primary_key(
                    &[&host, "x"],
                    &metadata,
                    10,
                    tsid,
                )));
                row.values[1].value_data =
                    Some(ValueData::TimestampMillisecondValue(20_000 + index as i64));
                row.values[2].value_data =
                    Some(ValueData::F64Value(tsid as f64 + 1_000.0 + index as f64));
                put.rows.rows.push(row);
            }
        }
    }
    engine
        .handle_request(region.region_id, RegionRequest::Put(put))
        .await
        .unwrap();
    flush_region(engine, region.region_id, None).await;
}

async fn reference_series_facts(
    engine: &MitoEngine,
    region_id: store_api::storage::RegionId,
) -> BTreeMap<Vec<u8>, SeriesFacts> {
    let scan = engine
        .handle_query(
            region_id,
            ScanRequest {
                distribution: Some(TimeSeriesDistribution::PerSeries),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let binding = labels(scan.metadata());
    let prepared = scan
        .prepare_series(
            &QueryScanContext::default(),
            &ExecutionPlanMetricsSet::new(),
            &binding,
        )
        .await
        .unwrap()
        .expect("narthex reads prepare without sidecars");
    let chunks = prepared
        .read_series(0..prepared.num_series())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    series_facts(&chunks)
}

#[tokio::test]
async fn narthex_multi_partition_streams_windows_with_one_discovery() {
    use common_error::ext::BoxedError;

    const SERIES: u64 = 20_000;
    const PARTITIONS: usize = 24;
    let (_env, engine, region) = narthex_region(
        "narthex-24-stream",
        store_api::storage::RegionId::new(81, 0),
        false,
    )
    .await;
    write_narthex_series(
        &engine,
        &region,
        SERIES,
        &[4_095, 4_096, 8_191, 8_192],
        None,
    )
    .await;
    assert_eq!(1, region.version().ssts.series_indexes().len());
    let reference = reference_series_facts(&engine, region.region_id).await;
    assert_eq!(SERIES as usize, reference.len());

    let (scan, binding) = prepared_narthex_scan(&engine, region.region_id, PARTITIONS).await;

    let pool = Arc::new(CandidateReservationPool::new());
    let ctx = QueryScanContext {
        explain_verbose: true,
        memory_pool: pool.clone(),
    };
    let metrics = ExecutionPlanMetricsSet::new();
    let mut streams = Vec::with_capacity(PARTITIONS);
    for partition in 0..PARTITIONS {
        streams.push(
            scan.scan_series_partition(&ctx, &metrics, partition, &binding)
                .unwrap()
                .expect("the narthex region streams raw series"),
        );
    }

    let mut first_stream = streams.remove(0);
    let first = tokio::time::timeout(Duration::from_secs(30), first_stream.try_next())
        .await
        .expect("the first chunk must not wait for full discovery")
        .unwrap()
        .expect("the first output partition must yield a chunk");
    assert!(first.metric.is_some());
    let growth_at_first = pool.positive_growth.load(Ordering::Relaxed);
    let peak_at_first = pool.peak.load(Ordering::Relaxed);
    let lower_bound = SERIES as usize * size_of::<Candidate>();
    assert!(growth_at_first > 0);
    assert!(
        peak_at_first < lower_bound,
        "candidate reservation peak at first chunk {peak_at_first} reached the full scan lower bound {lower_bound}"
    );
    assert!(
        growth_at_first < lower_bound,
        "candidate reservation growth at first chunk {growth_at_first} reached the full scan lower bound {lower_bound}"
    );
    assert!(
        plan_metric(&metrics, "narthex_prepare_early_windows") > 0,
        "the first chunk must come from an early window while discovery continues"
    );
    assert!(
        plan_metric(&metrics, "narthex_prepare_first_chunk_ns") > 0,
        "the first chunk must report its arrival time"
    );
    assert_eq!(
        1,
        plan_metric_count(&metrics, "narthex_prepare_window_max_series"),
        "the window maximum must be registered once so partition aggregation keeps a maximum"
    );
    assert_eq!(
        4096,
        plan_metric(&metrics, "narthex_prepare_window_max_series")
    );

    let mut futures: Vec<SeriesOutputFuture> = Vec::with_capacity(PARTITIONS);
    for (offset, stream) in streams.into_iter().enumerate() {
        let partition = offset + 1;
        futures.push(Box::pin(async move {
            Ok::<_, BoxedError>((partition, stream.try_collect::<Vec<_>>().await?))
        }));
    }
    futures.push(Box::pin(async move {
        let mut chunks = vec![first];
        chunks.extend(first_stream.try_collect::<Vec<_>>().await?);
        Ok::<_, BoxedError>((0, chunks))
    }));
    let mut outputs = tokio::time::timeout(
        Duration::from_secs(120),
        futures::future::try_join_all(futures),
    )
    .await
    .expect("24 streaming partitions must not deadlock")
    .unwrap();
    outputs.sort_by_key(|(partition, _)| *partition);
    assert_eq!(PARTITIONS, outputs.len());

    let non_empty = outputs
        .iter()
        .filter(|(_, chunks)| !chunks.is_empty())
        .count();
    assert!(
        non_empty > 1,
        "the 24 output partitions must actually stream to more than one partition"
    );
    let mut actual = BTreeMap::new();
    for (partition, chunks) in &outputs {
        let mut previous: Option<Vec<u8>> = None;
        for chunk in chunks {
            let id = id_bytes(chunk);
            if let Some(previous) = &previous
                && previous != &id
            {
                assert!(
                    previous < &id,
                    "partition {partition} must return series in key order"
                );
            }
            previous = Some(id);
        }
        for (id, facts) in series_facts(chunks) {
            assert!(
                actual.insert(id, facts).is_none(),
                "a complete series must not cross partitions"
            );
        }
    }
    assert_eq!(reference, actual);

    assert_eq!(
        PARTITIONS,
        sum_plan_metric(&metrics, "narthex_prepare_window_partitions"),
        "every polled streaming output partition must register once"
    );
    assert_eq!(
        1,
        plan_metric_count(&metrics, "narthex_prepare_window_max_series")
    );
    assert_eq!(
        4096,
        plan_metric(&metrics, "narthex_prepare_window_max_series")
    );
    let reported = verbose_metrics(scan.as_ref());
    assert_eq!(PARTITIONS, reported.len());
    let preparations: u64 = reported
        .iter()
        .map(|partition| {
            partition["metrics"]["narthex_metrics"]["counts"]["prepare_executions"]
                .as_u64()
                .unwrap_or_default()
        })
        .sum();
    assert_eq!(
        1, preparations,
        "all 24 partitions must share one discovery"
    );

    wait_for_candidates_released(&pool).await;
    drop(outputs);
    wait_for_labels_released(&pool).await;
    engine.stop().await.unwrap();
}

struct WindowStartGateGuard {
    region_id: store_api::storage::RegionId,
    gate: Arc<WindowStartGate>,
}

impl WindowStartGateGuard {
    fn arm(region_id: store_api::storage::RegionId) -> Self {
        Self {
            region_id,
            gate: arm_window_start_gate(region_id),
        }
    }

    fn release(&self) {
        self.gate.release();
    }

    fn shared_fetch_waiters(&self) -> Option<usize> {
        self.gate.shared_fetch_waiters()
    }
}

impl Drop for WindowStartGateGuard {
    fn drop(&mut self) {
        clear_window_start_gate(self.region_id);
    }
}

struct WindowChunkGateGuard {
    region_id: store_api::storage::RegionId,
    gate: Arc<WindowChunkGate>,
}

impl WindowChunkGateGuard {
    fn arm(region_id: store_api::storage::RegionId) -> Self {
        Self {
            region_id,
            gate: arm_window_chunk_gate(region_id),
        }
    }

    fn entered(&self) -> bool {
        self.gate.entered()
    }
}

impl Drop for WindowChunkGateGuard {
    fn drop(&mut self) {
        clear_window_chunk_gate(self.region_id);
    }
}

#[tokio::test]
async fn narthex_paused_window_waiter_does_not_block_sibling() {
    const SERIES: u64 = 8_197;
    const PARTITIONS: usize = 2;
    let (_env, engine, region) = narthex_region(
        "narthex-paused-waiter",
        store_api::storage::RegionId::new(95, 0),
        false,
    )
    .await;
    write_narthex_series(&engine, &region, SERIES, &[4_096, 8_191], None).await;
    assert_eq!(1, region.version().ssts.series_indexes().len());
    let reference = reference_series_facts(&engine, region.region_id).await;
    assert_eq!(SERIES as usize, reference.len());

    let (mut scan, binding) = prepared_narthex_scan(&engine, region.region_id, PARTITIONS).await;
    let ctx = QueryScanContext::default();
    let metrics = ExecutionPlanMetricsSet::new();
    for pause_first in [true, false] {
        scan.reset_state();
        let gate = WindowStartGateGuard::arm(region.region_id);
        let mut p0 = scan
            .scan_series_partition(&ctx, &metrics, 0, &binding)
            .unwrap()
            .expect("the narthex region streams raw series");
        let mut p1 = scan
            .scan_series_partition(&ctx, &metrics, 1, &binding)
            .unwrap()
            .expect("the narthex region streams raw series");
        tokio::time::timeout(Duration::from_secs(30), async {
            while gate.shared_fetch_waiters() != Some(3) {
                assert!(
                    p0.next().now_or_never().is_none(),
                    "p0 must stay pending while the producer is blocked"
                );
                assert!(
                    p1.next().now_or_never().is_none(),
                    "p1 must stay pending while the producer is blocked"
                );
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("p0 and p1 must wait on the same shared fetch before release");
        assert_eq!(
            Some(3),
            gate.shared_fetch_waiters(),
            "the shared fetch must hold its state clone plus both waiters"
        );
        gate.release();
        let (paused, active) = if pause_first { (p0, p1) } else { (p1, p0) };
        let active_chunks =
            tokio::time::timeout(Duration::from_secs(60), active.try_collect::<Vec<_>>())
                .await
                .expect("the unpaused waiter must finish while its sibling stays paused")
                .unwrap();
        assert_eq!(
            reference,
            series_facts(&active_chunks),
            "the unpaused waiter alone must read the complete series set"
        );
        let paused_chunks =
            tokio::time::timeout(Duration::from_secs(30), paused.try_collect::<Vec<_>>())
                .await
                .expect("the paused waiter must finish after resuming")
                .unwrap();
        assert!(
            paused_chunks.is_empty(),
            "a resumed waiter must not replay series claimed by the active waiter"
        );
        drop(gate);
    }
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn narthex_unread_window_claim_cancel_is_not_silent() {
    let (_env, engine, region) = narthex_region(
        "narthex-unread-claim",
        store_api::storage::RegionId::new(96, 0),
        false,
    )
    .await;
    write_narthex_series(&engine, &region, 1, &[], None).await;
    assert_eq!(1, region.version().ssts.series_indexes().len());

    let (scan, binding) = prepared_narthex_scan(&engine, region.region_id, 2).await;
    let ctx = QueryScanContext::default();
    let metrics = ExecutionPlanMetricsSet::new();
    let gate = WindowChunkGateGuard::arm(region.region_id);
    let mut first = scan
        .scan_series_partition(&ctx, &metrics, 0, &binding)
        .unwrap()
        .expect("the narthex region streams raw series");
    let sibling = scan
        .scan_series_partition(&ctx, &metrics, 1, &binding)
        .unwrap()
        .expect("the narthex region streams raw series");
    tokio::time::timeout(Duration::from_secs(30), async {
        while !gate.entered() {
            assert!(
                first.next().now_or_never().is_none(),
                "the first partition must not emit before its reader is gated"
            );
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the first partition must claim a chunk before dropping");
    drop(first);

    let error = tokio::time::timeout(Duration::from_secs(10), sibling.try_collect::<Vec<_>>())
        .await
        .expect("a sibling must observe the lost claim instead of hanging")
        .err()
        .expect("a sibling must not report a normal empty EOF after an unread claim was dropped");
    assert!(
        error.to_string().contains("claimed series range"),
        "{error}"
    );
    drop(gate);
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn narthex_rejected_window_claim_preserves_partition_metrics() {
    let (_env, engine, region) = narthex_region(
        "narthex-claim-metrics",
        store_api::storage::RegionId::new(97, 0),
        false,
    )
    .await;
    write_narthex_series(&engine, &region, 16, &[], None).await;
    assert_eq!(1, region.version().ssts.series_indexes().len());

    let (scan, binding) = prepared_narthex_scan(&engine, region.region_id, 2).await;
    let ctx = QueryScanContext {
        explain_verbose: true,
        ..Default::default()
    };
    let metrics = ExecutionPlanMetricsSet::new();
    let mut first = scan
        .scan_series_partition(&ctx, &metrics, 0, &binding)
        .unwrap()
        .expect("the narthex region streams raw series");
    let first_chunk = tokio::time::timeout(Duration::from_secs(30), first.try_next())
        .await
        .expect("the active partition must yield its first chunk")
        .unwrap()
        .expect("the active partition must yield a chunk");
    let active = verbose_metrics(scan.as_ref());
    assert_eq!(1, active.len());
    assert_eq!(false, active[0]["metrics"]["stream_eof"]);
    let rejected = scan
        .scan_series_partition(&ctx, &metrics, 0, &binding)
        .err()
        .expect("reopening an active partition must fail");
    assert!(
        rejected.to_string().contains("scan multiple times"),
        "{rejected}"
    );
    assert_eq!(
        active,
        verbose_metrics(scan.as_ref()),
        "a rejected claim must not republish an active partition's metrics"
    );
    let rejected = scan
        .scan_partition(&ctx, &metrics, 0)
        .err()
        .expect("batch output must not follow an active raw partition");
    assert!(rejected.to_string().contains("cannot mix"), "{rejected}");
    assert_eq!(
        active,
        verbose_metrics(scan.as_ref()),
        "a rejected batch scan must not republish an active raw partition's metrics"
    );

    let mut chunks = vec![first_chunk];
    chunks.extend(first.try_collect::<Vec<_>>().await.unwrap());
    let completed = verbose_metrics(scan.as_ref());
    assert_eq!(1, completed.len());
    assert_eq!(true, completed[0]["metrics"]["stream_eof"]);
    assert!(
        completed[0]["metrics"]["num_rows"]
            .as_u64()
            .unwrap_or_default()
            > 0
    );
    let rejected = scan
        .scan_series_partition(&ctx, &metrics, 0, &binding)
        .err()
        .expect("reopening a completed partition must fail");
    assert!(
        rejected.to_string().contains("scan multiple times"),
        "{rejected}"
    );
    assert_eq!(
        completed,
        verbose_metrics(scan.as_ref()),
        "a rejected claim must not republish a completed partition's metrics"
    );
    let rejected = scan
        .scan_partition(&ctx, &metrics, 0)
        .err()
        .expect("batch output must not follow a completed raw partition");
    assert!(rejected.to_string().contains("cannot mix"), "{rejected}");
    assert_eq!(
        completed,
        verbose_metrics(scan.as_ref()),
        "a rejected batch scan must not republish a completed raw partition's metrics"
    );
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn narthex_multi_partition_stream_cancels_partial_partitions() {
    const PARTITIONS: usize = 24;
    let (_env, engine, region) = narthex_region(
        "narthex-24-cancel",
        store_api::storage::RegionId::new(82, 0),
        false,
    )
    .await;
    write_narthex_series(&engine, &region, 13_000, &[], None).await;

    let (mut scan, binding) = prepared_narthex_scan(&engine, region.region_id, PARTITIONS).await;
    let pool = Arc::new(CandidateReservationPool::new());
    let ctx = QueryScanContext {
        memory_pool: pool.clone(),
        ..Default::default()
    };
    let metrics = ExecutionPlanMetricsSet::new();
    // Open only two of the 24 output partitions, then cancel by dropping them while the scanner
    // stays alive. The shared producer must not remain resident.
    let mut first = scan
        .scan_series_partition(&ctx, &metrics, 0, &binding)
        .unwrap()
        .unwrap();
    let second = scan
        .scan_series_partition(&ctx, &metrics, 1, &binding)
        .unwrap()
        .unwrap();
    let chunk = tokio::time::timeout(Duration::from_secs(30), first.try_next())
        .await
        .expect("the first chunk must not wait for full discovery")
        .unwrap()
        .expect("the first partition must yield a chunk");
    assert!(chunk.metric.is_some());
    assert!(pool.current.load(Ordering::Relaxed) > 0);
    // Reopening a partition in the same execution is rejected, not silently replayed or ended.
    let repeated = scan
        .scan_series_partition(&ctx, &metrics, 0, &binding)
        .err()
        .expect("reopening a partition in one execution must fail");
    assert!(
        repeated.to_string().contains("scan multiple times"),
        "{repeated}"
    );
    drop(chunk);
    drop(second);
    drop(first);
    wait_for_candidates_released(&pool).await;
    wait_for_labels_released(&pool).await;
    assert_eq!(0, pool.label_bytes.load(Ordering::Relaxed));

    // A canceled execution must fail explicitly instead of replaying or ending silently.
    let canceled = scan
        .scan_series_partition(&ctx, &metrics, 2, &binding)
        .err()
        .expect("a canceled execution must not serve another partition silently");
    assert!(canceled.to_string().contains("canceled"), "{canceled}");
    // A reset starts a fresh execution on the same scanner.
    scan.reset_state();
    let mut restarted = scan
        .scan_series_partition(&ctx, &ExecutionPlanMetricsSet::new(), 2, &binding)
        .unwrap()
        .unwrap();
    let chunk = tokio::time::timeout(Duration::from_secs(30), restarted.try_next())
        .await
        .expect("the restarted execution must yield a chunk")
        .unwrap()
        .expect("the restarted execution must not be silently empty");
    assert!(chunk.metric.is_some());
    drop(chunk);
    drop(restarted);
    wait_for_candidates_released(&pool).await;
    wait_for_labels_released(&pool).await;
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn narthex_multi_partition_stream_propagates_discovery_error() {
    use datafusion::execution::memory_pool::GreedyMemoryPool;

    const PARTITIONS: usize = 24;
    let (_env, engine, region) = narthex_region(
        "narthex-24-error",
        store_api::storage::RegionId::new(83, 0),
        false,
    )
    .await;
    write_narthex_series(&engine, &region, 5_000, &[], None).await;

    let (scan, binding) = prepared_narthex_scan(&engine, region.region_id, PARTITIONS).await;
    let ctx = QueryScanContext {
        memory_pool: Arc::new(GreedyMemoryPool::new(1)),
        ..Default::default()
    };
    let metrics = ExecutionPlanMetricsSet::new();
    let streams = (0..PARTITIONS)
        .map(|partition| {
            scan.scan_series_partition(&ctx, &metrics, partition, &binding)
                .unwrap()
                .expect("the narthex region streams raw series")
        })
        .collect::<Vec<_>>();
    let results = tokio::time::timeout(
        Duration::from_secs(30),
        futures::future::join_all(
            streams
                .into_iter()
                .map(|stream| async move { stream.try_collect::<Vec<_>>().await }),
        ),
    )
    .await
    .expect("a discovery error must finish every partition stream");
    assert_eq!(PARTITIONS, results.len());
    for result in results {
        assert!(
            result.is_err(),
            "every partition must observe the shared discovery error"
        );
    }
    assert_eq!(
        PARTITIONS,
        sum_plan_metric(&metrics, "narthex_prepare_window_partitions")
    );
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn narthex_multi_partition_stream_handles_serial_and_empty_partitions() {
    const SERIES: u64 = 600;
    const PARTITIONS: usize = 24;
    let (_env, engine, region) = narthex_region(
        "narthex-24-serial",
        store_api::storage::RegionId::new(84, 0),
        false,
    )
    .await;
    write_narthex_series(&engine, &region, SERIES, &[3], None).await;
    assert_eq!(1, region.version().ssts.series_indexes().len());
    let reference = reference_series_facts(&engine, region.region_id).await;
    assert_eq!(SERIES as usize, reference.len());

    // The ranges live in the last output group, so streaming must inspect every partition's
    // ranges instead of only the first group.
    let (mut scan, binding) = prepared_narthex_scan(&engine, region.region_id, PARTITIONS).await;
    let ctx = QueryScanContext::default();
    let metrics = ExecutionPlanMetricsSet::new();
    let outputs = tokio::time::timeout(Duration::from_secs(30), async {
        let mut outputs = Vec::with_capacity(PARTITIONS);
        for partition in 0..PARTITIONS {
            let stream = scan
                .scan_series_partition(&ctx, &metrics, partition, &binding)
                .unwrap()
                .expect("the narthex region streams raw series");
            outputs.push(stream.try_collect::<Vec<_>>().await.unwrap());
        }
        outputs
    })
    .await
    .expect("serially consumed partitions must not deadlock");
    assert!(!outputs[0].is_empty());
    assert!(
        outputs[1..].iter().all(|chunks| chunks.is_empty()),
        "the first drained partition owns every complete series"
    );
    assert_eq!(reference, series_facts(&outputs[0]));
    assert_eq!(
        PARTITIONS,
        sum_plan_metric(&metrics, "narthex_prepare_window_partitions")
    );
    // Reopening an already scanned partition in the same execution is explicit, not a silent
    // replay of the whole data set.
    let repeated = scan
        .scan_series_partition(&ctx, &metrics, 0, &binding)
        .err()
        .expect("reopening a scanned partition must fail");
    assert!(
        repeated.to_string().contains("scan multiple times"),
        "{repeated}"
    );

    // Dropping the scanner must not truncate a stream that is still active.
    let mut dropped_scan = engine
        .handle_query(
            region.region_id,
            ScanRequest {
                distribution: Some(TimeSeriesDistribution::PerSeries),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let dropped_binding = labels(dropped_scan.metadata());
    prepare_partition_groups(&mut *dropped_scan, PARTITIONS);
    let mut stream = dropped_scan
        .scan_series_partition(&ctx, &ExecutionPlanMetricsSet::new(), 0, &dropped_binding)
        .unwrap()
        .unwrap();
    let first = stream
        .try_next()
        .await
        .unwrap()
        .expect("the dropped scanner's first chunk");
    drop(dropped_scan);
    let mut chunks = vec![first];
    chunks.extend(stream.try_collect::<Vec<_>>().await.unwrap());
    assert_eq!(reference, series_facts(&chunks));

    // reset_state starts the next execution; its first binding is isolated from the previous one.
    scan.reset_state();
    let (physical_metadata, logical_tags) = match &binding {
        RawLabelSource::PrimaryKey {
            physical_metadata,
            logical_tags,
            ..
        } => (physical_metadata.clone(), logical_tags.clone()),
        RawLabelSource::Explicit => unreachable!(),
    };
    let alternate = RawLabelSource::PrimaryKey {
        metric_name: Arc::from("alternate"),
        physical_metadata,
        logical_tags,
    };
    let alternate_chunks = scan
        .scan_series_partition(&ctx, &ExecutionPlanMetricsSet::new(), 0, &alternate)
        .unwrap()
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert!(alternate_chunks.iter().all(|chunk| {
        chunk
            .metric
            .as_ref()
            .is_some_and(|m| m.name() == Some("alternate"))
    }));
    assert_eq!(reference.len(), series_facts(&alternate_chunks).len());
    // A different binding inside the same execution is rejected instead of replaying or ending
    // the live execution's partitions.
    let mismatched = scan
        .scan_series_partition(&ctx, &ExecutionPlanMetricsSet::new(), 1, &binding)
        .err()
        .expect("a binding change in one execution must fail");
    assert!(
        mismatched.to_string().contains("label binding changed"),
        "{mismatched}"
    );

    // A rejected binding change must leave live streams of the current execution untouched.
    scan.reset_state();
    let mut protected = scan
        .scan_series_partition(&ctx, &ExecutionPlanMetricsSet::new(), 0, &binding)
        .unwrap()
        .unwrap();
    let first = protected
        .try_next()
        .await
        .unwrap()
        .expect("the protected stream's first chunk");
    let rejected = scan
        .scan_series_partition(&ctx, &ExecutionPlanMetricsSet::new(), 1, &alternate)
        .err()
        .expect("a binding change with a live execution must fail");
    assert!(
        rejected.to_string().contains("label binding changed"),
        "{rejected}"
    );
    let mut chunks = vec![first];
    chunks.extend(protected.try_collect::<Vec<_>>().await.unwrap());
    assert_eq!(reference, series_facts(&chunks));
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn narthex_multi_partition_stream_preserves_cross_window_order() {
    use common_error::ext::BoxedError;

    const SERIES: u64 = 8_197;
    const PARTITIONS: usize = 24;
    let (_env, engine, region) = narthex_region(
        "narthex-24-order",
        store_api::storage::RegionId::new(85, 0),
        false,
    )
    .await;
    write_narthex_series(
        &engine,
        &region,
        SERIES,
        &[4_096, 8_191],
        Some((4_095, crate::sst::parquet::DEFAULT_READ_BATCH_SIZE + 2)),
    )
    .await;
    assert_eq!(1, region.version().ssts.series_indexes().len());
    let reference = reference_series_facts(&engine, region.region_id).await;
    assert_eq!(SERIES as usize, reference.len());

    let (scan, binding) = prepared_narthex_scan(&engine, region.region_id, PARTITIONS).await;
    let ctx = QueryScanContext::default();
    let metrics = ExecutionPlanMetricsSet::new();
    let mut streams = Vec::with_capacity(PARTITIONS);
    for partition in (0..PARTITIONS).rev() {
        streams.push((
            partition,
            scan.scan_series_partition(&ctx, &metrics, partition, &binding)
                .unwrap()
                .unwrap(),
        ));
    }
    let mut futures: Vec<SeriesOutputFuture> = Vec::with_capacity(PARTITIONS);
    for (partition, stream) in streams {
        futures.push(Box::pin(async move {
            Ok::<_, BoxedError>((partition, stream.try_collect::<Vec<_>>().await?))
        }));
    }
    let mut outputs = tokio::time::timeout(
        Duration::from_secs(120),
        futures::future::try_join_all(futures),
    )
    .await
    .expect("partitions opened in reverse order must not deadlock")
    .unwrap();
    outputs.sort_by_key(|(partition, _)| *partition);

    let repeated_key = new_sparse_primary_key(
        &[&format!("host-{:05}", 4_095), "x"],
        &region.metadata(),
        10,
        4_095,
    );
    let (table_id, tsid) = SparsePrimaryKeyCodec::schemaless()
        .decode_ids(&repeated_key)
        .unwrap();
    let repeated_identity = [
        table_id.to_be_bytes().as_slice(),
        tsid.to_be_bytes().as_slice(),
    ]
    .concat();

    let mut actual = BTreeMap::new();
    let mut repeated_owner = None;
    let mut repeated_chunks = 0usize;
    let mut repeated_closed = false;
    let mut non_empty = 0;
    for (partition, chunks) in &outputs {
        if !chunks.is_empty() {
            non_empty += 1;
        }
        let mut previous_id: Option<Vec<u8>> = None;
        let mut previous_time: Option<i64> = None;
        let mut closed = BTreeSet::new();
        for chunk in chunks {
            let id = id_bytes(chunk);
            assert!(
                !closed.contains(&id),
                "partition {partition} returned chunks after a series closed"
            );
            if let Some(previous) = &previous_id {
                if previous != &id {
                    assert!(
                        previous < &id,
                        "partition {partition} returned series out of key order"
                    );
                    assert!(
                        closed.contains(previous),
                        "partition {partition} moved to another series before closing the previous one"
                    );
                    previous_time = None;
                }
            }
            for index in 0..chunk.time.len() {
                let time = chunk.time.timestamp(index).unwrap();
                if let Some(previous) = previous_time {
                    assert!(
                        time > previous,
                        "partition {partition} returned times out of order"
                    );
                }
                previous_time = Some(time);
            }
            if chunk.is_last {
                closed.insert(id.clone());
            }
            if id == repeated_identity {
                repeated_chunks += 1;
                assert!(
                    repeated_owner.is_none_or(|owner| owner == *partition),
                    "the boundary series must stay in one partition"
                );
                repeated_owner = Some(*partition);
                if chunk.is_last {
                    repeated_closed = true;
                } else {
                    assert!(!repeated_closed);
                }
            }
            previous_id = Some(id);
        }
        if let Some(previous) = &previous_id {
            assert!(
                closed.contains(previous),
                "partition {partition} ended before closing its last series"
            );
        }
        for (id, facts) in series_facts(chunks) {
            assert!(
                actual.insert(id, facts).is_none(),
                "a complete series must not cross partitions"
            );
        }
    }
    assert!(non_empty > 1);
    assert!(
        repeated_chunks > 1,
        "the fixture must split the cross-window boundary series across raw chunks"
    );
    assert!(repeated_closed);
    assert_eq!(reference, actual);
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn narthex_multi_partition_stream_survives_mid_series_drop() {
    const SERIES: u64 = 13_000;
    const PARTITIONS: usize = 24;
    let (_env, engine, region) = narthex_region(
        "narthex-24-sibling",
        store_api::storage::RegionId::new(86, 0),
        false,
    )
    .await;
    write_narthex_series(
        &engine,
        &region,
        SERIES,
        &[],
        Some((0, crate::sst::parquet::DEFAULT_READ_BATCH_SIZE + 2)),
    )
    .await;
    assert_eq!(1, region.version().ssts.series_indexes().len());

    let (scan, binding) = prepared_narthex_scan(&engine, region.region_id, PARTITIONS).await;
    let pool = Arc::new(CandidateReservationPool::new());
    let ctx = QueryScanContext {
        memory_pool: pool.clone(),
        ..Default::default()
    };
    let metrics = ExecutionPlanMetricsSet::new();
    let mut dropping = scan
        .scan_series_partition(&ctx, &metrics, 0, &binding)
        .unwrap()
        .unwrap();
    let survivor = scan
        .scan_series_partition(&ctx, &metrics, 1, &binding)
        .unwrap()
        .unwrap();
    let first = tokio::time::timeout(Duration::from_secs(30), dropping.try_next())
        .await
        .expect("the first chunk must not wait for full discovery")
        .unwrap()
        .expect("the first partition must yield a chunk");
    assert!(
        !first.is_last,
        "the fixture must split a boundary series so the first chunk is not final"
    );
    let repeated_key =
        new_sparse_primary_key(&[&format!("host-{:05}", 0), "x"], &region.metadata(), 10, 0);
    let (table_id, tsid) = SparsePrimaryKeyCodec::schemaless()
        .decode_ids(&repeated_key)
        .unwrap();
    let dropping_identity = [
        table_id.to_be_bytes().as_slice(),
        tsid.to_be_bytes().as_slice(),
    ]
    .concat();
    assert_eq!(dropping_identity, id_bytes(&first));
    assert!(pool.current.load(Ordering::Relaxed) > 0);
    drop(first);
    drop(dropping);

    let survivors = tokio::time::timeout(Duration::from_secs(60), survivor.try_collect::<Vec<_>>())
        .await
        .expect("a surviving partition must not deadlock after a sibling drops")
        .unwrap();
    assert!(!survivors.is_empty());
    let mut previous: Option<Vec<u8>> = None;
    let mut seen = BTreeSet::new();
    for chunk in &survivors {
        let id = id_bytes(chunk);
        assert_ne!(
            id, dropping_identity,
            "the dropped series chain must not be replayed or reassigned to a sibling"
        );
        if let Some(previous) = &previous
            && previous != &id
        {
            assert!(
                previous < &id,
                "the surviving partition must stay in key order"
            );
        }
        previous = Some(id.clone());
        seen.insert(id);
        assert!(chunk.metric.is_some());
    }
    assert!(!seen.is_empty());
    assert!(
        seen.len() < SERIES as usize,
        "the dropped chunk must not be replayed by siblings"
    );
    wait_for_candidates_released(&pool).await;

    let canceled = scan
        .scan_series_partition(&ctx, &metrics, 2, &binding)
        .err()
        .expect("a partial drop must not serve another partition silently");
    assert!(canceled.to_string().contains("canceled"), "{canceled}");
    drop(survivors);
    wait_for_labels_released(&pool).await;
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn narthex_execution_rejects_mixing_raw_and_batch_outputs() {
    let (_env, engine, region) = narthex_region(
        "narthex-route-mix",
        store_api::storage::RegionId::new(87, 0),
        false,
    )
    .await;
    write_narthex_series(&engine, &region, 2, &[], None).await;
    assert_eq!(1, region.version().ssts.series_indexes().len());
    let reference = reference_series_facts(&engine, region.region_id).await;
    assert_eq!(2, reference.len());
    for (raw_first, cleared_by_prepare) in
        [(true, false), (true, true), (false, false), (false, true)]
    {
        let (mut scan, binding) = prepared_narthex_scan(&engine, region.region_id, 2).await;
        let ctx = QueryScanContext::default();
        let metrics = ExecutionPlanMetricsSet::new();
        if raw_first {
            let raw = scan
                .scan_series_partition(&ctx, &metrics, 0, &binding)
                .unwrap()
                .expect("the narthex region streams raw series");
            let chunks = raw.try_collect::<Vec<_>>().await.unwrap();
            assert_eq!(reference, series_facts(&chunks));
            let error = match scan.scan_partition(&ctx, &metrics, 1) {
                Ok(_) => panic!("batch output must not follow streamed raw output"),
                Err(error) => error.to_string(),
            };
            assert!(error.contains("cannot mix"), "{error}");
            let prepared = scan
                .prepare_series(&ctx, &metrics, &binding)
                .await
                .unwrap()
                .expect("explicit preparation remains independent of the execution route");
            for _ in 0..2 {
                let chunks = prepared
                    .read_series(0..prepared.num_series())
                    .unwrap()
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap();
                assert_eq!(reference, series_facts(&chunks));
            }
            drop(prepared);
        } else {
            let batches = scan
                .scan_partition(&ctx, &metrics, 0)
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert!(!batches.is_empty());
            let error = scan
                .scan_series_partition(&ctx, &metrics, 1, &binding)
                .err()
                .expect("streamed raw output must not follow batch output")
                .to_string();
            assert!(error.contains("cannot mix"), "{error}");
        }
        if cleared_by_prepare {
            prepare_partition_groups(&mut *scan, 2);
        } else {
            scan.reset_state();
        }
        if raw_first {
            let batches = scan
                .scan_partition(&ctx, &metrics, 0)
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert!(!batches.is_empty());
        } else {
            let raw = scan
                .scan_series_partition(&ctx, &metrics, 0, &binding)
                .unwrap()
                .expect("the narthex region streams raw series");
            let chunks = raw.try_collect::<Vec<_>>().await.unwrap();
            assert_eq!(reference, series_facts(&chunks));
        }
    }
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn narthex_multi_partition_unpolled_streams_do_not_discover() {
    const SERIES: u64 = 600;
    const PARTITIONS: usize = 24;
    let (_env, engine, region) = narthex_region(
        "narthex-24-unpolled",
        store_api::storage::RegionId::new(88, 0),
        false,
    )
    .await;
    write_narthex_series(&engine, &region, SERIES, &[3], None).await;
    let reference = reference_series_facts(&engine, region.region_id).await;
    let pool = Arc::new(CandidateReservationPool::new());
    let ctx = QueryScanContext {
        memory_pool: pool.clone(),
        ..Default::default()
    };
    let metrics = ExecutionPlanMetricsSet::new();
    let (mut scan, binding) = prepared_narthex_scan(&engine, region.region_id, PARTITIONS).await;
    let mut streams = Vec::with_capacity(PARTITIONS);
    for partition in 0..PARTITIONS {
        streams.push(
            scan.scan_series_partition(&ctx, &metrics, partition, &binding)
                .unwrap()
                .expect("the narthex region streams raw series"),
        );
    }
    assert_eq!(0, pool.current.load(Ordering::Relaxed));
    assert_eq!(
        0,
        plan_metric_count(&metrics, "narthex_prepare_window_partitions")
    );
    assert_eq!(
        0,
        plan_metric_count(&metrics, "narthex_prepare_early_windows")
    );
    let last = streams.pop().unwrap();
    let chunks = last.try_collect::<Vec<_>>().await.unwrap();
    assert_eq!(reference, series_facts(&chunks));
    assert_eq!(
        1,
        plan_metric_count(&metrics, "narthex_prepare_window_partitions")
    );
    assert_eq!(
        1,
        plan_metric_count(&metrics, "narthex_prepare_first_chunk_ns")
    );
    for stream in streams {
        let chunks = stream.try_collect::<Vec<_>>().await.unwrap();
        assert!(
            chunks.is_empty(),
            "an unpolled partition must not replay claimed series"
        );
    }

    scan.reset_state();
    let unpolled = scan
        .scan_series_partition(&ctx, &metrics, 0, &binding)
        .unwrap()
        .expect("the narthex region streams raw series");
    drop(unpolled);
    assert_eq!(0, pool.current.load(Ordering::Relaxed));
    let canceled = scan
        .scan_series_partition(&ctx, &metrics, 1, &binding)
        .err()
        .expect("dropping the last unpolled stream must cancel the execution");
    assert!(canceled.to_string().contains("canceled"), "{canceled}");

    scan.reset_state();
    let mut paused = scan
        .scan_series_partition(&ctx, &metrics, 0, &binding)
        .unwrap()
        .expect("the narthex region streams raw series");
    let sibling = scan
        .scan_series_partition(&ctx, &metrics, 1, &binding)
        .unwrap()
        .expect("the narthex region streams raw series");
    let paused_first = tokio::time::timeout(Duration::from_secs(30), paused.try_next())
        .await
        .expect("the paused partition must yield its first chunk")
        .unwrap()
        .expect("the paused partition must yield a chunk");
    let sibling_chunks = sibling.try_collect::<Vec<_>>().await.unwrap();
    let mut paused_chunks = vec![paused_first];
    paused_chunks.extend(paused.try_collect::<Vec<_>>().await.unwrap());
    let mut combined = series_facts(&paused_chunks);
    for (id, facts) in series_facts(&sibling_chunks) {
        assert!(
            combined.insert(id, facts).is_none(),
            "a claimed range must not overlap its sibling"
        );
    }
    assert_eq!(reference, combined);
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn narthex_multi_partition_propagates_late_discovery_error() {
    const SERIES: u64 = 13_000;
    const PARTITIONS: usize = 2;
    let (_env, engine, region) = narthex_region(
        "narthex-24-late-error",
        store_api::storage::RegionId::new(89, 0),
        false,
    )
    .await;
    write_narthex_series(&engine, &region, SERIES, &[], None).await;
    let pool = Arc::new(CandidateReservationPool::new());
    let ctx = QueryScanContext {
        memory_pool: pool.clone(),
        ..Default::default()
    };
    let metrics = ExecutionPlanMetricsSet::new();
    let (scan, binding) = prepared_narthex_scan(&engine, region.region_id, PARTITIONS).await;
    let mut first = scan
        .scan_series_partition(&ctx, &metrics, 0, &binding)
        .unwrap()
        .expect("the narthex region streams raw series");
    let sibling = scan
        .scan_series_partition(&ctx, &metrics, 1, &binding)
        .unwrap()
        .expect("the narthex region streams raw series");
    let first_chunk = tokio::time::timeout(Duration::from_secs(30), first.try_next())
        .await
        .expect("the first window must stream before a late failure")
        .unwrap()
        .expect("the first partition must yield a chunk");
    assert!(first_chunk.metric.is_some());
    pool.fail_grow.store(true, Ordering::Release);
    let late = tokio::time::timeout(Duration::from_secs(30), first.try_collect::<Vec<_>>())
        .await
        .expect("a late discovery failure must finish the first stream");
    assert!(
        late.is_err(),
        "a late discovery failure must not surface as EOF"
    );
    let sibling_result =
        tokio::time::timeout(Duration::from_secs(30), sibling.try_collect::<Vec<_>>())
            .await
            .expect("a late discovery failure must finish every sibling stream");
    assert!(
        sibling_result.is_err(),
        "a sibling must observe the late discovery error"
    );
    wait_for_candidates_released(&pool).await;
    engine.stop().await.unwrap();
}

/// Denies one consumer of the cross-source witness path while buffered tail inputs are live.
mod witness_denial {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use datafusion::execution::memory_pool::{
        MemoryLimit, MemoryPool, MemoryReservation, UnboundedMemoryPool,
    };

    #[derive(Debug, Clone, Copy)]
    pub(super) enum Target {
        /// Deny a sample read while the witness buffers another source's tail.
        SamplesRead,
        /// Admit the witness map's first table and deny its next growth.
        Witnesses,
    }

    #[derive(Debug)]
    pub(super) struct Pool {
        target: Target,
        inner: UnboundedMemoryPool,
        tail_bytes: AtomicUsize,
        denied: AtomicUsize,
    }

    impl Pool {
        pub(super) fn new(target: Target) -> Self {
            Self {
                target,
                inner: UnboundedMemoryPool::default(),
                tail_bytes: AtomicUsize::default(),
                denied: AtomicUsize::default(),
            }
        }

        pub(super) fn denied(&self) -> usize {
            self.denied.load(Ordering::Relaxed)
        }

        pub(super) fn tail_bytes(&self) -> usize {
            self.tail_bytes.load(Ordering::Relaxed)
        }

        fn update_tail(&self, name: &str, additional: usize, grow: bool) {
            if name != "ColumnarCrossSourceTail" {
                return;
            }
            if grow {
                self.tail_bytes.fetch_add(additional, Ordering::Relaxed);
            } else {
                assert!(
                    self.tail_bytes.fetch_sub(additional, Ordering::Relaxed) >= additional,
                    "tail reservation released more than charged"
                );
            }
        }
    }

    impl std::fmt::Display for Pool {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "witness-denial")
        }
    }

    impl MemoryPool for Pool {
        fn name(&self) -> &str {
            "witness-denial"
        }

        fn grow(&self, reservation: &MemoryReservation, additional: usize) {
            self.inner.grow(reservation, additional);
            self.update_tail(reservation.consumer().name(), additional, true);
        }

        fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
            self.update_tail(reservation.consumer().name(), shrink, false);
            self.inner.shrink(reservation, shrink);
        }

        fn try_grow(
            &self,
            reservation: &MemoryReservation,
            additional: usize,
        ) -> datafusion::common::Result<()> {
            let name = reservation.consumer().name();
            let deny = self.tail_bytes.load(Ordering::Relaxed) > 0
                && match self.target {
                    Target::SamplesRead => name == "ColumnarSamplesRead",
                    // A held first admission is what proves the map is live, and a later
                    // growth must then fail instead of silently widening it.
                    Target::Witnesses => {
                        name == "ColumnarSamplesWitnesses"
                            && additional > 0
                            && reservation.size() > 0
                    }
                };
            if deny {
                self.denied.fetch_add(1, Ordering::Relaxed);
                return Err(datafusion::common::DataFusionError::ResourcesExhausted(
                    format!("injected {name} denial while witness batches are retained"),
                ));
            }
            self.inner.try_grow(reservation, additional)?;
            self.update_tail(name, additional, true);
            Ok(())
        }

        fn reserved(&self) -> usize {
            self.inner.reserved()
        }

        fn memory_limit(&self) -> MemoryLimit {
            self.inner.memory_limit()
        }
    }
}

#[tokio::test]
async fn last_row_disjoint_witness_source_read_denial_restarts_cleanly() {
    use datafusion::execution::memory_pool::MemoryPool;

    let (_env, engine, region) = authoritative_fixture("last_row").await;
    for (tsid, tags, base) in [(1u64, ["a", "x"], 1_000.0), (3u64, ["c", "z"], 3_000.0)] {
        for offset in 0..32 {
            write_with_tags(
                &engine,
                &region,
                tsid,
                1000 + offset,
                Some(base + offset as f64),
                &tags,
            )
            .await;
        }
    }
    flush_region(&engine, region.region_id, None).await;
    for (tsid, tags, base) in [(1u64, ["a", "x"], 10_000.0), (2u64, ["b", "y"], 20_000.0)] {
        for offset in 0..32 {
            write_with_tags(
                &engine,
                &region,
                tsid,
                2000 + offset,
                Some(base + offset as f64),
                &tags,
            )
            .await;
        }
    }
    flush_region(&engine, region.region_id, None).await;
    build(&engine, &region).await;

    let expected: Vec<(u32, u64, i64, f64)> = vec![
        (10, 1, 2031, 10_031.0),
        (10, 2, 2031, 20_031.0),
        (10, 3, 1031, 3_031.0),
    ];
    let sorted = |mut rows: Vec<(u32, u64, i64, f64)>| {
        rows.sort_unstable_by_key(|(table_id, tsid, time, _)| (*table_id, *tsid, *time));
        rows
    };
    let request = |after_merge| ScanRequest {
        series_row_selector: Some(TimeSeriesRowSelector::LastRow { after_merge }),
        ..Default::default()
    };

    let pool = Arc::new(witness_denial::Pool::new(
        witness_denial::Target::SamplesRead,
    ));
    let ordinary_ctx = QueryScanContext {
        explain_verbose: true,
        memory_pool: pool.clone(),
    };
    let (ordinary, _) =
        scan_rows_with_context(&engine, region.region_id, request(false), &ordinary_ctx).await;
    assert_eq!(
        sorted(ordinary),
        expected,
        "ordinary merge on the same files must resolve common series from newest and keep old-only series"
    );
    assert_eq!(pool.denied(), 0);
    assert_eq!(pool.tail_bytes(), 0);
    assert_eq!(pool.reserved(), 0);

    let witness_ctx = QueryScanContext {
        explain_verbose: true,
        memory_pool: pool.clone(),
    };
    let (witness, _) =
        scan_rows_with_context(&engine, region.region_id, request(true), &witness_ctx).await;
    assert_eq!(
        sorted(witness),
        expected,
        "witness LastRow scan must restart and return every series"
    );
    assert!(
        pool.denied() > 0,
        "the injected ColumnarSamplesRead denial must be observed"
    );
    assert_eq!(pool.tail_bytes(), 0);
    assert_eq!(pool.reserved(), 0);

    engine.stop().await.unwrap();
}

#[tokio::test]
async fn last_row_high_cardinality_witness_map_denial_restarts_cleanly() {
    use datafusion::execution::memory_pool::MemoryPool;

    const SERIES: u64 = 512;
    // More points per series than the IPC layout accepts, so both files keep one sample
    // block per series and the witness map has to hold every series.
    const POINTS: i64 = 32;
    const OLDER_START: i64 = 1000;
    const NEWER_START: i64 = 2000;

    async fn put_batch(engine: &MitoEngine, region: &MitoRegionRef, rows: Vec<api::v1::Row>) {
        let metadata = region.version().metadata.clone();
        let RegionRequest::Put(mut put) = crate::test_util::sparse_metric_put(
            new_sparse_primary_key(&["a", "x"], &metadata, 10, 0),
            0,
            Some(0.0),
        ) else {
            unreachable!()
        };
        put.rows.rows = rows;
        engine
            .handle_request(region.region_id, RegionRequest::Put(put))
            .await
            .unwrap();
    }

    let (_env, engine, region) = authoritative_fixture("last_row").await;
    let metadata = region.version().metadata.clone();
    let series_row = |tsid: u64, time: i64, value: f64| {
        row(vec![
            ValueData::BinaryValue(new_sparse_primary_key(&["a", "x"], &metadata, 10, tsid)),
            ValueData::TimestampMillisecondValue(time),
            ValueData::F64Value(value),
        ])
    };
    let source = |series: u64, start: i64, value: f64| {
        (0..series)
            .flat_map(|tsid| (0..POINTS).map(move |offset| (tsid, start + offset)))
            .map(|(tsid, time)| series_row(tsid, time, value))
            .collect::<Vec<_>>()
    };
    put_batch(&engine, &region, source(SERIES, OLDER_START, 1.0)).await;
    flush_region(&engine, region.region_id, None).await;
    // Series 511 exists only in the older source.
    put_batch(&engine, &region, source(SERIES - 1, NEWER_START, 2.0)).await;
    flush_region(&engine, region.region_id, None).await;
    build(&engine, &region).await;

    let mut files: Vec<_> = region
        .version()
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files())
        .cloned()
        .collect();
    files.sort_unstable_by_key(|file| file.time_range().0);
    let older_file = files[0].file_id();

    let pool = Arc::new(witness_denial::Pool::new(witness_denial::Target::Witnesses));
    let ctx = QueryScanContext {
        explain_verbose: true,
        memory_pool: pool.clone(),
    };
    let request = |after_merge| ScanRequest {
        series_row_selector: Some(TimeSeriesRowSelector::LastRow { after_merge }),
        ..Default::default()
    };
    let sorted = |mut rows: Vec<(u32, u64, i64, f64)>| {
        rows.sort_unstable_by_key(|(table_id, tsid, time, _)| (*table_id, *tsid, *time));
        rows
    };
    let older_only = (10, SERIES - 1, OLDER_START + POINTS - 1, 1.0);

    let (ordinary, ordinary_reported) =
        scan_rows_with_context(&engine, region.region_id, request(false), &ctx).await;
    assert_eq!(ordinary.len(), SERIES as usize);
    assert!(ordinary.contains(&older_only));
    assert_eq!(pool.denied(), 0);
    assert_eq!(pool.tail_bytes(), 0);
    assert_eq!(pool.reserved(), 0);

    let (witness, reported) =
        scan_rows_with_context(&engine, region.region_id, request(true), &ctx).await;
    assert_eq!(
        sorted(witness.clone()),
        sorted(ordinary),
        "the denied witness map must restart as an ordinary last-row scan"
    );
    assert!(witness.contains(&older_only));
    assert!(
        pool.denied() > 0,
        "a growth of the held ColumnarSamplesWitnesses map must be denied"
    );
    assert!(
        narthex_file_rows(&reported, &older_file) >= SERIES,
        "the restart must read every series of the older file"
    );
    // The denied attempt decoded newest-source blocks the restart then read again, so the
    // retry reports more blocks than the ordinary run. Its `output_rows` is not comparable:
    // the retry reads block tails the ordinary run does not.
    let ordinary_blocks = narthex_count(&ordinary_reported, "blocks");
    assert_eq!(ordinary_blocks, 2 * SERIES - 1);
    assert!(narthex_count(&reported, "blocks") > ordinary_blocks);
    assert_eq!(pool.tail_bytes(), 0);
    assert_eq!(pool.reserved(), 0);

    engine.stop().await.unwrap();
}

#[tokio::test]
async fn last_row_disjoint_delete_only_newest_keeps_older_put() {
    let (_env, engine, region) = authoritative_fixture("last_row").await;
    for offset in 0..32 {
        write(
            &engine,
            &region,
            1,
            1000 + offset,
            Some(10_000.0 + offset as f64),
        )
        .await;
    }
    flush_region(&engine, region.region_id, None).await;
    for offset in 0..32 {
        write(&engine, &region, 1, 2000 + offset, None).await;
    }
    flush_region(&engine, region.region_id, None).await;
    build(&engine, &region).await;

    let (rows, _) =
        last_row_scan_with_identities(&engine, region.region_id, Vec::new(), |_| {}).await;
    assert_eq!(rows, vec![(10, 1, 1031, 10_031.0)]);
    engine.stop().await.unwrap();
}

fn bound_tag(metadata: &store_api::metadata::RegionMetadata, name: &str) -> BoundTag {
    BoundTag {
        column_id: metadata.column_by_name(name).unwrap().column_id,
        name: Arc::from(name),
    }
}

fn narrowed_labels(
    metadata: store_api::metadata::RegionMetadataRef,
    names: &[&str],
) -> RawLabelSource {
    let logical_tags = names
        .iter()
        .map(|name| bound_tag(&metadata, name))
        .collect::<Vec<_>>()
        .into();
    RawLabelSource::PrimaryKey {
        metric_name: Arc::from("fixture"),
        physical_metadata: metadata,
        logical_tags,
    }
}

async fn projection_fixture() -> (TestEnv, MitoEngine, MitoRegionRef) {
    let mut env = TestEnv::with_prefix("prepared-projection").await;
    let engine = env
        .create_engine(MitoConfig {
            schedule_compaction_after_edit: false,
            min_compaction_interval: Duration::from_secs(3600),
            experimental_series_index_maintenance_interval: Duration::from_secs(3600),
            ..Default::default()
        })
        .await;
    let rule = partition::expr::col("tag_2").eq(Value::from("z"));
    let mut create = crate::test_util::CreateRequestBuilder::new()
        .tag_num(3)
        .field_num(1)
        .insert_option("primary_key_encoding", "sparse")
        .insert_option("sst_format", "narthex")
        .partition_expr_json(Some(rule.as_json_str().unwrap()))
        .build();
    let reserved = sst_region_metadata_with_encoding(PrimaryKeyEncoding::Sparse);
    create
        .column_metadatas
        .splice(0..0, reserved.column_metadatas.into_iter().take(2));
    create
        .primary_key
        .splice(0..0, reserved.primary_key.into_iter().take(2));
    let id = store_api::storage::RegionId::new(44, 0);
    engine
        .handle_request(id, RegionRequest::Create(create))
        .await
        .unwrap();
    let region = engine.get_region(id).unwrap();
    let metadata = region.metadata();
    for (table_id, tsid, tags, timestamp) in [
        (10u32, 1u64, ["x", "y", "z"], 1000i64),
        (10, 2, ["x", "w", "z"], 2000),
        (10, 3, ["x", "absent", "z"], 3000),
        (10, 4, ["x", "w", "other"], 3500),
        (11, 1, ["x", "w", "z"], 4000),
    ] {
        let key = new_sparse_primary_key(&tags, &metadata, table_id, tsid);
        engine
            .handle_request(
                region.region_id,
                crate::test_util::sparse_metric_put(key, timestamp, Some(1.0)),
            )
            .await
            .unwrap();
    }
    flush_region(&engine, region.region_id, None).await;
    build(&engine, &region).await;
    (env, engine, region)
}

fn projection_scan_input(
    region: &MitoRegionRef,
    predicate: Vec<datafusion_expr::Expr>,
) -> ScanInput {
    let version = region.version();
    let mapper = FlatProjectionMapper::new(
        &version.metadata,
        0..version.metadata.column_metadatas.len(),
    )
    .unwrap();
    ScanInput::builder(region.access_layer.clone(), mapper)
        .with_files(
            version
                .ssts
                .levels()
                .iter()
                .flat_map(|level| level.files())
                .cloned()
                .collect(),
        )
        .with_merge_mode(version.options.merge_mode())
        .with_narthex_format(version.options.sst_format == Some(crate::sst::FormatType::Narthex))
        .with_narthex_series_indexes(version.ssts.series_indexes().values().cloned().collect())
        .with_predicate(PredicateGroup::new(&version.metadata, &predicate).unwrap())
        .build()
}

fn metric_id(chunk: &RawSeriesChunk) -> (u32, u64) {
    match &chunk.identity {
        SeriesIdentity::Metric(id) => (id.table_id, id.tsid),
        other => panic!("expected metric identity, got {other:?}"),
    }
}

#[tokio::test]
async fn narrow_primary_key_binding_keeps_filter_and_partition_dependencies() {
    use datafusion_expr::Expr;

    let (_env, engine, region) = projection_fixture().await;
    let matcher = Expr::Not(Box::new(col("tag_1").eq(lit("absent"))));
    let mut scan = SeriesScan::new(projection_scan_input(&region, vec![matcher]));
    scan.set_logical_region(true);
    let binding = narrowed_labels(scan.metadata(), &["tag_0"]);
    let ctx = QueryScanContext::default();
    let metrics = ExecutionPlanMetricsSet::new();
    let stream = scan
        .scan_series_partition(&ctx, &metrics, 0, &binding)
        .unwrap()
        .unwrap();
    let chunks = stream.try_collect::<Vec<_>>().await.unwrap();
    assert_eq!(3, chunks.len());
    for chunk in &chunks {
        assert_eq!(1, chunk.time.len());
        let labels = chunk
            .metric
            .as_ref()
            .expect("bound raw series carry labels");
        assert_eq!(labels.name(), Some("fixture"));
        assert_eq!(labels.tags().len(), 1);
        assert_eq!(labels.get("tag_0"), Some("x"));
        assert_eq!(labels.get("tag_1"), None);
        assert_eq!(labels.get("tag_2"), None);
    }
    let mut identities = chunks
        .iter()
        .map(|chunk| {
            let (table_id, tsid) = metric_id(chunk);
            (table_id, tsid, chunk.time.timestamp(0).unwrap())
        })
        .collect::<Vec<_>>();
    identities.sort_unstable();
    assert_eq!(
        identities,
        [(10u32, 1u64, 1000i64), (10, 2, 2000), (11, 1, 4000)]
    );
    engine.stop().await.unwrap();
}
