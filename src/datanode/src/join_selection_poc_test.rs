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

//! Step 1 PoC verification: single-engine (`DummyTableProvider`, `with_dist_planner = false`)
//! `HashJoinExec` build-side selection driven by Mito memory-resident scan row estimates.

use std::sync::Arc;
use std::time::Duration;

use api::v1::helper::row;
use api::v1::value::ValueData;
use api::v1::{Row, Rows, SemanticType};
use datafusion::catalog::{
    CatalogProvider, CatalogProviderList, MemoryCatalogProvider, MemoryCatalogProviderList,
    MemorySchemaProvider, SchemaProvider, TableProvider,
};
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::context::{SessionState, TaskContext};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::join_selection::JoinSelection;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::{ExecutionPlan, StatisticsArgs, StatisticsContext, collect};
use datafusion_common::stats::Precision;
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::ColumnSchema;
use mito2::config::MitoConfig;
use mito2::engine::MitoEngine;
use mito2::manifest::action::RegionEdit;
use mito2::sst::file::RegionFileId;
use mito2::sst::location::sst_file_path;
use mito2::test_util::{TestEnv, flush_region, put_rows, rows_schema};
use query::QueryEngineFactory;
use query::dummy_catalog::{DummyCatalogManager, DummyTableProvider};
use query::options::QueryOptions;
use store_api::metadata::ColumnMetadata;
use store_api::region_engine::{RegionEngine, RegionEngineRef};
use store_api::region_request::{PathType, RegionCreateRequest, RegionRequest};
use store_api::storage::{FileId, RegionId};
use table::table::scan::RegionScanExec;

async fn wait_for_all_decoded_footers(engine: &MitoEngine, region_id: RegionId) {
    let files = engine.region_file_metas(region_id);
    assert!(!files.is_empty(), "expected flushed SSTs for {region_id}");
    for file in files {
        wait_for_decoded_footer(engine, file.file_id()).await;
    }
}

async fn wait_for_decoded_footer(engine: &MitoEngine, file_id: RegionFileId) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if engine
                .cache_manager()
                .get_parquet_meta_data_from_mem_cache(file_id)
                .await
                .is_some()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("decoded footer cache should populate after flush");
}

fn build_events_create_request(
    table_dir: &str,
    join_key_semantic: SemanticType,
    join_key_nullable: bool,
) -> RegionCreateRequest {
    let primary_key = if join_key_semantic == SemanticType::Tag {
        vec![0]
    } else {
        Vec::new()
    };
    let mut options = std::collections::HashMap::new();
    options.insert("append_mode".to_string(), "true".to_string());
    RegionCreateRequest {
        engine: "mito".to_string(),
        column_metadatas: vec![
            ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "device_id",
                    ConcreteDataType::int64_datatype(),
                    join_key_nullable,
                ),
                semantic_type: join_key_semantic,
                column_id: 0,
            },
            ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "payload",
                    ConcreteDataType::string_datatype(),
                    true,
                ),
                semantic_type: SemanticType::Field,
                column_id: 1,
            },
            ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "status",
                    ConcreteDataType::int64_datatype(),
                    true,
                ),
                semantic_type: SemanticType::Field,
                column_id: 2,
            },
            ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 3,
            },
        ],
        primary_key,
        options,
        table_dir: table_dir.to_string(),
        path_type: PathType::Bare,
        partition_expr_json: None,
        requirements: Default::default(),
    }
}

fn build_devices_create_request(
    table_dir: &str,
    join_key_semantic: SemanticType,
    join_key_nullable: bool,
) -> RegionCreateRequest {
    let primary_key = if join_key_semantic == SemanticType::Tag {
        vec![0]
    } else {
        Vec::new()
    };
    let mut options = std::collections::HashMap::new();
    options.insert("append_mode".to_string(), "true".to_string());
    RegionCreateRequest {
        engine: "mito".to_string(),
        column_metadatas: vec![
            ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "device_id",
                    ConcreteDataType::int64_datatype(),
                    join_key_nullable,
                ),
                semantic_type: join_key_semantic,
                column_id: 0,
            },
            ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "model",
                    ConcreteDataType::string_datatype(),
                    true,
                ),
                semantic_type: SemanticType::Field,
                column_id: 1,
            },
            ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 2,
            },
        ],
        primary_key,
        options,
        table_dir: table_dir.to_string(),
        path_type: PathType::Bare,
        partition_expr_json: None,
        requirements: Default::default(),
    }
}

fn build_event_rows(items: impl IntoIterator<Item = (i64, i64)>) -> Vec<Row> {
    items
        .into_iter()
        .map(|(device_id, ts_ms)| {
            row(vec![
                ValueData::I64Value(device_id),
                ValueData::StringValue("evt".to_string()),
                ValueData::I64Value(200),
                ValueData::TimestampMillisecondValue(ts_ms),
            ])
        })
        .collect()
}

fn build_device_rows(count: i64) -> Vec<Row> {
    (0..count)
        .map(|d| {
            row(vec![
                ValueData::I64Value(d),
                ValueData::StringValue("mdl".to_string()),
                ValueData::TimestampMillisecondValue(0),
            ])
        })
        .collect()
}

async fn make_dummy_provider(engine: &MitoEngine, region_id: RegionId) -> Arc<dyn TableProvider> {
    let region_engine: RegionEngineRef = Arc::new(engine.clone());
    let metadata = engine.get_metadata(region_id).await.unwrap();
    Arc::new(DummyTableProvider::new(region_id, region_engine, metadata))
}

fn build_session_state(tables: Vec<(&str, Arc<dyn TableProvider>)>) -> SessionState {
    let query_engine = QueryEngineFactory::new(
        DummyCatalogManager::arc(),
        None,
        None,
        None,
        None,
        false, // with_dist_planner = false
        QueryOptions {
            parallelism: 4,
            ..Default::default()
        },
    )
    .query_engine();

    let schema_provider = Arc::new(MemorySchemaProvider::new());
    for (name, provider) in tables {
        schema_provider
            .register_table(name.to_string(), provider)
            .unwrap();
    }
    let catalog_provider = Arc::new(MemoryCatalogProvider::new());
    catalog_provider
        .register_schema("public", schema_provider)
        .unwrap();
    let catalog_list = Arc::new(MemoryCatalogProviderList::new());
    catalog_list.register_catalog("greptime".to_string(), catalog_provider);

    let mut base_state = query_engine.engine_state().session_state();
    *base_state.config_mut() = base_state
        .config()
        .clone()
        .with_default_catalog_and_schema("greptime", "public")
        .with_target_partitions(4)
        .with_repartition_joins(true);
    let opts = base_state.config_mut().options_mut();
    opts.optimizer.prefer_hash_join = true;
    opts.optimizer.hash_join_single_partition_threshold_rows = 131_072;
    opts.optimizer.hash_join_single_partition_threshold = 1024 * 1024;
    opts.optimizer.enable_dynamic_filter_pushdown = true;

    SessionStateBuilder::new_from_existing(base_state)
        .with_catalog_list(catalog_list)
        .build()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ScanSide {
    Events,
    Devices,
}

struct JoinInspection {
    pre_mode: PartitionMode,
    pre_left_side: ScanSide,
    pre_right_side: ScanSide,
    pre_left_rows: Precision<usize>,
    pre_right_rows: Precision<usize>,
    pre_left_bytes: Precision<usize>,
    pre_right_bytes: Precision<usize>,
    post_mode: PartitionMode,
    post_build_side: ScanSide,
    post_probe_side: ScanSide,
    post_build_scan_rows: Precision<usize>,
    post_probe_scan_rows: Precision<usize>,
    executed_rows: usize,
}

fn find_hash_join(plan: &Arc<dyn ExecutionPlan>) -> &HashJoinExec {
    if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
        return join;
    }
    for child in plan.children() {
        if let Some(join) = try_find_hash_join(child) {
            return join;
        }
    }
    panic!("HashJoinExec not found in physical plan");
}

fn try_find_hash_join(plan: &Arc<dyn ExecutionPlan>) -> Option<&HashJoinExec> {
    if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
        return Some(join);
    }
    for child in plan.children() {
        if let Some(join) = try_find_hash_join(child) {
            return Some(join);
        }
    }
    None
}

fn find_region_scan(plan: &Arc<dyn ExecutionPlan>) -> &RegionScanExec {
    if let Some(scan) = plan.downcast_ref::<RegionScanExec>() {
        return scan;
    }
    for child in plan.children() {
        if let Some(scan) = try_find_region_scan(child) {
            return scan;
        }
    }
    panic!("RegionScanExec not found in join child subtree");
}

fn try_find_region_scan(plan: &Arc<dyn ExecutionPlan>) -> Option<&RegionScanExec> {
    if let Some(scan) = plan.downcast_ref::<RegionScanExec>() {
        return Some(scan);
    }
    for child in plan.children() {
        if let Some(scan) = try_find_region_scan(child) {
            return Some(scan);
        }
    }
    None
}

fn classify_scan_side(scan: &RegionScanExec) -> ScanSide {
    if scan.schema().column_with_name("payload").is_some() {
        ScanSide::Events
    } else if scan.schema().column_with_name("model").is_some() {
        ScanSide::Devices
    } else {
        panic!("unexpected RegionScanExec schema: {:?}", scan.schema());
    }
}

fn whole_plan_stats(plan: &Arc<dyn ExecutionPlan>) -> Arc<datafusion_common::Statistics> {
    StatisticsContext::new()
        .compute(plan.as_ref(), &StatisticsArgs::new())
        .unwrap()
}

fn whole_scan_stats(scan: &RegionScanExec) -> Arc<datafusion_common::Statistics> {
    StatisticsContext::new()
        .compute(scan, &StatisticsArgs::new())
        .unwrap()
}

async fn plan_and_execute_join(state: &SessionState, sql: &str) -> JoinInspection {
    let logical = state.create_logical_plan(sql).await.unwrap();
    let analyzed = state
        .analyzer()
        .execute_and_check(logical, state.config_options(), |_, _| {})
        .unwrap();
    let optimized_logical = state
        .optimizer()
        .optimize(analyzed, state, |_, _| {})
        .unwrap();

    // Build initial unoptimized physical plan, then step through GreptimeDB's real physical
    // optimizer rules so we can inspect the exact inputs right before `JoinSelection`.
    let unopt_state = SessionStateBuilder::new_from_existing(state.clone())
        .with_physical_optimizer_rules(Vec::new())
        .build();
    let mut plan = unopt_state
        .query_planner()
        .create_physical_plan(&optimized_logical, &unopt_state)
        .await
        .unwrap();

    let join_selection_name = JoinSelection::new().name().to_string();
    let mut pre_snapshot = None;
    for rule in state.physical_optimizers() {
        if rule.name() == join_selection_name {
            let join = find_hash_join(&plan);
            let left_stats = whole_plan_stats(join.left());
            let right_stats = whole_plan_stats(join.right());
            pre_snapshot = Some((
                *join.partition_mode(),
                classify_scan_side(find_region_scan(join.left())),
                classify_scan_side(find_region_scan(join.right())),
                left_stats.num_rows,
                right_stats.num_rows,
                left_stats.total_byte_size,
                right_stats.total_byte_size,
            ));
        }
        plan = rule.optimize(plan, state.config_options()).unwrap();
    }

    let (
        pre_mode,
        pre_left_side,
        pre_right_side,
        pre_left_rows,
        pre_right_rows,
        pre_left_bytes,
        pre_right_bytes,
    ) = pre_snapshot.expect("JoinSelection rule must run in physical optimizer pipeline");

    let post_join = find_hash_join(&plan);
    let post_mode = *post_join.partition_mode();
    let build_scan = find_region_scan(post_join.left());
    let probe_scan = find_region_scan(post_join.right());
    let post_build_side = classify_scan_side(build_scan);
    let post_probe_side = classify_scan_side(probe_scan);
    let post_build_scan_rows = whole_scan_stats(build_scan).num_rows;
    let post_probe_scan_rows = whole_scan_stats(probe_scan).num_rows;

    let task_ctx = Arc::new(TaskContext::from(state));
    let batches = collect(plan, task_ctx).await.unwrap();
    let executed_rows = batches.iter().map(|b| b.num_rows()).sum();

    JoinInspection {
        pre_mode,
        pre_left_side,
        pre_right_side,
        pre_left_rows,
        pre_right_rows,
        pre_left_bytes,
        pre_right_bytes,
        post_mode,
        post_build_side,
        post_probe_side,
        post_build_scan_rows,
        post_probe_scan_rows,
        executed_rows,
    }
}

#[tokio::test]
async fn test_step1_wide_narrow_and_skewed_window_join_build_side_flip() {
    let mut env = TestEnv::new().await;
    // Default `MitoConfig` uses `Flat` SST (`default_flat_format = true`), where tag columns ARE
    // stored as physical Parquet columns with per-column `null_count` statistics!
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: true,
            experimental_metadata_aggr: false,
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;

    let events_region = RegionId::new(100, 1);
    let devices_region = RegionId::new(101, 1);
    let skewed_region = RegionId::new(102, 1);

    // 1. Uniform `events`: 10,000 rows over `[0, 10_000) ms` (10s), explicit `NOT NULL` join key.
    let events_create = build_events_create_request("events", SemanticType::Tag, false);
    let events_schema = rows_schema(&events_create);
    engine
        .handle_request(events_region, RegionRequest::Create(events_create))
        .await
        .unwrap();
    put_rows(
        &engine,
        events_region,
        Rows {
            schema: events_schema.clone(),
            rows: build_event_rows((0..10_000i64).map(|i| (i % 1000, i))),
        },
    )
    .await;
    flush_region(&engine, events_region, None).await;
    wait_for_all_decoded_footers(&engine, events_region).await;

    // 2. `devices`: 1,000 rows, explicit `NOT NULL` join key.
    let devices_create = build_devices_create_request("devices", SemanticType::Tag, false);
    let devices_schema = rows_schema(&devices_create);
    engine
        .handle_request(devices_region, RegionRequest::Create(devices_create))
        .await
        .unwrap();
    put_rows(
        &engine,
        devices_region,
        Rows {
            schema: devices_schema,
            rows: build_device_rows(1000),
        },
    )
    .await;
    flush_region(&engine, devices_region, None).await;
    wait_for_all_decoded_footers(&engine, devices_region).await;

    // 3. Skewed `events_skewed`: two independent flushes producing 2 SSTs:
    //    - SST 1: 9,000 rows in `[0, 10) ms`
    //    - SST 2: 1,000 rows in `[10, 9991] ms`
    let skewed_create = build_events_create_request("events_skewed", SemanticType::Tag, false);
    let skewed_schema = rows_schema(&skewed_create);
    engine
        .handle_request(skewed_region, RegionRequest::Create(skewed_create))
        .await
        .unwrap();
    put_rows(
        &engine,
        skewed_region,
        Rows {
            schema: skewed_schema.clone(),
            rows: build_event_rows((0..9_000i64).map(|i| (i % 1000, i % 10))),
        },
    )
    .await;
    flush_region(&engine, skewed_region, None).await;
    put_rows(
        &engine,
        skewed_region,
        Rows {
            schema: skewed_schema,
            rows: build_event_rows((0..1_000i64).map(|i| (i, 10 + i * 9))),
        },
    )
    .await;
    flush_region(&engine, skewed_region, None).await;
    assert_eq!(engine.region_file_metas(skewed_region).len(), 2);
    wait_for_all_decoded_footers(&engine, skewed_region).await;

    let state = build_session_state(vec![
        ("events", make_dummy_provider(&engine, events_region).await),
        (
            "devices",
            make_dummy_provider(&engine, devices_region).await,
        ),
        (
            "events_skewed",
            make_dummy_provider(&engine, skewed_region).await,
        ),
    ]);

    // Case 1: 10s wide window (`events ~ Inexact(10000)` vs `devices = Exact(1000)`):
    // `devices` must be selected as `HashJoinExec::left()` (build side).
    let wide = plan_and_execute_join(
        &state,
        "SELECT e.device_id, e.payload, d.model \
         FROM events e JOIN devices d ON e.device_id = d.device_id \
         WHERE e.ts >= '1970-01-01T00:00:00.000' AND e.ts < '1970-01-01T00:00:10.000'",
    )
    .await;
    assert_eq!(wide.pre_mode, PartitionMode::Auto);
    assert_eq!(wide.pre_left_side, ScanSide::Events);
    assert_eq!(wide.pre_right_side, ScanSide::Devices);
    assert_eq!(wide.pre_left_rows, Precision::Inexact(10_000));
    assert_eq!(wide.pre_right_rows, Precision::Exact(1_000));
    assert_eq!(wide.pre_left_bytes, Precision::Absent);
    assert_eq!(wide.pre_right_bytes, Precision::Absent);
    assert_eq!(wide.post_mode, PartitionMode::CollectLeft);
    assert_eq!(wide.post_build_side, ScanSide::Devices);
    assert_eq!(wide.post_probe_side, ScanSide::Events);
    assert_eq!(wide.post_build_scan_rows, Precision::Exact(1_000));
    assert_eq!(
        wide.post_probe_scan_rows,
        Precision::Absent,
        "Post-phase dynamic join filter pushdown must invalidate probe-side RegionScanExec statistics"
    );
    assert_eq!(wide.executed_rows, 10_000);

    // Case 2: 10ms narrow window (`events ~ Inexact(10)` vs `devices = Exact(1000)`):
    // `events` must flip to `HashJoinExec::left()` (build side)!
    let narrow = plan_and_execute_join(
        &state,
        "SELECT e.device_id, e.payload, d.model \
         FROM events e JOIN devices d ON e.device_id = d.device_id \
         WHERE e.ts >= '1970-01-01T00:00:00.000' AND e.ts < '1970-01-01T00:00:00.010'",
    )
    .await;
    assert_eq!(narrow.pre_mode, PartitionMode::Auto);
    assert_eq!(narrow.pre_left_rows, Precision::Inexact(10));
    assert_eq!(narrow.pre_right_rows, Precision::Exact(1_000));
    assert_eq!(narrow.pre_left_bytes, Precision::Absent);
    assert_eq!(narrow.pre_right_bytes, Precision::Absent);
    assert_eq!(narrow.post_mode, PartitionMode::CollectLeft);
    assert_eq!(narrow.post_build_side, ScanSide::Events);
    assert_eq!(narrow.post_probe_side, ScanSide::Devices);
    assert_eq!(narrow.post_build_scan_rows, Precision::Inexact(10));
    assert_eq!(
        narrow.post_probe_scan_rows,
        Precision::Absent,
        "Post-phase dynamic join filter pushdown must invalidate probe-side devices statistics"
    );
    assert_eq!(narrow.executed_rows, 10);

    // Case 3: Dual-SST skewed 10ms window (`events_skewed ~ Inexact(9000)` vs `devices = Exact(1000)`):
    // Even though the query window is only 10ms, SST1 holds 9,000 rows in `[0, 10) ms`, so
    // `devices` (1,000 rows) must remain the build side!
    let skewed = plan_and_execute_join(
        &state,
        "SELECT e.device_id, e.payload, d.model \
         FROM events_skewed e JOIN devices d ON e.device_id = d.device_id \
         WHERE e.ts >= '1970-01-01T00:00:00.000' AND e.ts < '1970-01-01T00:00:00.010'",
    )
    .await;
    assert_eq!(skewed.pre_mode, PartitionMode::Auto);
    assert_eq!(skewed.pre_left_rows, Precision::Inexact(9_000));
    assert_eq!(skewed.pre_right_rows, Precision::Exact(1_000));
    assert_eq!(skewed.pre_left_bytes, Precision::Absent);
    assert_eq!(skewed.pre_right_bytes, Precision::Absent);
    assert_eq!(skewed.post_mode, PartitionMode::CollectLeft);
    assert_eq!(skewed.post_build_side, ScanSide::Devices);
    assert_eq!(skewed.post_probe_side, ScanSide::Events);
    assert_eq!(skewed.executed_rows, 9_000);

    // Case 4a: Unknown field predicate (`AND e.status > 100`) -> `events` falls back to `Absent`
    // (Note: `DummyTableProvider` marks field predicates `Inexact`, so `FilterExec` stays above
    // `RegionScanExec` while `status > 100` is also passed to `ScanRequest.filters`; verify
    // underlying `events` `RegionScanExec` publishes `Precision::Absent`).
    let unknown_field = plan_and_execute_join(
        &state,
        "SELECT e.device_id, e.payload, d.model \
         FROM events e JOIN devices d ON e.device_id = d.device_id \
         WHERE e.ts >= '1970-01-01T00:00:00.000' AND e.ts < '1970-01-01T00:00:00.010' \
           AND e.status > 100",
    )
    .await;
    assert_eq!(unknown_field.pre_left_rows, Precision::Absent);
    assert_eq!(unknown_field.pre_right_rows, Precision::Exact(1_000));
    assert_eq!(unknown_field.executed_rows, 10);

    // Case 4b: Legacy SST missing `num_rows` (`FileMeta.num_rows == 0`) -> `events` falls back to `Absent`.
    let orig_meta = engine.region_file_metas(events_region).remove(0);
    let mut legacy_meta = orig_meta.clone();
    legacy_meta.file_id = FileId::random();
    legacy_meta.num_rows = 0;
    let store = env.get_object_store().unwrap();
    store
        .copy(
            &sst_file_path("events", orig_meta.file_id(), PathType::Bare),
            &sst_file_path("events", legacy_meta.file_id(), PathType::Bare),
        )
        .await
        .unwrap();
    engine
        .edit_region(
            events_region,
            RegionEdit {
                files_to_remove: vec![orig_meta],
                files_to_add: vec![legacy_meta],
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let legacy = plan_and_execute_join(
        &state,
        "SELECT e.device_id, e.payload, d.model \
         FROM events e JOIN devices d ON e.device_id = d.device_id \
         WHERE e.ts >= '1970-01-01T00:00:00.000' AND e.ts < '1970-01-01T00:00:00.010'",
    )
    .await;
    assert_eq!(legacy.pre_left_rows, Precision::Absent);
    assert_eq!(legacy.pre_right_rows, Precision::Exact(1_000));
    assert_eq!(legacy.executed_rows, 10);

    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_step1_nullable_join_key_filter_null_join_keys_behavior() {
    let mut env = TestEnv::new().await;
    // Default `MitoConfig` uses `Flat` SST (`default_flat_format = true`), where tag columns ARE
    // stored as physical Parquet columns with per-column `null_count` statistics!
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: true,
            experimental_metadata_aggr: false,
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;

    let field_events_region = RegionId::new(200, 1);
    let field_devices_region = RegionId::new(201, 1);
    let tag_events_region = RegionId::new(202, 1);

    // Nullable `Field` join key with non-null data: resident decoded footer proves `null_count == 0`
    // by `ColumnId`, so `FilterNullJoinKeys`'s `device_id IS NOT NULL` preserves `Inexact(10)`
    // (Note: `DummyTableProvider` marks `Field` filters `Inexact`, placing a `FilterExec` over
    // `RegionScanExec`; `FilterExec::statistics_from_inputs` sees `null_count == Absent` on the
    // nullable Arrow column unless we inspect both `RegionScanExec` and the join outcome).
    let field_events_create =
        build_events_create_request("events_nullable_field", SemanticType::Field, true);
    let field_events_schema = rows_schema(&field_events_create);
    engine
        .handle_request(
            field_events_region,
            RegionRequest::Create(field_events_create),
        )
        .await
        .unwrap();
    put_rows(
        &engine,
        field_events_region,
        Rows {
            schema: field_events_schema,
            rows: build_event_rows((0..10_000i64).map(|i| (i % 1000, i))),
        },
    )
    .await;
    flush_region(&engine, field_events_region, None).await;
    wait_for_all_decoded_footers(&engine, field_events_region).await;

    let field_devices_create =
        build_devices_create_request("devices_not_null", SemanticType::Tag, false);
    let field_devices_schema = rows_schema(&field_devices_create);
    engine
        .handle_request(
            field_devices_region,
            RegionRequest::Create(field_devices_create),
        )
        .await
        .unwrap();
    put_rows(
        &engine,
        field_devices_region,
        Rows {
            schema: field_devices_schema,
            rows: build_device_rows(1000),
        },
    )
    .await;
    flush_region(&engine, field_devices_region, None).await;
    wait_for_all_decoded_footers(&engine, field_devices_region).await;

    // Nullable `Tag` join key in default `PrimaryKey` SST: `PrimaryKey` SST does not store
    // separate tag leaf columns, so `device_id IS NOT NULL` pushed as `Exact` into `ScanRequest`
    // cannot prove `null_count == 0` and safely falls back to `Precision::Absent`!
    let tag_events_create =
        build_events_create_request("events_nullable_tag", SemanticType::Tag, true);
    let tag_events_schema = rows_schema(&tag_events_create);
    engine
        .handle_request(tag_events_region, RegionRequest::Create(tag_events_create))
        .await
        .unwrap();
    put_rows(
        &engine,
        tag_events_region,
        Rows {
            schema: tag_events_schema,
            rows: build_event_rows((0..10_000i64).map(|i| (i % 1000, i))),
        },
    )
    .await;
    flush_region(&engine, tag_events_region, None).await;
    wait_for_all_decoded_footers(&engine, tag_events_region).await;

    let mut state = build_session_state(vec![
        (
            "events_field",
            make_dummy_provider(&engine, field_events_region).await,
        ),
        (
            "devices",
            make_dummy_provider(&engine, field_devices_region).await,
        ),
        (
            "events_tag",
            make_dummy_provider(&engine, tag_events_region).await,
        ),
    ]);
    // Explicitly enable DataFusion's `FilterNullJoinKeys` rule so `e.device_id IS NOT NULL`
    // is injected into the logical plan on every inner join over a nullable join key!
    state
        .config_mut()
        .options_mut()
        .optimizer
        .filter_null_join_keys = true;

    // Subcase A: Nullable `Field` join key (`FilterNullJoinKeys` injects `device_id IS NOT NULL`):
    // First verify `RegionScanExec` itself publishes `Precision::Inexact(10)` via resident footer
    // `null_count == 0` proof!
    {
        let logical = state
            .create_logical_plan(
                "SELECT e.device_id, e.payload, d.model \
                 FROM events_field e JOIN devices d ON e.device_id = d.device_id \
                 WHERE e.ts >= '1970-01-01T00:00:00.000' AND e.ts < '1970-01-01T00:00:00.010'",
            )
            .await
            .unwrap();
        let analyzed = state
            .analyzer()
            .execute_and_check(logical, state.config_options(), |_, _| {})
            .unwrap();
        let optimized_logical = state
            .optimizer()
            .optimize(analyzed, &state, |_, _| {})
            .unwrap();
        assert!(
            format!("{optimized_logical}").contains("IS NOT NULL"),
            "FilterNullJoinKeys must inject IS NOT NULL: {optimized_logical}"
        );
        let unopt_state = SessionStateBuilder::new_from_existing(state.clone())
            .with_physical_optimizer_rules(Vec::new())
            .build();
        let plan = unopt_state
            .query_planner()
            .create_physical_plan(&optimized_logical, &unopt_state)
            .await
            .unwrap();
        let join = find_hash_join(&plan);
        let events_scan = find_region_scan(join.left());
        assert_eq!(classify_scan_side(events_scan), ScanSide::Events);
        assert_eq!(
            whole_scan_stats(events_scan).num_rows,
            Precision::Inexact(10),
            "resident footer null_count == 0 proof must preserve Inexact(10) on RegionScanExec"
        );
    }
    let nullable_field = plan_and_execute_join(
        &state,
        "SELECT e.device_id, e.payload, d.model \
         FROM events_field e JOIN devices d ON e.device_id = d.device_id \
         WHERE e.ts >= '1970-01-01T00:00:00.000' AND e.ts < '1970-01-01T00:00:00.010'",
    )
    .await;
    assert_eq!(nullable_field.executed_rows, 10);

    // Subcase B: Nullable `Tag` join key in default `Flat` SST (`default_flat_format = true`):
    // `DummyTableProvider` pushes `IsNotNull(device_id)` as `Exact`, resident `Flat` footer proves
    // `null_count == 0` by `ColumnId`, and `JoinSelection` flips the build side to `events_tag`!
    let nullable_flat_tag = plan_and_execute_join(
        &state,
        "SELECT e.device_id, e.payload, d.model \
         FROM events_tag e JOIN devices d ON e.device_id = d.device_id \
         WHERE e.ts >= '1970-01-01T00:00:00.000' AND e.ts < '1970-01-01T00:00:00.010'",
    )
    .await;
    assert_eq!(nullable_flat_tag.pre_left_rows, Precision::Inexact(10));
    assert_eq!(nullable_flat_tag.pre_right_rows, Precision::Exact(1_000));
    assert_eq!(nullable_flat_tag.post_build_side, ScanSide::Events);
    assert_eq!(nullable_flat_tag.executed_rows, 10);

    // Subcase C: Nullable `Tag` join key in legacy `PrimaryKey` SST (`default_flat_format = false`):
    // `PrimaryKey` SST encodes tags inside `__primary_key` without standalone tag leaf `null_count`,
    // so `IsNotNull(device_id)` safely falls back to `Precision::Absent` and executes accurately.
    let mut pk_env = TestEnv::new().await;
    let pk_engine = pk_env
        .create_engine(MitoConfig {
            default_flat_format: false,
            experimental_metadata_aggr: false,
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;
    let pk_events_region = RegionId::new(203, 1);
    let pk_devices_region = RegionId::new(204, 1);
    let pk_events_create =
        build_events_create_request("events_pk_nullable_tag", SemanticType::Tag, true);
    let pk_events_schema = rows_schema(&pk_events_create);
    pk_engine
        .handle_request(pk_events_region, RegionRequest::Create(pk_events_create))
        .await
        .unwrap();
    put_rows(
        &pk_engine,
        pk_events_region,
        Rows {
            schema: pk_events_schema,
            rows: build_event_rows((0..10_000i64).map(|i| (i % 1000, i))),
        },
    )
    .await;
    flush_region(&pk_engine, pk_events_region, None).await;
    wait_for_all_decoded_footers(&pk_engine, pk_events_region).await;

    let pk_devices_create = build_devices_create_request("devices_pk", SemanticType::Tag, false);
    let pk_devices_schema = rows_schema(&pk_devices_create);
    pk_engine
        .handle_request(pk_devices_region, RegionRequest::Create(pk_devices_create))
        .await
        .unwrap();
    put_rows(
        &pk_engine,
        pk_devices_region,
        Rows {
            schema: pk_devices_schema,
            rows: build_device_rows(1000),
        },
    )
    .await;
    flush_region(&pk_engine, pk_devices_region, None).await;
    wait_for_all_decoded_footers(&pk_engine, pk_devices_region).await;

    let mut pk_state = build_session_state(vec![
        (
            "events_pk",
            make_dummy_provider(&pk_engine, pk_events_region).await,
        ),
        (
            "devices",
            make_dummy_provider(&pk_engine, pk_devices_region).await,
        ),
    ]);
    pk_state
        .config_mut()
        .options_mut()
        .optimizer
        .filter_null_join_keys = true;
    let pk_nullable = plan_and_execute_join(
        &pk_state,
        "SELECT e.device_id, e.payload, d.model \
         FROM events_pk e JOIN devices d ON e.device_id = d.device_id \
         WHERE e.ts >= '1970-01-01T00:00:00.000' AND e.ts < '1970-01-01T00:00:00.010'",
    )
    .await;
    assert_eq!(pk_nullable.pre_left_rows, Precision::Absent);
    assert_eq!(pk_nullable.pre_right_rows, Precision::Exact(1_000));
    assert_eq!(pk_nullable.executed_rows, 10);

    pk_engine.stop().await.unwrap();
    engine.stop().await.unwrap();
}
