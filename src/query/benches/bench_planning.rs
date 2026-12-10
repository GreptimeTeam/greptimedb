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

//! Planning benchmark for distributed region pruning.
//!
//! Run with debug logging disabled so per-plan debug logs do not dominate:
//! `UNITTEST_LOG_LEVEL=error cargo bench -p query --features testing --bench bench_planning`

use std::collections::HashMap;
use std::hint::black_box;
use std::sync::Arc;

use api::v1::region::{RemoteDynFilterUnregister, RemoteDynFilterUpdate};
use async_trait::async_trait;
use catalog::memory::MemoryCatalogManager;
use catalog::{CatalogManagerRef, RegisterTableRequest};
use common_catalog::consts::{DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME};
use common_meta::cache::new_table_route_cache;
use common_meta::key::TableMetadataManager;
use common_meta::key::table_route::TableRouteValue;
use common_meta::kv_backend::memory::MemoryKvBackend;
use common_meta::rpc::router::{Region, RegionRoute};
use common_query::request::QueryRequest;
use common_recordbatch::SendableRecordBatchStream;
use criterion::{Criterion, criterion_group, criterion_main};
use datafusion::datasource::DefaultTableSource;
use datafusion_expr::{LogicalPlan, LogicalPlanBuilder, col as df_col, lit};
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::{ColumnSchema, Schema};
use datatypes::value::Value;
use moka::future::CacheBuilder;
use partition::cache::new_partition_info_cache;
use partition::expr::col as partition_col;
use partition::manager::PartitionRuleManager;
use query::dist_plan::DistExtensionPlanner;
use query::region_query::{RegionQueryHandler, RegionQueryTarget};
use session::ReadPreference;
use store_api::storage::RegionId;
use table::metadata::{TableInfo, TableInfoBuilder, TableMeta, TableType};
use table::table::adapter::DfTableProviderAdapter;
use table::table_name::TableName;
use table::test_util::EmptyTable;

const TABLE_ID: u32 = 4096;
const REGION_COUNT: usize = 2048;
const STEP: u64 = 10;
const SELECTIVE_REGION_COUNT: usize = 32;
const WARMUP_CALLS: usize = 3;

struct UnusedRegionQueryHandler;

#[async_trait]
impl RegionQueryHandler for UnusedRegionQueryHandler {
    async fn select_target(
        &self,
        _read_preference: ReadPreference,
        _region_id: RegionId,
    ) -> query::error::Result<RegionQueryTarget> {
        unreachable!("get_regions does not select region query targets")
    }

    async fn do_get(
        &self,
        _target: &RegionQueryTarget,
        _request: QueryRequest,
    ) -> query::error::Result<SendableRecordBatchStream> {
        unreachable!("get_regions does not query regions")
    }

    async fn handle_remote_dyn_filter_update(
        &self,
        _target: &RegionQueryTarget,
        _query_id: String,
        _update: RemoteDynFilterUpdate,
    ) -> query::error::Result<()> {
        unreachable!("get_regions does not update dynamic filters")
    }

    async fn handle_remote_dyn_filter_unregister(
        &self,
        _target: &RegionQueryTarget,
        _query_id: String,
        _unregister: RemoteDynFilterUnregister,
    ) -> query::error::Result<()> {
        unreachable!("get_regions does not unregister dynamic filters")
    }
}

fn table_info() -> TableInfo {
    let schema = Arc::new(Schema::new(vec![
        ColumnSchema::new("id", ConcreteDataType::uint64_datatype(), false),
        ColumnSchema::new("value", ConcreteDataType::uint64_datatype(), true),
    ]));
    let meta = TableMeta {
        schema,
        primary_key_indices: vec![0],
        value_indices: vec![1],
        engine: "mito".to_string(),
        next_column_id: 2,
        options: Default::default(),
        created_on: Default::default(),
        updated_on: Default::default(),
        partition_key_indices: vec![0],
        column_ids: vec![0, 1],
    };
    TableInfoBuilder::default()
        .table_id(TABLE_ID)
        .table_version(0)
        .name("bench".to_string())
        .catalog_name(DEFAULT_CATALOG_NAME.to_string())
        .schema_name(DEFAULT_SCHEMA_NAME.to_string())
        .desc(None)
        .table_type(TableType::Base)
        .meta(meta)
        .build()
        .unwrap()
}

fn region_routes() -> Vec<RegionRoute> {
    (0..REGION_COUNT)
        .map(|index| {
            let lower = index as u64 * STEP;
            let upper = lower + STEP;
            let expression = if index == 0 {
                partition_col("id").lt(Value::UInt64(upper))
            } else if index + 1 == REGION_COUNT {
                partition_col("id").gt_eq(Value::UInt64(lower))
            } else {
                partition_col("id")
                    .gt_eq(Value::UInt64(lower))
                    .and(partition_col("id").lt(Value::UInt64(upper)))
            };
            RegionRoute {
                region: Region {
                    id: RegionId::new(TABLE_ID, index as u32 + 1),
                    partition_expr: expression.as_json_str().unwrap(),
                    ..Default::default()
                },
                ..Default::default()
            }
        })
        .collect()
}

fn plan(table_info: &TableInfo, filter: datafusion_expr::Expr) -> LogicalPlan {
    let table = EmptyTable::from_table_info(table_info);
    let table_source = Arc::new(DefaultTableSource::new(Arc::new(
        DfTableProviderAdapter::new(table),
    )));
    LogicalPlanBuilder::scan_with_filters("bench", table_source, None, vec![])
        .unwrap()
        .filter(filter)
        .unwrap()
        .build()
        .unwrap()
}

struct PlanningBench {
    planner: DistExtensionPlanner,
    table_name: TableName,
    point: LogicalPlan,
    selective: LogicalPlan,
    broad: LogicalPlan,
}

async fn setup() -> PlanningBench {
    let physical_info = table_info();
    let plan_table_info = physical_info.clone();
    let table = EmptyTable::from_table_info(&physical_info);
    let catalog_manager = MemoryCatalogManager::with_default_setup();
    let registered_info = table.table_info();
    catalog_manager
        .register_table_sync(RegisterTableRequest {
            catalog: registered_info.catalog_name.clone(),
            schema: registered_info.schema_name.clone(),
            table_name: registered_info.name.clone(),
            table_id: registered_info.table_id(),
            table,
        })
        .unwrap();

    let backend = Arc::new(MemoryKvBackend::default());
    let metadata_manager = TableMetadataManager::new(backend.clone());
    metadata_manager
        .create_table_metadata(
            physical_info,
            TableRouteValue::physical(region_routes()),
            HashMap::new(),
        )
        .await
        .unwrap();

    let table_route_cache = Arc::new(new_table_route_cache(
        "planning-bench-routes".to_string(),
        CacheBuilder::new(16).build(),
        backend.clone(),
    ));
    let partition_info_cache = Arc::new(new_partition_info_cache(
        "planning-bench-partitions".to_string(),
        CacheBuilder::new(16).build(),
        table_route_cache.clone(),
    ));
    let partition_rule_manager = Arc::new(PartitionRuleManager::new(
        backend,
        table_route_cache,
        partition_info_cache,
    ));
    let catalog_manager: CatalogManagerRef = catalog_manager;
    let planner = DistExtensionPlanner::new(
        catalog_manager,
        partition_rule_manager,
        Arc::new(UnusedRegionQueryHandler),
        false,
    );

    let table_name = TableName::new(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, "bench");
    let point = plan(&plan_table_info, df_col("id").eq(lit(42u64)));
    let selective = plan(
        &plan_table_info,
        df_col("id")
            .gt_eq(lit(0u64))
            .and(df_col("id").lt(lit((SELECTIVE_REGION_COUNT as u64) * STEP))),
    );
    let broad = plan(&plan_table_info, df_col("id").gt_eq(lit(0u64)));

    // Warm the table-route and partition-info caches before Criterion starts.
    for _ in 0..WARMUP_CALLS {
        let (regions, disjoint) = planner
            .get_regions_for_benchmark(&table_name, &point)
            .await
            .unwrap();
        assert_eq!(1, regions.len());
        assert!(disjoint, "point plan should be series-disjoint");
        let (regions, disjoint) = planner
            .get_regions_for_benchmark(&table_name, &selective)
            .await
            .unwrap();
        assert_eq!(SELECTIVE_REGION_COUNT, regions.len());
        assert!(disjoint, "selective plan should be series-disjoint");
        let (regions, disjoint) = planner
            .get_regions_for_benchmark(&table_name, &broad)
            .await
            .unwrap();
        assert_eq!(REGION_COUNT, regions.len());
        assert!(disjoint, "broad plan should be series-disjoint");
    }

    PlanningBench {
        planner,
        table_name,
        point,
        selective,
        broad,
    }
}

fn bench_planning(criterion: &mut Criterion) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let ctx = rt.block_on(setup());
    let mut group = criterion.benchmark_group("region_pruning_planning");

    for (label, plan) in [
        ("point_1_region", &ctx.point),
        ("selective_32_regions", &ctx.selective),
        ("broad_2048_regions", &ctx.broad),
    ] {
        group.bench_function(label, |b| {
            b.to_async(&rt).iter(|| async {
                let result = ctx
                    .planner
                    .get_regions_for_benchmark(&ctx.table_name, plan)
                    .await
                    .unwrap();
                black_box(result);
            });
        });
    }

    group.finish();
}

criterion_group!(benches, bench_planning);
criterion_main!(benches);
