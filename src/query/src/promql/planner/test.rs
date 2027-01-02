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

use crate::promql::planner::native::{
    MAX_DISCOVERED_SCANS, take_native_attempts, take_reported_decline,
};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use store_api::metric_engine_consts::PHYSICAL_TABLE_METADATA_KEY;

use catalog::memory::{MemoryCatalogManager, new_memory_catalog_manager};
use catalog::{CatalogManagerRef, RegisterTableRequest};
use common_base::Plugins;
use common_catalog::consts::{
    DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, FILE_ENGINE, METRIC_ENGINE, MITO_ENGINE,
};
use common_meta::cache::new_table_route_cache;
use common_meta::key::TableMetadataManager;
use common_meta::key::table_route::{TableRouteKey, TableRouteValue};
use common_meta::kv_backend::KvBackendRef;
use common_meta::kv_backend::memory::MemoryKvBackend;
use common_meta::rpc::router::{Region, RegionRoute};
use common_meta::rpc::store::PutRequest;
use common_query::native_histogram::{
    CUSTOM_BUCKETS_SCHEMA, CounterResetHint, NativeHistogram, build_histogram_array,
};
use common_query::prelude::{greptime_native_histogram, greptime_timestamp, greptime_value};
use common_query::prometheus::PROMETHEUS_STALE_NAN_BITS;
use common_query::test_util::DummyDecoder;
use common_recordbatch::RecordBatch as GreptimeRecordBatch;
use common_time::Timestamp;
use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int32Array, Int64Array, StringArray,
    TimestampMillisecondArray,
};
use datafusion::arrow::datatypes::{Field, Schema as ArrowSchema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::{CatalogProvider, MemoryCatalogProvider, MemorySchemaProvider};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::datasource::{MemTable, provider_as_source};
use datafusion::execution::context::SessionContext;
use datafusion::logical_expr::{Distinct, Extension, UserDefinedLogicalNodeCore, col};
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::{ColumnSchema, Schema, is_metric_name_field};
use datatypes::series::frame::{FrameContent, FrameLabelMode, SeriesFrameDeclaration};
use datatypes::series::{OMITTED_LABELS_DIGEST, SeriesOrdering};
use datatypes::value::Value;
use moka::future::CacheBuilder;
use partition::cache::new_partition_info_cache;
use partition::expr::{Operand, PartitionExpr, RestrictedOp, col as partition_col};
use partition::manager::PartitionRuleManager;
use promql::extension_plan::FieldKind;
use promql::extension_plan::{
    FrameRedeclare, FusedSeries, HistogramFold, InputLocality, RawSeriesSource, input_locality,
};
use promql::native::plan::{
    AggregateKind, AggregateStage, BoundVectorOp, Grouping, NativeExpr, NativeNode, NativeType,
    ParameterizedOp, unifies_its_own_contributions,
};
use promql::raw_time::RawTimeUnit;
use promql::vector_match::{Cardinality, FillValues, MatchingLabels};
use promql_parser::label::{Labels, METRIC_NAME};
use promql_parser::parser;
use session::context::{MetricDiscoveryScope, QueryContext, QueryContextRef};
use store_api::storage::RegionId;
use substrait::{DFLogicalSubstraitConvertor, SubstraitPlan};
use table::Table;
use table::metadata::{FilterPushDownType, TableInfo, TableInfoBuilder, TableMetaBuilder};
use table::test_util::{EmptyTable, MemTable as GreptimeMemTable};

use super::*;
use crate::QueryEngineContext;
use crate::dist_plan::MergeScanLogicalPlan;
use crate::options::QueryOptions;
use crate::parser::QueryLanguageParser;
use crate::query_engine::DefaultSerializer;

mod delta;

fn find_instant_manipulate(plan: &LogicalPlan) -> Option<&InstantManipulate> {
    if let LogicalPlan::Extension(Extension { node }) = plan
        && let Some(instant_manipulate) = node.as_any().downcast_ref::<InstantManipulate>()
    {
        return Some(instant_manipulate);
    }

    plan.inputs().into_iter().find_map(find_instant_manipulate)
}

async fn build_set_operator_test_planner() -> PromPlanner {
    PromPlanner {
        table_provider: build_test_table_provider_with_fields(
            &[(DEFAULT_SCHEMA_NAME.to_string(), "dummy".to_string())],
            &[],
        )
        .await,
        ctx: PromPlannerContext::default(),
        promql_annotations: None,
        native_fused: false,
        native_binary_offer: true,
    }
}

#[tokio::test]
async fn binary_join_pairs_differently_named_time_columns() {
    let planner = build_set_operator_test_planner().await;
    let left = LogicalPlanBuilder::from(scan(&job_source("a", DirectOrValue::Float64(1.0))))
        .project([col("ts").alias("event_ts"), col("job"), col("v")])
        .unwrap()
        .build()
        .unwrap();
    let right = scan(&job_source("b", DirectOrValue::Float64(2.0)));
    let mut lhs = direct_or_context("a", &["job"], "v");
    lhs.time_index_column = Some("event_ts".to_string());
    let rhs = direct_or_context("b", &["job"], "v");
    let plan = planner
        .join_on_non_field_columns(
            left,
            right,
            "lhs".into(),
            "rhs".into(),
            lhs.time_index_column.clone(),
            rhs.time_index_column.clone(),
            false,
            &None,
            &lhs,
            &rhs,
        )
        .unwrap();
    let LogicalPlan::Join(join) = plan else {
        panic!("expected an inner join");
    };
    assert_eq!(join.on.len(), 2);
    assert!(join.on.contains(&(col("lhs.event_ts"), col("rhs.ts"))));
    assert!(join.on.contains(&(col("lhs.job"), col("rhs.job"))));
}

fn build_query_engine_state() -> QueryEngineState {
    QueryEngineState::new(
        new_memory_catalog_manager().unwrap(),
        None,
        None,
        None,
        None,
        None,
        false,
        Plugins::default(),
        QueryOptions::default(),
    )
}

#[test]
fn common_label_type_preserves_only_shared_dictionary_encoding() {
    let dictionary = ArrowDataType::Dictionary(
        Box::new(ArrowDataType::UInt32),
        Box::new(ArrowDataType::Utf8),
    );
    let other_dictionary = ArrowDataType::Dictionary(
        Box::new(ArrowDataType::Int32),
        Box::new(ArrowDataType::Utf8),
    );

    assert_eq!(
        Some(dictionary.clone()),
        PromPlanner::common_label_data_type(Some(&dictionary), Some(&dictionary))
    );
    assert_eq!(
        Some(ArrowDataType::Utf8),
        PromPlanner::common_label_data_type(Some(&dictionary), Some(&ArrowDataType::Utf8))
    );
    assert_eq!(
        Some(ArrowDataType::Utf8),
        PromPlanner::common_label_data_type(Some(&dictionary), Some(&other_dictionary))
    );
    assert_eq!(
        Some(ArrowDataType::Utf8),
        PromPlanner::common_label_data_type(Some(&dictionary), None)
    );
}

async fn build_optimized_promql_plan(
    table_provider: DfTableSourceProvider,
    eval_stmt: &EvalStmt,
) -> LogicalPlan {
    let state = build_query_engine_state();
    let raw_plan = PromPlanner::stmt_to_plan(table_provider, eval_stmt, &state)
        .await
        .unwrap();
    let context = QueryEngineContext::new(state.session_state(), QueryContext::arc());
    state
        .optimize_by_extension_rules(raw_plan, &context)
        .unwrap()
}

async fn build_optimized_tsid_plan(
    query: &str,
    num_tag: usize,
    num_field: usize,
    end_secs: u64,
    lookback_secs: u64,
) -> String {
    let eval_stmt = EvalStmt {
        expr: parser::parse(query).unwrap(),
        start: UNIX_EPOCH,
        end: UNIX_EPOCH
            .checked_add(Duration::from_secs(end_secs))
            .unwrap(),
        interval: Duration::from_secs(5),
        lookback_delta: Duration::from_secs(lookback_secs),
    };
    let table_provider = build_test_table_provider_with_tsid(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
        num_tag,
        num_field,
    )
    .await;

    build_optimized_promql_plan(table_provider, &eval_stmt)
        .await
        .display_indent_schema()
        .to_string()
}

async fn assert_nested_count_rewrite_applies(query: &str, expected_outer_agg: &str) {
    let plan_str = build_optimized_tsid_plan(query, 2, 1, 100_000, 1).await;

    assert!(plan_str.contains("PromSeriesDivide: tags=[\"__tsid\"]"));
    assert!(plan_str.contains("Projection: some_metric.timestamp, some_metric.tag_0"));
    assert!(plan_str.contains("Distinct:"));
    assert!(plan_str.contains(expected_outer_agg), "{plan_str}");
    assert!(!plan_str.contains("PromSeriesDivide: tags=[\"tag_0\"]"));
}

async fn assert_nested_count_rewrite_missing(query: &str, num_tag: usize, lookback_secs: u64) {
    let plan_str = build_optimized_tsid_plan(query, num_tag, 1, 100_000, lookback_secs).await;
    assert!(!plan_str.contains("Distinct:"), "{plan_str}");
}

fn build_eval_stmt(expr: &str) -> EvalStmt {
    EvalStmt {
        expr: parser::parse(expr).unwrap(),
        start: UNIX_EPOCH,
        end: UNIX_EPOCH
            .checked_add(Duration::from_secs(100_000))
            .unwrap(),
        interval: Duration::from_secs(5),
        lookback_delta: Duration::from_secs(1),
    }
}

enum DirectOrValue {
    Float64(f64),
    Int64(i64),
    NativeHistogram(NativeHistogram),
    Utf8(&'static str),
}

impl DirectOrValue {
    fn data_type(&self) -> ArrowDataType {
        match self {
            Self::Float64(_) => ArrowDataType::Float64,
            Self::Int64(_) => ArrowDataType::Int64,
            Self::NativeHistogram(_) => native_histogram_value_type().as_arrow_type(),
            Self::Utf8(_) => ArrowDataType::Utf8,
        }
    }
    fn array(&self) -> Arc<dyn Array> {
        match self {
            Self::Float64(v) => Arc::new(Float64Array::from(vec![*v])),
            Self::Int64(v) => Arc::new(Int64Array::from(vec![*v])),
            Self::NativeHistogram(v) => build_histogram_array(&[Some(v.clone())]),
            Self::Utf8(v) => Arc::new(StringArray::from(vec![*v])),
        }
    }
}

fn direct_or_histogram() -> NativeHistogram {
    NativeHistogram {
        schema: 0,
        zero_threshold: 0.0,
        sum: 1.0,
        reset_hint: CounterResetHint::Unknown,
        start_timestamp: None,
        custom_values: vec![],
        positive_spans: vec![],
        negative_spans: vec![],
        count: 1.0,
        zero_count: 1.0,
        positive_buckets: vec![],
        negative_buckets: vec![],
    }
}

fn operator_metric_table(
    name: &str,
    table_id: u32,
    tag: &str,
    le: Option<&str>,
    value: DirectOrValue,
) -> table::TableRef {
    operator_metric_table_with_engine(name, table_id, tag, le, value, DEFAULT_ENGINE)
}

fn operator_metric_table_with_engine(
    name: &str,
    table_id: u32,
    tag: &str,
    le: Option<&str>,
    value: DirectOrValue,
    engine: &str,
) -> table::TableRef {
    let tag_name = if engine == NATIVE_ENGINE {
        "tag_0"
    } else {
        "tag"
    };
    let mut tags = vec![(tag_name, tag)];
    if let Some(le) = le {
        tags.push((LE_COLUMN_NAME, le));
    }
    operator_metric_table_with_tags(name, table_id, &tags, value, engine)
}

/// A metric table whose tag columns are the named ones, in order, one value each.
///
/// A composed binary hands each operand's own tag set to the label walk, so a test of a match over
/// two operands whose label schemas differ needs two tables that carry different labels.
fn operator_metric_table_with_tags(
    name: &str,
    table_id: u32,
    tags: &[(&str, &str)],
    value: DirectOrValue,
    engine: &str,
) -> table::TableRef {
    let value_type = match &value {
        DirectOrValue::Float64(_) => ConcreteDataType::float64_datatype(),
        DirectOrValue::Int64(_) => ConcreteDataType::int64_datatype(),
        DirectOrValue::NativeHistogram(_) => native_histogram_value_type().clone(),
        DirectOrValue::Utf8(_) => ConcreteDataType::string_datatype(),
    };
    let (time_name, value_name) = if engine == NATIVE_ENGINE {
        ("timestamp", "field_0")
    } else {
        ("ts", "v")
    };
    let mut columns = tags
        .iter()
        .map(|(tag, _)| {
            ColumnSchema::new(tag.to_string(), ConcreteDataType::string_datatype(), false)
        })
        .collect::<Vec<_>>();
    columns.extend([
        ColumnSchema::new(
            time_name.to_string(),
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
        )
        .with_time_index(true),
        ColumnSchema::new(value_name.to_string(), value_type, true),
    ]);
    let schema = Arc::new(Schema::new(columns));
    let mut arrays = tags
        .iter()
        .map(|(_, value)| Arc::new(StringArray::from(vec![*value])) as Arc<dyn Array>)
        .collect::<Vec<_>>();
    arrays.extend([
        Arc::new(TimestampMillisecondArray::from(vec![1_000])) as Arc<dyn Array>,
        value.array(),
    ]);
    let batch = RecordBatch::try_new(schema.arrow_schema().clone(), arrays).unwrap();
    let backing = GreptimeMemTable::new_with_catalog(
        name,
        GreptimeRecordBatch::from_df_record_batch(schema.clone(), batch),
        table_id,
        DEFAULT_CATALOG_NAME.to_string(),
        DEFAULT_SCHEMA_NAME.to_string(),
    );
    let value_index = tags.len() + 1;
    let meta = TableMetaBuilder::empty()
        .engine(engine.to_string())
        .schema(schema)
        .primary_key_indices((0..tags.len()).collect())
        .value_indices(vec![value_index])
        .next_column_id((value_index + 1) as u32)
        .build()
        .unwrap();
    let info = Arc::new(
        TableInfoBuilder::default()
            .table_id(table_id)
            .name(name)
            .meta(meta)
            .build()
            .unwrap(),
    );
    Arc::new(Table::new(
        info,
        FilterPushDownType::Unsupported,
        backing.data_source(),
    ))
}

fn operator_table_provider() -> DfTableSourceProvider {
    let catalog = MemoryCatalogManager::with_default_setup();
    let tables = [
        operator_metric_table("lf", 2_001, "a", None, DirectOrValue::Float64(2.0)),
        operator_metric_table(
            "lh",
            2_002,
            "b",
            None,
            DirectOrValue::NativeHistogram(direct_or_histogram()),
        ),
        operator_metric_table("rf", 2_003, "b", None, DirectOrValue::Float64(3.0)),
        operator_metric_table(
            "rh",
            2_004,
            "a",
            None,
            DirectOrValue::NativeHistogram(direct_or_histogram()),
        ),
        operator_metric_table("fallback", 2_005, "c", None, DirectOrValue::Float64(7.0)),
        operator_metric_table(
            "bad_classic",
            2_006,
            "d",
            Some("broken"),
            DirectOrValue::Float64(1.0),
        ),
        operator_metric_table(
            "bad_native",
            2_007,
            "d",
            None,
            DirectOrValue::NativeHistogram(direct_or_histogram()),
        ),
    ];
    for table in tables {
        let info = table.table_info();
        catalog
            .register_table_sync(RegisterTableRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: info.name.clone(),
                table_id: info.ident.table_id,
                table,
            })
            .unwrap();
    }
    DfTableSourceProvider::new(
        catalog,
        false,
        QueryContext::arc(),
        DummyDecoder::arc(),
        false,
    )
}

fn operator_eval_stmt(expr: &str) -> EvalStmt {
    let time = UNIX_EPOCH.checked_add(Duration::from_secs(1)).unwrap();
    EvalStmt {
        expr: parser::parse(expr).unwrap(),
        start: time,
        end: time,
        interval: Duration::from_secs(1),
        lookback_delta: Duration::from_secs(5),
    }
}

struct DirectOrSource {
    name: &'static str,
    empty: bool,
    timestamp: i64,
    tags: Vec<(&'static str, Option<&'static str>)>,
    value: DirectOrValue,
}

fn source(
    name: &'static str,
    empty: bool,
    timestamp: i64,
    tags: Vec<(&'static str, Option<&'static str>)>,
    value: DirectOrValue,
) -> DirectOrSource {
    DirectOrSource {
        name,
        empty,
        timestamp,
        tags,
        value,
    }
}

fn tagged_source(
    name: &'static str,
    empty: bool,
    tag: (&'static str, Option<&'static str>),
    value: DirectOrValue,
) -> DirectOrSource {
    source(name, empty, 1, vec![("job", Some("job")), tag], value)
}

fn job_source(name: &'static str, value: DirectOrValue) -> DirectOrSource {
    source(name, true, 1, vec![("job", Some("job"))], value)
}

fn table(source: &DirectOrSource) -> Arc<MemTable> {
    let mut fields = vec![Field::new(
        "ts",
        ArrowDataType::Timestamp(ArrowTimeUnit::Millisecond, None),
        false,
    )];
    fields.extend(
        source
            .tags
            .iter()
            .map(|(name, _)| Field::new(*name, ArrowDataType::Utf8, true)),
    );
    fields.push(Field::new("v", source.value.data_type(), true));
    let schema = Arc::new(ArrowSchema::new(fields));
    let partitions = if source.empty {
        vec![vec![]]
    } else {
        let mut columns: Vec<Arc<dyn Array>> =
            vec![Arc::new(TimestampMillisecondArray::from(vec![
                source.timestamp,
            ]))];
        columns.extend(
            source
                .tags
                .iter()
                .map(|(_, value)| Arc::new(StringArray::from(vec![*value])) as Arc<dyn Array>),
        );
        columns.push(source.value.array());
        vec![vec![RecordBatch::try_new(schema.clone(), columns).unwrap()]]
    };
    Arc::new(MemTable::try_new(schema, partitions).unwrap())
}

fn scan(source: &DirectOrSource) -> LogicalPlan {
    LogicalPlanBuilder::scan(source.name, provider_as_source(table(source)), None)
        .unwrap()
        .build()
        .unwrap()
}

fn direct_or_context(qualifier: &str, tags: &[&str], field: &str) -> PromPlannerContext {
    PromPlannerContext {
        table_name: Some(qualifier.to_string()),
        time_index_column: Some("ts".to_string()),
        field_columns: vec![field.to_string()],
        tag_columns: tags.iter().map(|tag| (*tag).to_string()).collect(),
        ..Default::default()
    }
}

fn or_modifier(expr: &str) -> Option<BinModifier> {
    let PromExpr::Binary(expr) = parser::parse(expr).unwrap() else {
        unreachable!()
    };
    expr.modifier
}

async fn plan_direct_or(
    left: LogicalPlan,
    right: LogicalPlan,
    left_context: PromPlannerContext,
    right_context: PromPlannerContext,
    modifier: &Option<BinModifier>,
) -> LogicalPlan {
    let table_provider = build_test_table_provider_with_fields(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "dummy".to_string())],
        &[],
    )
    .await;
    let mut planner = PromPlanner {
        table_provider,
        ctx: PromPlannerContext::default(),
        promql_annotations: None,
        native_fused: false,
        native_binary_offer: true,
    };
    planner
        .or_operator(
            left,
            right,
            left_context.tag_columns.iter().cloned().collect(),
            right_context.tag_columns.iter().cloned().collect(),
            left_context,
            right_context,
            modifier,
        )
        .unwrap()
}

async fn execute(plan: LogicalPlan, state: &QueryEngineState) -> (LogicalPlan, Vec<RecordBatch>) {
    let context = QueryEngineContext::new(state.session_state(), QueryContext::arc());
    let optimized = state.optimize_by_extension_rules(plan, &context).unwrap();
    let physical = state
        .session_state()
        .create_physical_plan(&optimized)
        .await
        .unwrap();
    let batches = datafusion::physical_plan::collect(physical, state.session_state().task_ctx())
        .await
        .unwrap();
    (optimized, batches)
}

async fn run(
    left: &DirectOrSource,
    right: &DirectOrSource,
    left_context: PromPlannerContext,
    right_context: PromPlannerContext,
    modifier: &Option<BinModifier>,
) -> (LogicalPlan, Vec<RecordBatch>) {
    let plan = plan_direct_or(
        scan(left),
        scan(right),
        left_context,
        right_context,
        modifier,
    )
    .await;
    execute(plan, &build_query_engine_state()).await
}

async fn mixed_direct_or(histogram_on_left: bool) -> (PromPlanner, LogicalPlan) {
    let sample = |histogram: bool| {
        if histogram {
            DirectOrValue::NativeHistogram(direct_or_histogram())
        } else {
            DirectOrValue::Float64(1.25)
        }
    };
    let left = tagged_source(
        "lhs",
        false,
        (
            "k",
            Some(if histogram_on_left {
                "histogram"
            } else {
                "float"
            }),
        ),
        sample(histogram_on_left),
    );
    let right = tagged_source(
        "rhs",
        false,
        (
            "k",
            Some(if histogram_on_left {
                "float"
            } else {
                "histogram"
            }),
        ),
        sample(!histogram_on_left),
    );
    let table_provider = build_test_table_provider_with_fields(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "dummy".to_string())],
        &[],
    )
    .await;
    let mut planner = PromPlanner {
        table_provider,
        ctx: PromPlannerContext::default(),
        promql_annotations: None,
        native_fused: false,
        native_binary_offer: true,
    };
    let left_context = direct_or_context("lhs", &["job", "k"], "v");
    let right_context = direct_or_context("rhs", &["job", "k"], "v");
    let plan = planner
        .or_operator(
            scan(&left),
            scan(&right),
            left_context.tag_columns.iter().cloned().collect(),
            right_context.tag_columns.iter().cloned().collect(),
            left_context,
            right_context,
            &or_modifier("lhs or on(k) rhs"),
        )
        .unwrap();
    (planner, plan)
}

async fn mixed_aggregate_input(histograms: Vec<NativeHistogram>) -> (PromPlanner, LogicalPlan) {
    let float_field = format!("{OR_FLOAT_FIELD_PREFIX}0");
    let histogram_field = format!("{OR_HISTOGRAM_FIELD_PREFIX}0");
    let row_count = histograms.len() + 1;
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new(
            "ts",
            ArrowDataType::Timestamp(ArrowTimeUnit::Millisecond, None),
            false,
        ),
        Field::new("k", ArrowDataType::Utf8, false),
        Field::new(&float_field, ArrowDataType::Float64, true),
        Field::new(
            &histogram_field,
            native_histogram_value_type().as_arrow_type(),
            true,
        ),
    ]));
    let mut histogram_values = Vec::with_capacity(row_count);
    histogram_values.push(None);
    histogram_values.extend(histograms.into_iter().map(Some));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(TimestampMillisecondArray::from(vec![1; row_count])),
            Arc::new(StringArray::from_iter_values(
                (0..row_count).map(|row| format!("kind_{row}")),
            )),
            Arc::new(Float64Array::from_iter(
                (0..row_count).map(|row| (row == 0).then_some(1.25)),
            )),
            build_histogram_array(&histogram_values),
        ],
    )
    .unwrap();
    let table = Arc::new(MemTable::try_new(schema, vec![vec![batch]]).unwrap());
    let plan = LogicalPlanBuilder::scan("mixed", provider_as_source(table), None)
        .unwrap()
        .build()
        .unwrap();
    let table_provider = build_test_table_provider_with_fields(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "dummy".to_string())],
        &[],
    )
    .await;
    let planner = PromPlanner {
        table_provider,
        ctx: PromPlannerContext {
            table_name: Some("mixed".to_string()),
            time_index_column: Some("ts".to_string()),
            field_columns: vec![float_field, histogram_field],
            tag_columns: vec!["k".to_string()],
            ..Default::default()
        },
        promql_annotations: None,
        native_fused: false,
        native_binary_offer: true,
    };
    (planner, plan)
}

fn assert_no_internal_or_keys(schema: &DFSchema) {
    assert!(
        schema
            .fields()
            .iter()
            .all(|field| !field.name().starts_with("__promql_or_match_")),
        "{schema:?}"
    );
}

fn values(batches: &[RecordBatch], column: &str) -> Vec<f64> {
    batches
        .iter()
        .flat_map(|batch| {
            batch
                .column_by_name(column)
                .unwrap()
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .iter()
                .flatten()
        })
        .collect()
}

fn numeric_values(batches: &[RecordBatch], column: &str) -> Vec<f64> {
    batches
        .iter()
        .flat_map(|batch| {
            let values = datafusion::arrow::compute::cast(
                batch.column_by_name(column).unwrap(),
                &ArrowDataType::Float64,
            )
            .unwrap();
            values
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .iter()
                .flatten()
                .collect::<Vec<_>>()
        })
        .collect()
}

fn histograms(batches: &[RecordBatch], column: &str) -> Vec<NativeHistogram> {
    batches
        .iter()
        .flat_map(|batch| {
            let values = batch
                .column_by_name(column)
                .unwrap()
                .as_any()
                .downcast_ref::<datafusion::arrow::array::StructArray>()
                .unwrap();
            (0..values.len()).filter_map(|row| {
                common_query::native_histogram::read_histogram(values, row).unwrap()
            })
        })
        .collect()
}

fn rows(batches: &[RecordBatch]) -> Vec<(f64, Option<String>)> {
    let mut rows = batches
        .iter()
        .flat_map(|batch| {
            let values = batch
                .column_by_name("v")
                .unwrap()
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap();
            let labels = batch
                .column_by_name("k")
                .map(|column| column.as_any().downcast_ref::<StringArray>().unwrap());
            (0..batch.num_rows()).map(move |i| {
                (
                    values.value(i),
                    labels.and_then(|labels| {
                        (!labels.is_null(i)).then(|| labels.value(i).to_string())
                    }),
                )
            })
        })
        .collect::<Vec<_>>();
    rows.sort_by(|left, right| left.0.total_cmp(&right.0));
    rows
}

fn matrix_source(
    name: &'static str,
    k: Option<Option<&'static str>>,
    timestamp: i64,
    value: f64,
) -> DirectOrSource {
    let mut tags = vec![("job", Some("job"))];
    if let Some(k) = k {
        tags.push(("k", k));
    }
    source(name, false, timestamp, tags, DirectOrValue::Float64(value))
}

fn matrix_context(name: &str, k: Option<Option<&str>>) -> PromPlannerContext {
    direct_or_context(
        name,
        if k.is_some() { &["job", "k"] } else { &["job"] },
        "v",
    )
}

async fn build_missing_le_or_normal_metric_table_provider() -> DfTableSourceProvider {
    build_test_table_provider_with_fields(
        &[
            (
                DEFAULT_SCHEMA_NAME.to_string(),
                "non_existent_histogram_bucket".to_string(),
            ),
            (DEFAULT_SCHEMA_NAME.to_string(), "normal_metric".to_string()),
        ],
        &["pod", "instance"],
    )
    .await
}

fn assert_normal_metric_schema(plan: &LogicalPlan) {
    let fields = plan.schema().fields();
    assert_eq!(fields.len(), 4, "{fields:?}");
    assert!(
        fields.iter().any(|field| field.name() == "pod"),
        "{fields:?}"
    );
    assert!(
        fields.iter().any(|field| field.name() == "instance"),
        "{fields:?}"
    );
    assert!(
        fields
            .iter()
            .any(|field| field.name() == greptime_timestamp()),
        "{fields:?}"
    );
    assert!(
        fields.iter().any(|field| {
            field.name() == greptime_value() && field.data_type() == &ArrowDataType::Float64
        }),
        "{fields:?}"
    );
}

async fn build_test_table_provider_with_distinct_tags(
    table_tags: &[(&str, &[&str])],
) -> DfTableSourceProvider {
    let catalog_list = MemoryCatalogManager::with_default_setup();
    for (table_name, tags) in table_tags {
        let mut columns = tags
            .iter()
            .map(|tag| {
                ColumnSchema::new(
                    (*tag).to_string(),
                    ConcreteDataType::string_datatype(),
                    false,
                )
            })
            .collect::<Vec<_>>();
        columns.push(
            ColumnSchema::new(
                greptime_timestamp().to_string(),
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true),
        );
        columns.push(ColumnSchema::new(
            greptime_value().to_string(),
            ConcreteDataType::float64_datatype(),
            true,
        ));
        let table_meta = TableMetaBuilder::empty()
            .schema(Arc::new(Schema::new(columns)))
            .primary_key_indices((0..tags.len()).collect())
            .next_column_id(1024)
            .build()
            .unwrap();
        let table_info = TableInfoBuilder::default()
            .name((*table_name).to_string())
            .meta(table_meta)
            .build()
            .unwrap();

        assert!(
            catalog_list
                .register_table_sync(RegisterTableRequest {
                    catalog: DEFAULT_CATALOG_NAME.to_string(),
                    schema: DEFAULT_SCHEMA_NAME.to_string(),
                    table_name: (*table_name).to_string(),
                    table_id: 1024,
                    table: EmptyTable::from_table_info(&table_info),
                })
                .is_ok()
        );
    }

    DfTableSourceProvider::new(
        catalog_list,
        false,
        QueryContext::arc(),
        DummyDecoder::arc(),
        false,
    )
}

fn contains_histogram_fold(plan: &LogicalPlan) -> bool {
    matches!(plan, LogicalPlan::Extension(Extension { node }) if node.as_any().is::<HistogramFold>())
        || plan.inputs().into_iter().any(contains_histogram_fold)
}

async fn build_set_op_context_table_provider() -> DfTableSourceProvider {
    build_test_table_provider_with_distinct_tags(&[
        ("bucket_metric", &["job", "le"]),
        ("normal_metric", &["job"]),
        ("fallback_metric", &["instance"]),
    ])
    .await
}

async fn build_or_context_table_provider() -> DfTableSourceProvider {
    build_test_table_provider_with_distinct_tags(&[
        ("normal_metric", &["job"]),
        ("other_metric", &["instance"]),
        ("non_hist_metric", &["instance"]),
    ])
    .await
}

async fn optimize_and_create_physical_plan(
    state: &QueryEngineState,
    plan: LogicalPlan,
) -> (
    LogicalPlan,
    Arc<dyn datafusion::physical_plan::ExecutionPlan>,
) {
    let context = QueryEngineContext::new(state.session_state(), QueryContext::arc());
    let optimized = state.optimize_by_extension_rules(plan, &context).unwrap();
    let physical = state
        .session_state()
        .create_physical_plan(&optimized)
        .await
        .unwrap();
    (optimized, physical)
}

/// The engine a fixture gets when the test does not care where the scan is served.
///
/// `TableMeta::empty()` leaves it blank, and the existing plan assertions are written against that
/// blank engine; naming it here keeps the native-route fixtures explicit instead.
const DEFAULT_ENGINE: &str = "";

/// The engine the native route accepts, because its scanner serves raw series frames.
///
/// It also decides whether a tag column is dictionary encoded, so a fixture that sets it sees
/// `Dictionary(UInt32, Utf8)` where a blank-engine fixture sees `Utf8`.
const NATIVE_ENGINE: &str = MITO_ENGINE;

#[derive(Clone, Copy)]
enum PhysicalTableLayout {
    Shared { tags_nullable: bool, narthex: bool },
    PerLogical,
}

async fn build_test_table_provider_with_tsid_tag_names(
    table_specs: &[((String, String), usize, usize)],
    tag_names: &[Vec<String>],
    logical_field_order: Option<&[usize]>,
) -> DfTableSourceProvider {
    build_test_table_provider_with_tsid_tag_names_and_physical_tables(
        table_specs,
        tag_names,
        logical_field_order,
        PhysicalTableLayout::Shared {
            tags_nullable: true,
            narthex: false,
        },
    )
    .await
}

async fn build_test_table_provider_with_tsid_tag_fields_and_field_order_and_times(
    table_specs: &[((String, String), usize, usize)],
    tag_names: &[Vec<String>],
    logical_field_order: Option<&[usize]>,
    logical_times: &[String],
) -> DfTableSourceProvider {
    build_test_table_provider_with_tsid_tag_fields_and_ctx(
        table_specs,
        tag_names,
        logical_field_order,
        logical_times,
        vec![],
        QueryContext::arc(),
        false,
    )
    .await
    .0
}

async fn build_test_table_provider_with_tsid_tag_names_and_physical_tables(
    table_specs: &[((String, String), usize, usize)],
    tag_names: &[Vec<String>],
    logical_field_order: Option<&[usize]>,
    layout: PhysicalTableLayout,
) -> DfTableSourceProvider {
    let logical_times = vec!["timestamp".to_string(); table_specs.len()];
    build_test_table_provider_with_tsid_tag_names_and_physical_tables_and_times(
        table_specs,
        tag_names,
        logical_field_order,
        layout,
        &logical_times,
        vec![],
        QueryContext::arc(),
    )
    .await
    .0
}

async fn build_test_table_provider_with_tsid_tag_fields_and_ctx(
    table_specs: &[((String, String), usize, usize)],
    tag_names: &[Vec<String>],
    logical_field_order: Option<&[usize]>,
    logical_times: &[String],
    physical_partition_key_indices: Vec<usize>,
    base_ctx: QueryContextRef,
    narthex: bool,
) -> (DfTableSourceProvider, CatalogManagerRef, TableInfo) {
    build_test_table_provider_with_tsid_tag_names_and_physical_tables_and_times(
        table_specs,
        tag_names,
        logical_field_order,
        PhysicalTableLayout::Shared {
            tags_nullable: true,
            narthex,
        },
        logical_times,
        physical_partition_key_indices,
        base_ctx,
    )
    .await
}

async fn build_test_table_provider_with_tsid_tag_names_and_physical_tables_and_times(
    table_specs: &[((String, String), usize, usize)],
    tag_names: &[Vec<String>],
    logical_field_order: Option<&[usize]>,
    layout: PhysicalTableLayout,
    logical_times: &[String],
    physical_partition_key_indices: Vec<usize>,
    base_ctx: QueryContextRef,
) -> (DfTableSourceProvider, CatalogManagerRef, TableInfo) {
    let catalog_list = MemoryCatalogManager::with_default_setup();

    let physical_table_name = "phy";
    let physical_table_id = 999u32;
    let physical_tags_nullable = match layout {
        PhysicalTableLayout::Shared { tags_nullable, .. } => tags_nullable,
        PhysicalTableLayout::PerLogical => true,
    };
    let physical_tag_names = tag_names
        .iter()
        .flatten()
        .cloned()
        .collect::<std::collections::BTreeSet<_>>();
    let physical_num_field = table_specs
        .iter()
        .map(|(_, _, num_field)| *num_field)
        .max()
        .unwrap_or(0);
    let physical_time_names = logical_times
        .iter()
        .filter(|name| name.as_str() != "timestamp")
        .cloned()
        .collect::<std::collections::BTreeSet<_>>();
    let logical_physical_names = match layout {
        PhysicalTableLayout::PerLogical => (0..table_specs.len())
            .map(|index| format!("{physical_table_name}_{index}"))
            .collect::<Vec<_>>(),
        PhysicalTableLayout::Shared { .. } => {
            vec![physical_table_name.to_string(); table_specs.len()]
        }
    };

    // Register a metric engine physical table with internal columns.
    let physical_table_info;
    {
        let mut columns = vec![
            ColumnSchema::new(
                DATA_SCHEMA_TABLE_ID_COLUMN_NAME.to_string(),
                ConcreteDataType::uint32_datatype(),
                false,
            ),
            ColumnSchema::new(
                DATA_SCHEMA_TSID_COLUMN_NAME.to_string(),
                ConcreteDataType::uint64_datatype(),
                false,
            ),
        ];
        for tag in &physical_tag_names {
            columns.push(ColumnSchema::new(
                tag.clone(),
                ConcreteDataType::string_datatype(),
                physical_tags_nullable,
            ));
        }
        columns.push(
            ColumnSchema::new(
                "timestamp".to_string(),
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true),
        );
        for name in &physical_time_names {
            columns.push(ColumnSchema::new(
                name.clone(),
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ));
        }
        for i in 0..physical_num_field {
            columns.push(ColumnSchema::new(
                format!("field_{i}"),
                ConcreteDataType::float64_datatype(),
                true,
            ));
        }

        let schema = Arc::new(Schema::new(columns));
        let primary_key_indices = (0..(2 + physical_tag_names.len())).collect::<Vec<_>>();
        let mut options = table::requests::TableOptions::default();
        options
            .extra_options
            .insert(PHYSICAL_TABLE_METADATA_KEY.to_string(), "true".to_string());
        if matches!(layout, PhysicalTableLayout::Shared { narthex: true, .. }) {
            options.extra_options.insert(
                store_api::mito_engine_options::SST_FORMAT_KEY.to_string(),
                "narthex".to_string(),
            );
        }
        let table_meta = TableMetaBuilder::empty()
            .schema(schema)
            .options(options)
            .primary_key_indices(primary_key_indices)
            .partition_key_indices(physical_partition_key_indices)
            .value_indices(
                (2 + physical_tag_names.len()
                    ..2 + physical_tag_names.len()
                        + 1
                        + physical_time_names.len()
                        + physical_num_field)
                    .collect(),
            )
            .engine(METRIC_ENGINE_NAME.to_string())
            .next_column_id(1024)
            .build()
            .unwrap();
        let table_info = TableInfoBuilder::default()
            .table_id(physical_table_id)
            .name(physical_table_name)
            .meta(table_meta)
            .build()
            .unwrap();
        physical_table_info = table_info.clone();
        let physical_tables = match layout {
            PhysicalTableLayout::PerLogical => logical_physical_names
                .iter()
                .enumerate()
                .map(|(index, name)| {
                    let mut info = table_info.clone();
                    info.ident.table_id = 10_000u32 + index as u32;
                    info.name = name.clone();
                    info
                })
                .collect::<Vec<_>>(),
            PhysicalTableLayout::Shared { .. } => vec![table_info],
        };
        for info in &physical_tables {
            assert!(
                catalog_list
                    .register_table_sync(RegisterTableRequest {
                        catalog: DEFAULT_CATALOG_NAME.to_string(),
                        schema: DEFAULT_SCHEMA_NAME.to_string(),
                        table_name: info.name.clone(),
                        table_id: info.ident.table_id,
                        table: EmptyTable::from_table_info(info),
                    })
                    .is_ok()
            );
        }
    }

    // Register metric engine logical tables without `__tsid`, referencing the physical table.
    for (idx, ((schema_name, table_name), _num_tag, num_field)) in table_specs.iter().enumerate() {
        let table_tags = &tag_names[idx];
        let time_name = &logical_times[idx];
        let mut columns = vec![];
        for tag in table_tags {
            columns.push(ColumnSchema::new(
                tag.clone(),
                ConcreteDataType::string_datatype(),
                false,
            ));
        }
        columns.push(
            ColumnSchema::new(
                time_name.clone(),
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true),
        );
        let field_order = logical_field_order
            .map(|order| {
                order
                    .iter()
                    .copied()
                    .filter(|i| i < num_field)
                    .collect::<Vec<_>>()
            })
            .unwrap_or_else(|| (0..*num_field).collect());
        for i in field_order {
            columns.push(ColumnSchema::new(
                format!("field_{i}"),
                ConcreteDataType::float64_datatype(),
                true,
            ));
        }

        let schema = Arc::new(Schema::new(columns));
        let mut options = table::requests::TableOptions::default();
        options.extra_options.insert(
            LOGICAL_TABLE_METADATA_KEY.to_string(),
            logical_physical_names[idx].clone(),
        );
        let table_id = 1024u32 + idx as u32;
        let table_meta = TableMetaBuilder::empty()
            .schema(schema)
            .primary_key_indices((0..table_tags.len()).collect())
            .value_indices((table_tags.len() + 1..table_tags.len() + 1 + *num_field).collect())
            .engine(METRIC_ENGINE_NAME.to_string())
            .options(options)
            .next_column_id(1024)
            .build()
            .unwrap();
        let table_info = TableInfoBuilder::default()
            .table_id(table_id)
            .name(table_name.clone())
            .meta(table_meta)
            .build()
            .unwrap();
        let table = EmptyTable::from_table_info(&table_info);

        assert!(
            catalog_list
                .register_table_sync(RegisterTableRequest {
                    catalog: DEFAULT_CATALOG_NAME.to_string(),
                    schema: schema_name.clone(),
                    table_name: table_name.clone(),
                    table_id,
                    table,
                })
                .is_ok()
        );
    }
    // The scope is what discovery consults before it reads anything, and its default declines, so
    // a fixture that wants discovery to run has to say so.
    let query_ctx = {
        let mut ctx = (*base_ctx).clone();
        ctx.set_metric_discovery_scope(SCOPE.with(|scope| {
            scope
                .borrow()
                .clone()
                .unwrap_or(MetricDiscoveryScope::Unrestricted)
        }));
        Arc::new(ctx)
    };
    let catalog: CatalogManagerRef = catalog_list.clone();
    let provider =
        DfTableSourceProvider::new(catalog_list, false, query_ctx, DummyDecoder::arc(), false);
    (provider, catalog, physical_table_info)
}

thread_local! {
    /// What the metric fixture's provider reports as the request's discovery scope, so a test can
    /// deny a table without rebuilding the catalog.
    static SCOPE: std::cell::RefCell<Option<MetricDiscoveryScope>> =
        const { std::cell::RefCell::new(None) };
}

type TableSpec = ((String, String), usize, usize);

fn metric_discovery_specs(names: &[&str]) -> (Vec<TableSpec>, Vec<Vec<String>>) {
    let specs = names
        .iter()
        .map(|name| ((DEFAULT_SCHEMA_NAME.to_string(), (*name).to_string()), 1, 1))
        .collect();
    let tags = names.iter().map(|_| vec!["tag_0".to_string()]).collect();
    (specs, tags)
}

async fn metric_discovery_provider(names: &[&str]) -> DfTableSourceProvider {
    let (specs, tags) = metric_discovery_specs(names);
    build_test_table_provider_with_tsid_tag_names(&specs, &tags, None).await
}

/// The metric discovery fixture with its catalog and physical table exposed, so a test can give
/// the distributed planner a route for the table the discovered scans read.
async fn metric_discovery_provider_with_catalog(
    names: &[&str],
    tag: &str,
) -> (DfTableSourceProvider, CatalogManagerRef, TableInfo) {
    let specs = names
        .iter()
        .map(|name| ((DEFAULT_SCHEMA_NAME.to_string(), (*name).to_string()), 1, 1))
        .collect::<Vec<_>>();
    let tags = names
        .iter()
        .map(|_| vec![tag.to_string()])
        .collect::<Vec<_>>();
    let times = vec!["timestamp".to_string(); specs.len()];
    build_test_table_provider_with_tsid_tag_fields_and_ctx(
        &specs,
        &tags,
        None,
        &times,
        vec![],
        QueryContext::arc(),
        false,
    )
    .await
}

/// `MAX_DISCOVERED_SCANS + 2` metric tables: `metric_0000` carries `field_1`, every other table
/// `field_0`, so selecting `field_0` leaves one more candidate than discovery admits.
async fn discovery_limit_provider() -> DfTableSourceProvider {
    let names = (0..MAX_DISCOVERED_SCANS + 2)
        .map(|index| format!("metric_{index:04}"))
        .collect::<Vec<_>>();
    let tables = names
        .iter()
        .enumerate()
        .map(|(index, name)| {
            let fields: &[&str] = if index == 0 {
                &["field_1"]
            } else {
                &["field_0"]
            };
            (name.as_str(), fields)
        })
        .collect::<Vec<_>>();
    distinctly_named_value_fields_provider(&tables).await
}

async fn build_test_table_provider(
    table_name_tuples: &[(String, String)],
    num_tag: usize,
    num_field: usize,
) -> DfTableSourceProvider {
    build_test_table_provider_with_partition_columns(table_name_tuples, num_tag, num_field, vec![])
        .await
}

async fn build_test_table_provider_with_partition_columns(
    table_name_tuples: &[(String, String)],
    num_tag: usize,
    num_field: usize,
    partition_key_indices: Vec<usize>,
) -> DfTableSourceProvider {
    build_test_table_provider_with_options(
        table_name_tuples,
        num_tag,
        num_field,
        partition_key_indices,
        ConcreteDataType::timestamp_millisecond_datatype(),
        false,
        ConcreteDataType::float64_datatype(),
        DEFAULT_ENGINE,
    )
    .await
}

/// A table whose single value field has the given type.
async fn build_test_table_provider_with_field_type(
    field_type: ConcreteDataType,
) -> DfTableSourceProvider {
    build_test_table_provider_with_options(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
        1,
        1,
        vec![],
        ConcreteDataType::timestamp_millisecond_datatype(),
        false,
        field_type,
        // The native engine, so the field guard below is what refuses this table: on the blank
        // engine the engine gate would answer first and this test would prove nothing.
        NATIVE_ENGINE,
    )
    .await
}

/// A one-tag, one-field fixture on the engine the native route accepts.
async fn native_engine_provider(partition_key_indices: Vec<usize>) -> DfTableSourceProvider {
    build_test_table_provider_with_options(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
        1,
        1,
        partition_key_indices,
        ConcreteDataType::timestamp_millisecond_datatype(),
        false,
        ConcreteDataType::float64_datatype(),
        NATIVE_ENGINE,
    )
    .await
}

/// A delta-temporality table on the engine the native route accepts.
///
/// The OTLP receiver writes the aggregation temporality as a tag of every series, so a table with
/// that tag can hold delta and cumulative series side by side: the existing planner sums the
/// increments of a delta series instead of rating its counter. The value field is the `Float64`
/// this route folds.
async fn native_engine_temporality_marker_provider() -> DfTableSourceProvider {
    let catalog_list = MemoryCatalogManager::with_default_setup();
    let schema = Arc::new(Schema::new(vec![
        ColumnSchema::new(
            "tag_0".to_string(),
            ConcreteDataType::string_datatype(),
            false,
        ),
        ColumnSchema::new(
            OTLP_AGGREGATION_TEMPORALITY_LABEL.to_string(),
            ConcreteDataType::string_datatype(),
            true,
        ),
        ColumnSchema::new(
            greptime_timestamp().to_string(),
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
        )
        .with_time_index(true),
        ColumnSchema::new(
            greptime_value().to_string(),
            ConcreteDataType::float64_datatype(),
            true,
        ),
    ]));
    let table_meta = TableMetaBuilder::empty()
        .schema(schema)
        .engine(NATIVE_ENGINE.to_string())
        .primary_key_indices(vec![0, 1])
        .value_indices(vec![3])
        .next_column_id(1024)
        .build()
        .unwrap();
    let table_info = TableInfoBuilder::default()
        .name("some_metric")
        .meta(table_meta)
        .build()
        .unwrap();
    let table = EmptyTable::from_table_info(&table_info);

    assert!(
        catalog_list
            .register_table_sync(RegisterTableRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: "some_metric".to_string(),
                table_id: 1024,
                table,
            })
            .is_ok()
    );

    // An unmarked counter in the same catalog exercises selector-specific temporality.
    let unmarked_schema = Arc::new(Schema::new(vec![
        ColumnSchema::new("tag_0", ConcreteDataType::string_datatype(), false),
        ColumnSchema::new(
            greptime_timestamp().to_string(),
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
        )
        .with_time_index(true),
        ColumnSchema::new(
            greptime_value().to_string(),
            ConcreteDataType::float64_datatype(),
            true,
        ),
    ]));
    let unmarked_meta = TableMetaBuilder::empty()
        .schema(unmarked_schema)
        .engine(NATIVE_ENGINE.to_string())
        .primary_key_indices(vec![0])
        .value_indices(vec![2])
        .next_column_id(1024)
        .build()
        .unwrap();
    let unmarked_info = TableInfoBuilder::default()
        .name("unmarked_metric")
        .meta(unmarked_meta)
        .build()
        .unwrap();
    catalog_list
        .register_table_sync(RegisterTableRequest {
            catalog: DEFAULT_CATALOG_NAME.to_string(),
            schema: DEFAULT_SCHEMA_NAME.to_string(),
            table_name: "unmarked_metric".to_string(),
            table_id: 1025,
            table: EmptyTable::from_table_info(&unmarked_info),
        })
        .unwrap();

    DfTableSourceProvider::new(
        catalog_list,
        false,
        QueryContext::arc(),
        DummyDecoder::arc(),
        false,
    )
}

#[allow(clippy::too_many_arguments)]
async fn build_test_table_provider_with_options(
    table_name_tuples: &[(String, String)],
    num_tag: usize,
    num_field: usize,
    partition_key_indices: Vec<usize>,
    timestamp_type: ConcreteDataType,
    append_mode: bool,
    field_type: ConcreteDataType,
    engine: &str,
) -> DfTableSourceProvider {
    let catalog_list = MemoryCatalogManager::with_default_setup();
    for (schema_name, table_name) in table_name_tuples {
        let mut columns = vec![];
        for i in 0..num_tag {
            columns.push(ColumnSchema::new(
                format!("tag_{i}"),
                ConcreteDataType::string_datatype(),
                false,
            ));
        }
        columns.push(
            ColumnSchema::new("timestamp".to_string(), timestamp_type.clone(), false)
                .with_time_index(true),
        );
        for i in 0..num_field {
            columns.push(ColumnSchema::new(
                format!("field_{i}"),
                field_type.clone(),
                true,
            ));
        }
        let schema = Arc::new(Schema::new(columns));
        let table_meta = TableMetaBuilder::empty()
            .schema(schema)
            .engine(engine.to_string())
            .primary_key_indices((0..num_tag).collect())
            .partition_key_indices(partition_key_indices.clone())
            .value_indices((num_tag + 1..num_tag + 1 + num_field).collect())
            .next_column_id(1024)
            .options(table::requests::TableOptions {
                extra_options: if append_mode {
                    HashMap::from([(
                        store_api::mito_engine_options::APPEND_MODE_KEY.to_string(),
                        "true".to_string(),
                    )])
                } else {
                    HashMap::new()
                },
                ..Default::default()
            })
            .build()
            .unwrap();
        let table_info = TableInfoBuilder::default()
            .name(table_name.clone())
            .meta(table_meta)
            .build()
            .unwrap();
        let table = EmptyTable::from_table_info(&table_info);

        assert!(
            catalog_list
                .register_table_sync(RegisterTableRequest {
                    catalog: DEFAULT_CATALOG_NAME.to_string(),
                    schema: schema_name.clone(),
                    table_name: table_name.clone(),
                    table_id: 1024,
                    table,
                })
                .is_ok()
        );
    }

    DfTableSourceProvider::new(
        catalog_list,
        false,
        QueryContext::arc(),
        DummyDecoder::arc(),
        false,
    )
}

/// `some_metric` with two tag columns - `tag_0` and `tag_1` - and one `Float64` field.
async fn native_two_tag_provider() -> DfTableSourceProvider {
    build_test_table_provider_with_options(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
        2,
        1,
        vec![],
        ConcreteDataType::timestamp_millisecond_datatype(),
        false,
        ConcreteDataType::float64_datatype(),
        NATIVE_ENGINE,
    )
    .await
}

/// `some_metric` with three `Float64` fields - `field_0` to `field_2` - in the order listed.
async fn native_field_selector_provider() -> DfTableSourceProvider {
    build_test_table_provider_with_options(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
        1,
        3,
        vec![],
        ConcreteDataType::timestamp_millisecond_datatype(),
        false,
        ConcreteDataType::float64_datatype(),
        NATIVE_ENGINE,
    )
    .await
}

/// `some_metric` with a `Float64` value column and a text column in the key when `keyed`.
async fn build_test_text_field_table_provider(keyed: bool) -> DfTableSourceProvider {
    let catalog_list = MemoryCatalogManager::with_default_setup();
    let mut columns = vec![ColumnSchema::new(
        "tag_0".to_string(),
        ConcreteDataType::string_datatype(),
        false,
    )];
    if keyed {
        columns.push(ColumnSchema::new(
            "text_field".to_string(),
            ConcreteDataType::string_datatype(),
            false,
        ));
    }
    columns.push(
        ColumnSchema::new(
            "timestamp".to_string(),
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
        )
        .with_time_index(true),
    );
    if !keyed {
        columns.push(ColumnSchema::new(
            "text_field".to_string(),
            ConcreteDataType::string_datatype(),
            true,
        ));
    }
    let mut value_indices = Vec::new();
    if !keyed {
        value_indices.push(columns.len() - 1);
    }
    columns.push(ColumnSchema::new(
        "field_0".to_string(),
        ConcreteDataType::float64_datatype(),
        true,
    ));
    value_indices.push(columns.len() - 1);
    let primary_key_indices = (0..columns.len())
        .filter(|index| columns[*index].name != "timestamp" && !value_indices.contains(index))
        .collect::<Vec<_>>();
    build_one_native_table(
        catalog_list,
        columns,
        primary_key_indices,
        value_indices,
        NATIVE_ENGINE,
    )
}

/// `some_metric` with a `Float64` column `val` and a text column `status` outside the key.
///
/// `row_source` states the file engine and a second-precision time index, which the scan casts
/// through the projection the row source reads.
async fn build_test_unread_text_column_table_provider(row_source: bool) -> DfTableSourceProvider {
    let timestamp_type = if row_source {
        ConcreteDataType::timestamp_second_datatype()
    } else {
        ConcreteDataType::timestamp_millisecond_datatype()
    };
    let columns = vec![
        ColumnSchema::new(
            "tag_0".to_string(),
            ConcreteDataType::string_datatype(),
            false,
        ),
        ColumnSchema::new("timestamp".to_string(), timestamp_type, false).with_time_index(true),
        ColumnSchema::new(
            "val".to_string(),
            ConcreteDataType::float64_datatype(),
            true,
        ),
        ColumnSchema::new(
            "status".to_string(),
            ConcreteDataType::string_datatype(),
            true,
        ),
    ];
    build_one_native_table(
        MemoryCatalogManager::with_default_setup(),
        columns,
        vec![0],
        vec![2, 3],
        if row_source {
            FILE_ENGINE
        } else {
            NATIVE_ENGINE
        },
    )
}

/// `some_metric` whose only value column is text, so the table has no value column to read.
async fn build_test_text_only_table_provider() -> DfTableSourceProvider {
    let catalog_list = MemoryCatalogManager::with_default_setup();
    let columns = vec![
        ColumnSchema::new(
            "tag_0".to_string(),
            ConcreteDataType::string_datatype(),
            false,
        ),
        ColumnSchema::new(
            "timestamp".to_string(),
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
        )
        .with_time_index(true),
        ColumnSchema::new(
            "text_field".to_string(),
            ConcreteDataType::string_datatype(),
            true,
        ),
    ];
    build_one_native_table(catalog_list, columns, vec![0], vec![2], NATIVE_ENGINE)
}

fn build_one_native_table(
    catalog_list: Arc<MemoryCatalogManager>,
    columns: Vec<ColumnSchema>,
    primary_key_indices: Vec<usize>,
    value_indices: Vec<usize>,
    engine: &str,
) -> DfTableSourceProvider {
    let table_meta = TableMetaBuilder::empty()
        .schema(Arc::new(Schema::new(columns)))
        .engine(engine.to_string())
        .primary_key_indices(primary_key_indices)
        .value_indices(value_indices)
        .next_column_id(1024)
        .build()
        .unwrap();
    let table_info = TableInfoBuilder::default()
        .name("some_metric".to_string())
        .meta(table_meta)
        .build()
        .unwrap();
    let table = EmptyTable::from_table_info(&table_info);
    assert!(
        catalog_list
            .register_table_sync(RegisterTableRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: "some_metric".to_string(),
                table_id: 1024,
                table,
            })
            .is_ok()
    );
    DfTableSourceProvider::new(
        catalog_list,
        false,
        QueryContext::arc(),
        DummyDecoder::arc(),
        false,
    )
}

async fn build_test_native_histogram_table_provider(table_name: &str) -> DfTableSourceProvider {
    build_test_native_histogram_table_provider_with_marker(table_name, false).await
}

/// The same table with tag columns that always decode a value.
async fn build_test_native_histogram_table_provider_with_stable_keys(
    table_name: &str,
) -> DfTableSourceProvider {
    build_test_native_histogram_tables_with_marker(&[table_name], false, true).await
}

/// The same table with `__unit__` among its tags.
///
/// `__unit__` leaves with the metric name when a kernel drops it, and it is a label a scan can hold
/// two series apart by, so a fixed metric name proves nothing about the drop: the canonical pass
/// collects it (`native_fused_metadata_tag_in_the_binding_keeps_the_collection` states the same fact
/// for a float table).
async fn build_test_native_histogram_table_provider_with_metadata_tag(
    table_name: &str,
) -> DfTableSourceProvider {
    build_test_native_histogram_tables_with_flags(&[table_name], false, false, true).await
}

/// Several Mito tables of native histograms, for the multi-input gates.
async fn build_test_native_histogram_tables(table_names: &[&str]) -> DfTableSourceProvider {
    build_test_native_histogram_tables_with_marker(table_names, false, false).await
}

async fn build_test_native_histogram_table_provider_with_marker(
    table_name: &str,
    temporality_marker: bool,
) -> DfTableSourceProvider {
    build_test_native_histogram_tables_with_marker(&[table_name], temporality_marker, false).await
}

async fn build_test_native_histogram_tables_with_marker(
    table_names: &[&str],
    temporality_marker: bool,
    stable_keys: bool,
) -> DfTableSourceProvider {
    build_test_native_histogram_tables_with_flags(
        table_names,
        temporality_marker,
        stable_keys,
        false,
    )
    .await
}

async fn build_test_native_histogram_tables_with_flags(
    table_names: &[&str],
    temporality_marker: bool,
    stable_keys: bool,
    metadata_tag: bool,
) -> DfTableSourceProvider {
    let catalog_list = MemoryCatalogManager::with_default_setup();
    let mut columns = vec![
        ColumnSchema::new(
            "tag_0".to_string(),
            ConcreteDataType::string_datatype(),
            false,
        ),
        // `le` is a nullable tag on a metric-engine table; `stable_keys` states the table whose key
        // columns always decode a value. Neither is what a drop is proved by - see
        // `build_test_native_histogram_table_provider_with_metadata_tag` for the tag that is.
        ColumnSchema::new(
            LE_COLUMN_NAME.to_string(),
            ConcreteDataType::string_datatype(),
            !stable_keys,
        ),
    ];
    if metadata_tag {
        columns.push(ColumnSchema::new(
            "__unit__".to_string(),
            ConcreteDataType::string_datatype(),
            false,
        ));
    }
    if temporality_marker {
        columns.push(ColumnSchema::new(
            OTLP_AGGREGATION_TEMPORALITY_LABEL.to_string(),
            ConcreteDataType::string_datatype(),
            true,
        ));
    }
    let tag_count = columns.len();
    columns.extend([
        ColumnSchema::new(
            "timestamp".to_string(),
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
        )
        .with_time_index(true),
        ColumnSchema::new(
            greptime_native_histogram().to_string(),
            native_histogram_value_type().clone(),
            true,
        ),
    ]);
    let schema = Arc::new(Schema::new(columns));
    let table_meta = TableMetaBuilder::empty()
        .schema(schema)
        // A real native-histogram table is served by Mito, which is what the native raw-series
        // admission checks before offering this route.
        .engine(MITO_ENGINE.to_string())
        .primary_key_indices((0..tag_count).collect())
        .value_indices(vec![tag_count + 1])
        .next_column_id(1024)
        .build()
        .unwrap();
    for (index, table_name) in table_names.iter().enumerate() {
        let table_info = TableInfoBuilder::default()
            .name(*table_name)
            .meta(table_meta.clone())
            .build()
            .unwrap();
        let table = EmptyTable::from_table_info(&table_info);

        assert!(
            catalog_list
                .register_table_sync(RegisterTableRequest {
                    catalog: DEFAULT_CATALOG_NAME.to_string(),
                    schema: DEFAULT_SCHEMA_NAME.to_string(),
                    table_name: table_name.to_string(),
                    table_id: 1024 + index as u32,
                    table,
                })
                .is_ok()
        );
    }

    DfTableSourceProvider::new(
        catalog_list,
        false,
        QueryContext::arc(),
        DummyDecoder::arc(),
        false,
    )
}

async fn build_test_multi_histogram_table_provider(table_name: &str) -> DfTableSourceProvider {
    let catalog_list = MemoryCatalogManager::with_default_setup();
    let columns = vec![
        ColumnSchema::new(
            "tag_0".to_string(),
            ConcreteDataType::string_datatype(),
            false,
        ),
        ColumnSchema::new(
            "timestamp".to_string(),
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
        )
        .with_time_index(true),
        ColumnSchema::new(
            greptime_native_histogram().to_string(),
            native_histogram_value_type().clone(),
            true,
        ),
        ColumnSchema::new(
            "native_histogram_2".to_string(),
            native_histogram_value_type().clone(),
            true,
        ),
    ];
    let schema = Arc::new(Schema::new(columns));
    let table_meta = TableMetaBuilder::empty()
        .schema(schema)
        .primary_key_indices(vec![0])
        .value_indices(vec![2, 3])
        .next_column_id(1024)
        .build()
        .unwrap();
    let table_info = TableInfoBuilder::default()
        .name(table_name)
        .meta(table_meta)
        .build()
        .unwrap();
    let table = EmptyTable::from_table_info(&table_info);

    assert!(
        catalog_list
            .register_table_sync(RegisterTableRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: table_name.to_string(),
                table_id: 1024,
                table,
            })
            .is_ok()
    );

    DfTableSourceProvider::new(
        catalog_list,
        false,
        QueryContext::arc(),
        DummyDecoder::arc(),
        false,
    )
}

async fn build_test_mixed_native_histogram_table_provider(
    table_name: &str,
) -> DfTableSourceProvider {
    build_test_mixed_native_histogram_table_provider_with_marker(table_name, false).await
}

async fn build_test_mixed_native_histogram_table_provider_with_marker(
    table_name: &str,
    temporality_marker: bool,
) -> DfTableSourceProvider {
    let catalog_list = MemoryCatalogManager::with_default_setup();
    let mut columns = vec![ColumnSchema::new(
        "tag_0".to_string(),
        ConcreteDataType::string_datatype(),
        false,
    )];
    if temporality_marker {
        columns.push(ColumnSchema::new(
            OTLP_AGGREGATION_TEMPORALITY_LABEL.to_string(),
            ConcreteDataType::string_datatype(),
            true,
        ));
    }
    let tag_count = columns.len();
    columns.extend([
        ColumnSchema::new(
            "timestamp".to_string(),
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
        )
        .with_time_index(true),
        ColumnSchema::new(
            greptime_native_histogram().to_string(),
            native_histogram_value_type().clone(),
            true,
        ),
        ColumnSchema::new(
            greptime_value().to_string(),
            ConcreteDataType::float64_datatype(),
            true,
        ),
    ]);
    let schema = Arc::new(Schema::new(columns));
    let table_meta = TableMetaBuilder::empty()
        .schema(schema.clone())
        .primary_key_indices((0..tag_count).collect())
        .value_indices(vec![tag_count + 1, tag_count + 2])
        .next_column_id(1024)
        .build()
        .unwrap();
    let table_info = Arc::new(
        TableInfoBuilder::default()
            .name(table_name)
            .meta(table_meta)
            .build()
            .unwrap(),
    );
    let mut arrays: Vec<Arc<dyn Array>> =
        vec![Arc::new(StringArray::from(vec!["float", "histogram"]))];
    if temporality_marker {
        arrays.push(Arc::new(StringArray::from(vec![
            Some(GREPTIME_TEMPORALITY_DELTA),
            Some(GREPTIME_TEMPORALITY_DELTA),
        ])));
    }
    arrays.extend([
        Arc::new(TimestampMillisecondArray::from(vec![1_000, 1_000])) as Arc<dyn Array>,
        build_histogram_array(&[None, Some(direct_or_histogram())]),
        Arc::new(Float64Array::from(vec![Some(2.0), None])),
    ]);
    let batch = RecordBatch::try_new(schema.arrow_schema().clone(), arrays).unwrap();
    let backing = GreptimeMemTable::new_with_catalog(
        table_name,
        GreptimeRecordBatch::from_df_record_batch(schema, batch),
        1024,
        DEFAULT_CATALOG_NAME.to_string(),
        DEFAULT_SCHEMA_NAME.to_string(),
    );
    let table = Arc::new(Table::new(
        table_info,
        FilterPushDownType::Unsupported,
        backing.data_source(),
    ));

    assert!(
        catalog_list
            .register_table_sync(RegisterTableRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: table_name.to_string(),
                table_id: 1024,
                table,
            })
            .is_ok()
    );

    DfTableSourceProvider::new(
        catalog_list,
        false,
        QueryContext::arc(),
        DummyDecoder::arc(),
        false,
    )
}

fn classic_and_native_histogram_table_provider(
    native_tag: &str,
    native_le: Option<&str>,
    native_histogram: NativeHistogram,
) -> DfTableSourceProvider {
    let table_name = "mixed_histogram";
    let catalog = MemoryCatalogManager::with_default_setup();
    let schema = Arc::new(Schema::new(vec![
        // A dotted tag name guards the mixed histogram_quantile projection
        // against qualified-name parsing (#9390).
        ColumnSchema::new(
            "service.name".to_string(),
            ConcreteDataType::string_datatype(),
            false,
        ),
        ColumnSchema::new(
            LE_COLUMN_NAME.to_string(),
            ConcreteDataType::string_datatype(),
            true,
        ),
        ColumnSchema::new(
            "timestamp".to_string(),
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
        )
        .with_time_index(true),
        ColumnSchema::new(
            greptime_native_histogram().to_string(),
            native_histogram_value_type().clone(),
            true,
        ),
        ColumnSchema::new(
            greptime_value().to_string(),
            ConcreteDataType::float64_datatype(),
            true,
        ),
    ]));
    let table_meta = TableMetaBuilder::empty()
        .schema(schema.clone())
        .primary_key_indices(vec![0, 1])
        .value_indices(vec![3, 4])
        .next_column_id(5)
        .build()
        .unwrap();
    let table_info = Arc::new(
        TableInfoBuilder::default()
            .name(table_name)
            .meta(table_meta)
            .build()
            .unwrap(),
    );
    let batch = RecordBatch::try_new(
        schema.arrow_schema().clone(),
        vec![
            Arc::new(StringArray::from(vec![
                "classic", "classic", native_tag, "classic", "classic", native_tag,
            ])),
            Arc::new(StringArray::from(vec![
                Some("1"),
                Some("+Inf"),
                native_le,
                Some("1"),
                Some("+Inf"),
                native_le,
            ])),
            Arc::new(TimestampMillisecondArray::from(vec![
                1_000, 1_000, 1_000, 2_000, 2_000, 2_000,
            ])),
            build_histogram_array(&[
                None,
                None,
                Some(native_histogram.clone()),
                None,
                None,
                Some(native_histogram),
            ]),
            Arc::new(Float64Array::from(vec![
                Some(2.0),
                Some(4.0),
                None,
                Some(2.0),
                Some(4.0),
                None,
            ])),
        ],
    )
    .unwrap();
    let backing = GreptimeMemTable::new_with_catalog(
        table_name,
        GreptimeRecordBatch::from_df_record_batch(schema, batch),
        2_200,
        DEFAULT_CATALOG_NAME.to_string(),
        DEFAULT_SCHEMA_NAME.to_string(),
    );
    let table = Arc::new(Table::new(
        table_info,
        FilterPushDownType::Unsupported,
        backing.data_source(),
    ));
    catalog
        .register_table_sync(RegisterTableRequest {
            catalog: DEFAULT_CATALOG_NAME.to_string(),
            schema: DEFAULT_SCHEMA_NAME.to_string(),
            table_name: table_name.to_string(),
            table_id: 2_200,
            table,
        })
        .unwrap();

    DfTableSourceProvider::new(
        catalog,
        false,
        QueryContext::arc(),
        DummyDecoder::arc(),
        false,
    )
}

async fn build_test_table_provider_with_tsid(
    table_name_tuples: &[(String, String)],
    num_tag: usize,
    num_field: usize,
) -> DfTableSourceProvider {
    let table_specs = table_name_tuples
        .iter()
        .map(|(schema_name, table_name)| ((schema_name.clone(), table_name.clone()), num_field))
        .collect::<Vec<_>>();
    build_test_table_provider_with_tsid_fields(&table_specs, num_tag).await
}

async fn build_test_table_provider_with_tsid_fields(
    table_specs: &[((String, String), usize)],
    num_tag: usize,
) -> DfTableSourceProvider {
    let table_specs = table_specs
        .iter()
        .map(|(table_name_tuple, num_field)| (table_name_tuple.clone(), num_tag, *num_field))
        .collect::<Vec<_>>();
    build_test_table_provider_with_tsid_tag_fields(&table_specs).await
}

async fn build_test_table_provider_with_tsid_tag_fields(
    table_specs: &[((String, String), usize, usize)],
) -> DfTableSourceProvider {
    build_test_table_provider_with_tsid_tag_fields_and_field_order(table_specs, None).await
}

async fn build_test_table_provider_with_tsid_tag_fields_and_field_order(
    table_specs: &[((String, String), usize, usize)],
    logical_field_order: Option<&[usize]>,
) -> DfTableSourceProvider {
    let catalog_list = MemoryCatalogManager::with_default_setup();

    let physical_table_name = "phy";
    let physical_table_id = 999u32;
    let physical_num_tag = table_specs
        .iter()
        .map(|(_, num_tag, _)| *num_tag)
        .max()
        .unwrap_or(0);
    let physical_num_field = table_specs
        .iter()
        .map(|(_, _, num_field)| *num_field)
        .max()
        .unwrap_or(0);

    // Register a metric engine physical table with internal columns.
    {
        let mut columns = vec![
            ColumnSchema::new(
                DATA_SCHEMA_TABLE_ID_COLUMN_NAME.to_string(),
                ConcreteDataType::uint32_datatype(),
                false,
            ),
            ColumnSchema::new(
                DATA_SCHEMA_TSID_COLUMN_NAME.to_string(),
                ConcreteDataType::uint64_datatype(),
                false,
            ),
        ];
        for i in 0..physical_num_tag {
            columns.push(ColumnSchema::new(
                format!("tag_{i}"),
                ConcreteDataType::string_datatype(),
                false,
            ));
        }
        columns.push(
            ColumnSchema::new(
                "timestamp".to_string(),
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true),
        );
        for i in 0..physical_num_field {
            columns.push(ColumnSchema::new(
                format!("field_{i}"),
                ConcreteDataType::float64_datatype(),
                true,
            ));
        }

        let schema = Arc::new(Schema::new(columns));
        let primary_key_indices = (0..(2 + physical_num_tag)).collect::<Vec<_>>();
        let table_meta = TableMetaBuilder::empty()
            .schema(schema)
            .primary_key_indices(primary_key_indices)
            .value_indices(
                (2 + physical_num_tag..2 + physical_num_tag + 1 + physical_num_field).collect(),
            )
            .engine(METRIC_ENGINE_NAME.to_string())
            .next_column_id(1024)
            .build()
            .unwrap();
        let table_info = TableInfoBuilder::default()
            .table_id(physical_table_id)
            .name(physical_table_name)
            .meta(table_meta)
            .build()
            .unwrap();
        let table = EmptyTable::from_table_info(&table_info);

        assert!(
            catalog_list
                .register_table_sync(RegisterTableRequest {
                    catalog: DEFAULT_CATALOG_NAME.to_string(),
                    schema: DEFAULT_SCHEMA_NAME.to_string(),
                    table_name: physical_table_name.to_string(),
                    table_id: physical_table_id,
                    table,
                })
                .is_ok()
        );
    }

    // Register metric engine logical tables without `__tsid`, referencing the physical table.
    for (idx, ((schema_name, table_name), num_tag, num_field)) in table_specs.iter().enumerate() {
        let mut columns = vec![];
        for i in 0..*num_tag {
            columns.push(ColumnSchema::new(
                format!("tag_{i}"),
                ConcreteDataType::string_datatype(),
                false,
            ));
        }
        columns.push(
            ColumnSchema::new(
                "timestamp".to_string(),
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true),
        );
        let field_order = logical_field_order
            .map(|order| {
                order
                    .iter()
                    .copied()
                    .filter(|i| i < num_field)
                    .collect::<Vec<_>>()
            })
            .unwrap_or_else(|| (0..*num_field).collect());
        for i in field_order {
            columns.push(ColumnSchema::new(
                format!("field_{i}"),
                ConcreteDataType::float64_datatype(),
                true,
            ));
        }

        let schema = Arc::new(Schema::new(columns));
        let mut options = table::requests::TableOptions::default();
        options.extra_options.insert(
            LOGICAL_TABLE_METADATA_KEY.to_string(),
            physical_table_name.to_string(),
        );
        let table_id = 1024u32 + idx as u32;
        let table_meta = TableMetaBuilder::empty()
            .schema(schema)
            .primary_key_indices((0..*num_tag).collect())
            .value_indices((*num_tag + 1..*num_tag + 1 + *num_field).collect())
            .engine(METRIC_ENGINE_NAME.to_string())
            .options(options)
            .next_column_id(1024)
            .build()
            .unwrap();
        let table_info = TableInfoBuilder::default()
            .table_id(table_id)
            .name(table_name.clone())
            .meta(table_meta)
            .build()
            .unwrap();
        let table = EmptyTable::from_table_info(&table_info);

        assert!(
            catalog_list
                .register_table_sync(RegisterTableRequest {
                    catalog: DEFAULT_CATALOG_NAME.to_string(),
                    schema: schema_name.clone(),
                    table_name: table_name.clone(),
                    table_id,
                    table,
                })
                .is_ok()
        );
    }

    DfTableSourceProvider::new(
        catalog_list,
        false,
        QueryContext::arc(),
        DummyDecoder::arc(),
        false,
    )
}

async fn build_test_table_provider_with_fields(
    table_name_tuples: &[(String, String)],
    tags: &[&str],
) -> DfTableSourceProvider {
    let catalog_list = MemoryCatalogManager::with_default_setup();
    for (schema_name, table_name) in table_name_tuples {
        let mut columns = vec![];
        let num_tag = tags.len();
        for tag in tags {
            columns.push(ColumnSchema::new(
                tag.to_string(),
                ConcreteDataType::string_datatype(),
                false,
            ));
        }
        columns.push(
            ColumnSchema::new(
                greptime_timestamp().to_string(),
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true),
        );
        columns.push(ColumnSchema::new(
            greptime_value().to_string(),
            ConcreteDataType::float64_datatype(),
            true,
        ));
        let schema = Arc::new(Schema::new(columns));
        let table_meta = TableMetaBuilder::empty()
            .schema(schema)
            .primary_key_indices((0..num_tag).collect())
            .next_column_id(1024)
            .build()
            .unwrap();
        let table_info = TableInfoBuilder::default()
            .name(table_name.clone())
            .meta(table_meta)
            .build()
            .unwrap();
        let table = EmptyTable::from_table_info(&table_info);

        assert!(
            catalog_list
                .register_table_sync(RegisterTableRequest {
                    catalog: DEFAULT_CATALOG_NAME.to_string(),
                    schema: schema_name.clone(),
                    table_name: table_name.clone(),
                    table_id: 1024,
                    table,
                })
                .is_ok()
        );
    }

    DfTableSourceProvider::new(
        catalog_list,
        false,
        QueryContext::arc(),
        DummyDecoder::arc(),
        false,
    )
}

// {
//     input: `abs(some_metric{foo!="bar"})`,
//     expected: &Call{
//         Func: MustGetFunction("abs"),
//         Args: Expressions{
//             &VectorSelector{
//                 Name: "some_metric",
//                 LabelMatchers: []*labels.Matcher{
//                     MustLabelMatcher(labels.MatchNotEqual, "foo", "bar"),
//                     MustLabelMatcher(labels.MatchEqual, model.MetricNameLabel, "some_metric"),
//                 },
//             },
//         },
//     },
// },
async fn do_single_instant_function_call(fn_name: &'static str, plan_name: &str) {
    let prom_expr = parser::parse(&format!("{fn_name}(some_metric{{tag_0!=\"bar\"}})")).unwrap();
    let eval_stmt = EvalStmt {
        expr: prom_expr,
        start: UNIX_EPOCH,
        end: UNIX_EPOCH
            .checked_add(Duration::from_secs(100_000))
            .unwrap(),
        interval: Duration::from_secs(5),
        lookback_delta: Duration::from_secs(1),
    };

    let table_provider = build_test_table_provider(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
        1,
        1,
    )
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    let expected = String::from(
        "Filter: TEMPLATE(field_0) IS NOT NULL [timestamp:Timestamp(ms), TEMPLATE(field_0):Float64;N, tag_0:Utf8]\
            \n  Projection: some_metric.timestamp, TEMPLATE(some_metric.field_0) AS TEMPLATE(field_0), some_metric.tag_0 [timestamp:Timestamp(ms), TEMPLATE(field_0):Float64;N, tag_0:Utf8]\
            \n    PromInstantManipulate: range=[0..100000000], lookback=[1000], interval=[5000], time index=[timestamp] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n      PromSeriesDivide: tags=[\"tag_0\"] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n        Sort: some_metric.tag_0 ASC NULLS FIRST, some_metric.timestamp ASC NULLS FIRST [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
	            \n          Filter: some_metric.tag_0 != Utf8(\"bar\") AND some_metric.timestamp >= TimestampMillisecond(-999, None) AND some_metric.timestamp <= TimestampMillisecond(100000000, None) [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n            TableScan: some_metric [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]"
    ).replace("TEMPLATE", plan_name);

    assert_eq!(plan.display_indent_schema().to_string(), expected);
}

/// A native rows result reports the name of every row it publishes.
///
/// A row's name is part of what the statement answers rather than of how a result is displayed: a
/// discovered selector reports each series' identity as a name tag, so the rows of one result can be
/// named after different metrics. Every samples root therefore declares the column, and the walk
/// decides what its values are: an operator that reports a value of its own - a range function, a
/// math kernel and a folding aggregate - drops the name exactly as it drops a label, so its rows
/// carry a null one.
#[tokio::test]
async fn native_rows_declare_the_name_of_each_row() {
    for query in [
        "{tag_0=\"x\"}",
        "{tag_0=\"x\"} > 0",
        "sum by (__name__) ({tag_0=\"x\"})",
        "rate({tag_0=\"x\"}[5m])",
        "abs({tag_0=\"x\"})",
        "sum({tag_0=\"x\"})",
        "alpha_total or beta_total",
        "alpha_total and beta_total",
        "topk(1, alpha_total)",
        "sort(alpha_total)",
        "first_over_time(alpha_total[5m])",
    ] {
        let plan = build_native_fused_plan_with_provider(
            query,
            true,
            metric_discovery_provider(&["alpha_total", "beta_total"]).await,
        )
        .await;
        assert!(find_fused_series(&plan).is_some(), "{query}: {plan}");
        let name_fields = plan
            .schema()
            .fields()
            .iter()
            .filter(|field| is_metric_name_field(field))
            .collect::<Vec<_>>();
        assert_eq!(
            1,
            name_fields.len(),
            "{query}: exactly one declared name column: {:?}",
            plan.schema()
        );
        let name_field = name_fields[0];
        assert_eq!(name_field.name(), METRIC_NAME, "{query}");
        assert_eq!(name_field.data_type(), &ArrowDataType::Utf8, "{query}");
        assert!(name_field.is_nullable(), "{query}");
        // The column is appended, so the layout keeps its order: time, values, tags.
        assert_eq!(
            METRIC_NAME,
            plan.schema().fields().last().unwrap().name(),
            "{query}: the name column comes after the labels: {plan}"
        );
    }
}

/// A scalar root publishes one value and no series, so it declares no name column; `vector(n)` is a
/// samples root and declares one.
#[tokio::test]
async fn native_scalar_roots_declare_no_name_column() {
    for query in ["2", "time()", "scalar(some_metric)"] {
        let plan = build_native_fused_plan(query, true).await;
        assert!(find_fused_series(&plan).is_some(), "{query}: {plan}");
        assert!(
            !plan
                .schema()
                .fields()
                .iter()
                .any(|field| field.name() == METRIC_NAME),
            "{query}: a scalar answers one value and no series: {plan}"
        );
        assert_eq!(2, plan.schema().fields().len(), "{query}: {plan}");
    }
    let plan = build_native_fused_plan("vector(2)", true).await;
    assert!(find_fused_series(&plan).is_some(), "{plan}");
    assert_eq!(
        Some(METRIC_NAME),
        plan.schema()
            .fields()
            .last()
            .map(|field| field.name().as_str()),
        "a data-free samples root declares the column too: {plan}"
    );
}

/// The one source a discovered selector planned under its fused node.
fn fused_raw_source(plan: &LogicalPlan) -> &RawSeriesSource {
    let fused = find_fused_series(plan).unwrap_or_else(|| panic!("fused plan: {plan:?}"));
    let [LogicalPlan::Extension(extension)] = fused.children() else {
        panic!("the discovered metrics should share one source: {plan:?}");
    };
    extension
        .node
        .as_any()
        .downcast_ref::<RawSeriesSource>()
        .expect("the discovered input is a raw source")
}

/// The scope is the authority on which of the discovered metrics a caller may see. A denied table
/// never becomes a source, so its name reaches neither the plan nor the answer.
#[tokio::test]
async fn native_metric_discovery_reads_only_what_the_scope_allows() {
    SCOPE.with(|scope| {
        *scope.borrow_mut() = Some(MetricDiscoveryScope::allowed([(
            DEFAULT_CATALOG_NAME.to_string(),
            DEFAULT_SCHEMA_NAME.to_string(),
            "alpha_total".to_string(),
        )]))
    });
    let plan = build_native_fused_plan_with_provider(
        "{tag_0=\"x\"}",
        true,
        metric_discovery_provider(&["alpha_total", "beta_total"]).await,
    )
    .await;
    let formatted = format!("{plan:?}");
    assert!(formatted.contains("alpha_total"), "{formatted}");
    assert!(!formatted.contains("beta_total"), "{formatted}");
    let source = fused_raw_source(&plan);
    assert_eq!("alpha_total", source.metric_name(), "{plan:?}");
    assert!(
        source.bindings().is_empty(),
        "the denied metric is not bound to the source: {plan:?}"
    );
    SCOPE.with(|scope| *scope.borrow_mut() = None);
}

/// Compatible discovered metrics on one physical table share one scan and one source carrying
/// their logical table-id to name bindings.
#[tokio::test]
async fn native_metric_discovery_shares_one_scan_for_physical_metrics() {
    let plan = build_native_fused_plan_with_provider(
        "{tag_0=\"x\"}",
        true,
        metric_discovery_provider(&["alpha_total", "beta_total"]).await,
    )
    .await;
    let source = fused_raw_source(&plan);
    let names = source
        .bindings()
        .iter()
        .map(|(_, name)| name.to_string())
        .collect::<Vec<_>>();
    assert_eq!(
        vec!["alpha_total".to_string(), "beta_total".to_string()],
        names,
        "{plan:?}"
    );
    assert!(
        source.tags().iter().any(|tag| tag == "__name__"),
        "{source:?}"
    );
}

/// A discovered selector applies the same field selection and refusal as a named one; a field no
/// discovered table carries leaves discovery no source at all.
#[tokio::test]
async fn native_metric_discovery_applies_field_selection_to_each_metric() {
    let query =
        r#"{__name__=~"alpha_total|beta_total", __field__="field_0", __field__!="field_0"}"#;
    assert_eq!(
        "selector_reads_no_field",
        native_decline_reason(
            query,
            metric_discovery_provider(&["alpha_total", "beta_total"]).await
        )
        .await,
        "`{query}`"
    );
    let plan = build_native_fused_plan_with_provider(
        r#"{__name__=~"alpha_total|beta_total", __field__="field_0"}"#,
        true,
        metric_discovery_provider(&["alpha_total", "beta_total"]).await,
    )
    .await;
    assert_eq!(
        Some(vec!["field_0"]),
        scan_projected_field_names(&plan),
        "{plan}"
    );
    // The field filter drops both discovered tables before a scan is built.
    let plan = build_native_fused_plan_with_provider(
        r#"{__name__=~"alpha_total|beta_total", __field__="nonexistent"}"#,
        true,
        metric_discovery_provider(&["alpha_total", "beta_total"]).await,
    )
    .await;
    assert!(find_fused_series(&plan).is_some(), "{plan:?}");
    let mut bindings = Vec::new();
    discovered_bindings(&plan, &mut bindings);
    assert!(
        bindings.is_empty(),
        "no discovered table carries `nonexistent`, so the selection reads no table: {plan:?}"
    );
}

/// A non-nullable physical tag keeps a metric that misses it on its own scan: a shared scan would
/// translate the matcher over a schema that denies the missing tag's NULL, while the metric's own
/// projection reads the missing tag as the empty string.
#[tokio::test]
async fn native_metric_discovery_keeps_missing_tag_rows_on_non_nullable_physical_catalog()
-> datafusion::error::Result<()> {
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};

    let specs = [
        (
            (DEFAULT_SCHEMA_NAME.to_string(), "alpha_total".to_string()),
            2,
            1,
        ),
        (
            (DEFAULT_SCHEMA_NAME.to_string(), "beta_total".to_string()),
            1,
            1,
        ),
    ];
    let tags = vec![
        vec!["tag_0".to_string(), "tag_1".to_string()],
        vec!["tag_0".to_string()],
    ];
    let provider = build_test_table_provider_with_tsid_tag_names_and_physical_tables(
        &specs,
        &tags,
        None,
        PhysicalTableLayout::Shared {
            tags_nullable: false,
            narthex: false,
        },
    )
    .await;
    let state = build_query_engine_state();
    let plan = PromPlanner::stmt_to_plan_with_annotations(
        provider,
        &build_eval_stmt(r#"{__name__=~"alpha_total|beta_total", tag_1!="y"}"#),
        &state,
        None,
        true,
    )
    .await?;
    let optimized = state.optimize_logical_plan(plan)?;

    let mut beta_scans = 0usize;
    let mut beta_projects_tag_1 = false;
    let mut beta_filters_tag_1 = false;
    let mut beta_filters_false = false;
    let _ = optimized.apply(|node| {
        if let LogicalPlan::Extension(Extension { node }) = node
            && let Some(source) = node.as_any().downcast_ref::<RawSeriesSource>()
            && source.metric_name() == "beta_total"
            && source.bindings().is_empty()
            && let Some(LogicalPlan::TableScan(scan)) = source.inputs().into_iter().next()
        {
            beta_scans += 1;
            beta_projects_tag_1 = scan
                .projected_schema
                .fields()
                .iter()
                .any(|field| field.name() == "tag_1");
            for filter in &scan.filters {
                let _ = filter.apply(|expr| {
                    if matches!(expr, DfExpr::Column(column) if column.name == "tag_1") {
                        beta_filters_tag_1 = true;
                    }
                    if matches!(expr, DfExpr::Literal(ScalarValue::Boolean(Some(false)), _)) {
                        beta_filters_false = true;
                    }
                    Ok(TreeNodeRecursion::Continue)
                })?;
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;

    assert_eq!(
        1, beta_scans,
        "beta keeps an independent scan: {optimized:?}"
    );
    assert!(
        !beta_projects_tag_1,
        "beta's scan projects no tag_1: {optimized:?}"
    );
    assert!(
        !beta_filters_tag_1,
        "beta's filters never test tag_1: {optimized:?}"
    );
    assert!(
        !beta_filters_false,
        "beta's filters never reject every row: {optimized:?}"
    );
    Ok(())
}

#[tokio::test]
async fn native_metric_discovery_limit_counts_grouped_scan_as_one() {
    let names = (0..=1024)
        .map(|index| format!("grouped_metric_{index}"))
        .collect::<Vec<_>>();
    let name_refs = names.iter().map(String::as_str).collect::<Vec<_>>();
    let plan = build_native_fused_plan_with_provider(
        "{tag_0=\"x\"}",
        true,
        metric_discovery_provider(&name_refs).await,
    )
    .await;
    let source = fused_raw_source(&plan);
    assert_eq!(1025, source.bindings().len(), "{plan:?}");
}

#[tokio::test]
async fn native_metric_discovery_limit_refuses_independent_scans() {
    let names = (0..=1024)
        .map(|index| format!("independent_metric_{index}"))
        .collect::<Vec<_>>();
    let name_refs = names.iter().map(String::as_str).collect::<Vec<_>>();
    let (specs, tags) = metric_discovery_specs(&name_refs);
    let provider = build_test_table_provider_with_tsid_tag_names_and_physical_tables(
        &specs,
        &tags,
        None,
        PhysicalTableLayout::PerLogical,
    )
    .await;
    let err = PromPlanner::stmt_to_plan_with_annotations(
        provider,
        &build_eval_stmt("{tag_0=\"x\"}"),
        &build_query_engine_state(),
        None,
        true,
    )
    .await
    .expect_err("more than 1024 independent discovered scans must be refused");
    assert_eq!(err.status_code(), StatusCode::PlanQuery, "{err:?}");
    let debug = format!("{err:?}");
    assert!(
        debug.contains("1024 independent scans"),
        "the refusal names the scan limit: {debug}"
    );
}

/// Two metric-engine metrics, each a logical table over its **own** physical table, whose single
/// `Float64` value field the two physical tables name differently: `sensor_a` stores `temperature`,
/// `sensor_b` stores `humidity`.
///
/// Nothing else lines the two tables up. Discovery finds them because they are logical metric
/// tables, and each reads through its own physical table, which is what lets the value field be
/// named per metric.
async fn distinctly_named_value_fields_provider(
    tables: &[(&str, &[&str])],
) -> DfTableSourceProvider {
    let tables = tables
        .iter()
        .map(|(name, fields)| {
            (
                *name,
                *fields,
                ConcreteDataType::timestamp_millisecond_datatype(),
            )
        })
        .collect::<Vec<_>>();
    value_fields_provider_with_units(&tables).await
}

/// [`distinctly_named_value_fields_provider`] with the unit each pair of tables stores its time
/// index in.
async fn value_fields_provider_with_units(
    tables: &[(&str, &[&str], ConcreteDataType)],
) -> DfTableSourceProvider {
    let catalog_list = MemoryCatalogManager::with_default_setup();
    for (index, (name, fields, time_index)) in tables.iter().enumerate() {
        let physical = format!("{name}_phy");
        let physical_table_id = 512 + index as u32;
        let table_id = 1024 + index as u32;
        {
            let mut columns = vec![
                ColumnSchema::new(
                    DATA_SCHEMA_TABLE_ID_COLUMN_NAME.to_string(),
                    ConcreteDataType::uint32_datatype(),
                    false,
                ),
                ColumnSchema::new(
                    DATA_SCHEMA_TSID_COLUMN_NAME.to_string(),
                    ConcreteDataType::uint64_datatype(),
                    false,
                ),
                ColumnSchema::new("host", ConcreteDataType::string_datatype(), false),
                ColumnSchema::new("timestamp", time_index.clone(), false).with_time_index(true),
            ];
            for field in fields.iter() {
                columns.push(ColumnSchema::new(
                    (*field).to_string(),
                    ConcreteDataType::float64_datatype(),
                    true,
                ));
            }
            let schema = Arc::new(Schema::new(columns));
            let mut options = table::requests::TableOptions::default();
            options
                .extra_options
                .insert(PHYSICAL_TABLE_METADATA_KEY.to_string(), "true".to_string());
            let table_meta = TableMetaBuilder::empty()
                .schema(schema)
                .options(options)
                .primary_key_indices(vec![0, 1, 2])
                .value_indices((4..4 + fields.len()).collect())
                .engine(METRIC_ENGINE_NAME.to_string())
                .next_column_id(1024)
                .build()
                .unwrap();
            let table_info = TableInfoBuilder::default()
                .table_id(physical_table_id)
                .name(physical.clone())
                .meta(table_meta)
                .build()
                .unwrap();
            assert!(
                catalog_list
                    .register_table_sync(RegisterTableRequest {
                        catalog: DEFAULT_CATALOG_NAME.to_string(),
                        schema: DEFAULT_SCHEMA_NAME.to_string(),
                        table_name: physical.clone(),
                        table_id: physical_table_id,
                        table: EmptyTable::from_table_info(&table_info),
                    })
                    .is_ok()
            );
        }
        {
            let mut columns = vec![
                ColumnSchema::new("host", ConcreteDataType::string_datatype(), false),
                ColumnSchema::new("timestamp", time_index.clone(), false).with_time_index(true),
            ];
            for field in fields.iter() {
                columns.push(ColumnSchema::new(
                    (*field).to_string(),
                    ConcreteDataType::float64_datatype(),
                    true,
                ));
            }
            let schema = Arc::new(Schema::new(columns));
            let mut options = table::requests::TableOptions::default();
            options
                .extra_options
                .insert(LOGICAL_TABLE_METADATA_KEY.to_string(), physical);
            let table_meta = TableMetaBuilder::empty()
                .schema(schema)
                .options(options)
                .primary_key_indices(vec![0])
                .value_indices((2..2 + fields.len()).collect())
                .engine(METRIC_ENGINE_NAME.to_string())
                .next_column_id(1024)
                .build()
                .unwrap();
            let table_info = TableInfoBuilder::default()
                .table_id(table_id)
                .name((*name).to_string())
                .meta(table_meta)
                .build()
                .unwrap();
            assert!(
                catalog_list
                    .register_table_sync(RegisterTableRequest {
                        catalog: DEFAULT_CATALOG_NAME.to_string(),
                        schema: DEFAULT_SCHEMA_NAME.to_string(),
                        table_name: (*name).to_string(),
                        table_id,
                        table: EmptyTable::from_table_info(&table_info),
                    })
                    .is_ok()
            );
        }
    }
    let mut context = (*QueryContext::arc()).clone();
    context.set_metric_discovery_scope(SCOPE.with(|scope| {
        scope
            .borrow()
            .clone()
            .unwrap_or(MetricDiscoveryScope::Unrestricted)
    }));
    DfTableSourceProvider::new(
        catalog_list,
        false,
        Arc::new(context),
        DummyDecoder::arc(),
        false,
    )
}

/// The value field names a raw frame plan declares, in frame order.
fn frame_value_fields(plan: &LogicalPlan) -> Vec<String> {
    let field = plan
        .schema()
        .fields()
        .iter()
        .find(|field| field.name() == "fields")
        .unwrap_or_else(|| panic!("no fields column in {plan:?}"))
        .clone();
    let datafusion::arrow::datatypes::DataType::Struct(members) = field.data_type() else {
        panic!("the fields column is not a struct: {plan:?}");
    };
    members.iter().map(|member| member.name().clone()).collect()
}

/// The metric name and the value fields every discovered source of `plan` binds physically.
fn discovered_bindings(plan: &LogicalPlan, out: &mut Vec<(String, Vec<String>)>) {
    if let LogicalPlan::Extension(extension) = plan
        && let Some(source) = extension.node.as_any().downcast_ref::<RawSeriesSource>()
    {
        out.push((source.metric_name().to_string(), source.fields().to_vec()));
    }
    for input in plan.inputs() {
        discovered_bindings(input, out);
    }
}

/// The union that holds the sources of the one selector `plan` reads.
fn discovered_union(plan: &LogicalPlan) -> Option<&datafusion::logical_expr::Union> {
    if let LogicalPlan::Union(union) = plan {
        return Some(union);
    }
    plan.inputs().into_iter().find_map(discovered_union)
}

/// A discovered selector reads one `Float64` value field per metric, and two metrics may name it
/// for themselves: the answer is two series distinguished by `__name__`, each carrying its own
/// table's samples.
///
/// The union states one frame layout for every source, so a source whose table names its one value
/// field otherwise re-declares only that name, above the read and below the union, while it keeps
/// reading its own table's column.
#[tokio::test]
async fn native_metric_discovery_redeclares_the_value_field_two_tables_name_differently() {
    let plan = distinctly_named_discovery_plan().await;
    let display = plan.display_indent().to_string();
    assert!(display.contains("FusedSeries"), "{display}");
    let union = discovered_union(&plan).unwrap_or_else(|| panic!("no union in {display}"));
    assert_eq!(2, union.inputs.len(), "{display}");

    // Each source still binds its own table's column, so the physical read is unchanged.
    let mut bindings = Vec::new();
    discovered_bindings(&plan, &mut bindings);
    bindings.sort();
    assert_eq!(
        vec![
            ("sensor_a".to_string(), vec!["temperature".to_string()]),
            ("sensor_b".to_string(), vec!["humidity".to_string()]),
        ],
        bindings,
        "{display}"
    );

    // The frames the union combines all name the same one field, which is what the fused node
    // decodes them by.
    assert_eq!(
        vec![vec!["temperature".to_string()]; 2],
        union
            .inputs
            .iter()
            .map(|child| frame_value_fields(child))
            .collect::<Vec<_>>(),
        "{display}"
    );

    // The metric that already names its field that way is read as it is: only the other one is
    // re-declared, directly over its own source.
    assert!(
        matches!(union.inputs[0].as_ref(), LogicalPlan::Extension(extension)
            if extension.node.as_any().is::<RawSeriesSource>()),
        "the first metric needs no re-declaration: {display}"
    );
    let LogicalPlan::Extension(extension) = union.inputs[1].as_ref() else {
        panic!("the second metric is not re-declared: {display}");
    };
    let redeclare = extension
        .node
        .as_any()
        .downcast_ref::<FrameRedeclare>()
        .unwrap_or_else(|| panic!("the second metric has no re-declaration: {display}"));
    assert_eq!("temperature", redeclare.field(), "{display}");
    let [LogicalPlan::Extension(source)] = redeclare.inputs().as_slice() else {
        panic!("the re-declaration does not sit on one source: {display}");
    };
    assert!(
        source.node.as_any().is::<RawSeriesSource>(),
        "the re-declaration does not sit on the source: {display}"
    );
}

/// `sensor_a` reads its own physical metric table carrying `temperature`; `sensor_b` and
/// `sensor_c` share one physical metric table carrying `humidity`.
async fn mixed_value_field_groups_provider() -> DfTableSourceProvider {
    let catalog_list = MemoryCatalogManager::with_default_setup();
    let groups: [(&str, u32, &[&str], &str); 2] = [
        ("single_phy", 512, &["sensor_a"], "temperature"),
        ("shared_phy", 513, &["sensor_b", "sensor_c"], "humidity"),
    ];
    let mut next_logical_id = 1024u32;
    for (physical, physical_table_id, logicals, field) in groups {
        let columns = vec![
            ColumnSchema::new(
                DATA_SCHEMA_TABLE_ID_COLUMN_NAME.to_string(),
                ConcreteDataType::uint32_datatype(),
                false,
            ),
            ColumnSchema::new(
                DATA_SCHEMA_TSID_COLUMN_NAME.to_string(),
                ConcreteDataType::uint64_datatype(),
                false,
            ),
            ColumnSchema::new("host", ConcreteDataType::string_datatype(), true),
            ColumnSchema::new(
                "timestamp",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true),
            ColumnSchema::new(
                field.to_string(),
                ConcreteDataType::float64_datatype(),
                true,
            ),
        ];
        let schema = Arc::new(Schema::new(columns));
        let mut options = table::requests::TableOptions::default();
        options
            .extra_options
            .insert(PHYSICAL_TABLE_METADATA_KEY.to_string(), "true".to_string());
        let table_meta = TableMetaBuilder::empty()
            .schema(schema)
            .options(options)
            .primary_key_indices(vec![0, 1, 2])
            .value_indices(vec![4])
            .engine(METRIC_ENGINE_NAME.to_string())
            .next_column_id(1024)
            .build()
            .unwrap();
        let table_info = TableInfoBuilder::default()
            .table_id(physical_table_id)
            .name(physical.to_string())
            .meta(table_meta)
            .build()
            .unwrap();
        assert!(
            catalog_list
                .register_table_sync(RegisterTableRequest {
                    catalog: DEFAULT_CATALOG_NAME.to_string(),
                    schema: DEFAULT_SCHEMA_NAME.to_string(),
                    table_name: physical.to_string(),
                    table_id: physical_table_id,
                    table: EmptyTable::from_table_info(&table_info),
                })
                .is_ok()
        );
        for logical in logicals {
            let columns = vec![
                ColumnSchema::new("host", ConcreteDataType::string_datatype(), false),
                ColumnSchema::new(
                    "timestamp",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                )
                .with_time_index(true),
                ColumnSchema::new(
                    field.to_string(),
                    ConcreteDataType::float64_datatype(),
                    true,
                ),
            ];
            let schema = Arc::new(Schema::new(columns));
            let mut options = table::requests::TableOptions::default();
            options
                .extra_options
                .insert(LOGICAL_TABLE_METADATA_KEY.to_string(), physical.to_string());
            let table_meta = TableMetaBuilder::empty()
                .schema(schema)
                .options(options)
                .primary_key_indices(vec![0])
                .value_indices(vec![2])
                .engine(METRIC_ENGINE_NAME.to_string())
                .next_column_id(1024)
                .build()
                .unwrap();
            let table_id = next_logical_id;
            next_logical_id += 1;
            let table_info = TableInfoBuilder::default()
                .table_id(table_id)
                .name((*logical).to_string())
                .meta(table_meta)
                .build()
                .unwrap();
            assert!(
                catalog_list
                    .register_table_sync(RegisterTableRequest {
                        catalog: DEFAULT_CATALOG_NAME.to_string(),
                        schema: DEFAULT_SCHEMA_NAME.to_string(),
                        table_name: (*logical).to_string(),
                        table_id,
                        table: EmptyTable::from_table_info(&table_info),
                    })
                    .is_ok()
            );
        }
    }
    let mut context = (*QueryContext::arc()).clone();
    context.set_metric_discovery_scope(SCOPE.with(|scope| {
        scope
            .borrow()
            .clone()
            .unwrap_or(MetricDiscoveryScope::Unrestricted)
    }));
    DfTableSourceProvider::new(
        catalog_list,
        false,
        Arc::new(context),
        DummyDecoder::arc(),
        false,
    )
}

/// A shared physical scan keeps its name bindings when it re-declares its separately named value
/// field beside a group that already publishes the canonical field.
#[tokio::test]
async fn native_metric_discovery_redeclares_a_separate_group_beside_a_shared_scan() {
    let plan = build_native_fused_plan_with_provider(
        r#"{__name__=~"sensor_a|sensor_b|sensor_c", host="h"}"#,
        true,
        mixed_value_field_groups_provider().await,
    )
    .await;
    let display = plan.display_indent().to_string();
    let union = discovered_union(&plan).unwrap_or_else(|| panic!("no union in {display}"));
    assert_eq!(2, union.inputs.len(), "{display}");

    let LogicalPlan::Extension(separate) = union.inputs[0].as_ref() else {
        panic!("the canonical group is not a raw source: {display}");
    };
    let separate_source = separate
        .node
        .as_any()
        .downcast_ref::<RawSeriesSource>()
        .unwrap_or_else(|| panic!("the canonical group is not a raw source: {display}"));
    assert_eq!("sensor_a", separate_source.metric_name(), "{display}");
    assert_eq!(
        vec!["temperature".to_string()],
        separate_source.fields().to_vec(),
        "{display}"
    );

    let LogicalPlan::Extension(shared) = union.inputs[1].as_ref() else {
        panic!("the shared group is not a re-declaration: {display}");
    };
    let redeclare = shared
        .node
        .as_any()
        .downcast_ref::<FrameRedeclare>()
        .unwrap_or_else(|| panic!("the shared group is not a re-declaration: {display}"));
    assert_eq!("temperature", redeclare.field(), "{display}");
    let [LogicalPlan::Extension(source)] = redeclare.inputs().as_slice() else {
        panic!("the re-declaration does not sit on one source: {display}");
    };
    let source = source
        .node
        .as_any()
        .downcast_ref::<RawSeriesSource>()
        .unwrap_or_else(|| panic!("the shared group is not a raw source: {display}"));
    let mut names = source
        .bindings()
        .iter()
        .map(|(_, name)| name.to_string())
        .collect::<Vec<_>>();
    names.sort();
    assert_eq!(
        vec!["sensor_b".to_string(), "sensor_c".to_string()],
        names,
        "the re-declared shared scan still binds both metric names: {display}"
    );
    assert_eq!(
        vec!["humidity".to_string()],
        source.fields().to_vec(),
        "{display}"
    );
    assert_eq!(
        vec![vec!["temperature".to_string()]; 2],
        union
            .inputs
            .iter()
            .map(|child| frame_value_fields(child))
            .collect::<Vec<_>>(),
        "{display}"
    );
}

/// A discovered metric whose table names its one value field the way its neighbour does needs no
/// re-declaration: the sources already publish the same layout, and nothing is inserted.
#[tokio::test]
async fn native_metric_discovery_leaves_a_shared_value_field_name_alone() {
    let plan = build_native_fused_plan_with_provider(
        r#"{__name__=~"sensor_a|sensor_b", host="h"}"#,
        true,
        distinctly_named_value_fields_provider(&[
            ("sensor_a", &["value"]),
            ("sensor_b", &["value"]),
        ])
        .await,
    )
    .await;
    let display = plan.display_indent().to_string();
    let union = discovered_union(&plan).unwrap_or_else(|| panic!("no union in {display}"));
    // Every source is its own union child, with no node between it and the union.
    for child in &union.inputs {
        assert!(
            matches!(child.as_ref(), LogicalPlan::Extension(extension)
                if extension.node.as_any().is::<RawSeriesSource>()),
            "a shared field name needs no re-declaration: {display}"
        );
    }
    assert_eq!(
        vec![vec!["value".to_string()]; 2],
        union
            .inputs
            .iter()
            .map(|child| frame_value_fields(child))
            .collect::<Vec<_>>(),
        "{display}"
    );
}

/// Plans `{__name__=~"sensor_a|sensor_b", host="h"}` over the two metrics whose tables name their
/// one `Float64` value field differently.
async fn distinctly_named_discovery_plan() -> LogicalPlan {
    build_native_fused_plan_with_provider(
        r#"{__name__=~"sensor_a|sensor_b", host="h"}"#,
        true,
        distinctly_named_value_fields_provider(&[
            ("sensor_a", &["temperature"]),
            ("sensor_b", &["humidity"]),
        ])
        .await,
    )
    .await
}

/// A `__field__` matcher that names a column only some of the discovered tables carry selects the
/// metrics that carry it, so `sensor_a`'s `temperature` is read and `sensor_b`, whose table stores
/// `humidity`, is not one of this selector's sources.
///
/// The name matchers are a regex, so the answer is the same in either order the alternatives are
/// stated in: discovery sorts the candidates, and a metric that cannot satisfy the field matcher is
/// dropped rather than refusing the statement.
#[tokio::test]
async fn native_metric_discovery_selects_the_field_the_metric_carries() {
    for (query, expected) in [
        (
            r#"{__name__=~"sensor_a|sensor_b", __field__="temperature"}"#,
            ("sensor_a", "temperature"),
        ),
        (
            r#"{__name__=~"sensor_b|sensor_a", __field__="temperature"}"#,
            ("sensor_a", "temperature"),
        ),
        (
            r#"{__name__=~"sensor_b|sensor_a", __field__="humidity"}"#,
            ("sensor_b", "humidity"),
        ),
    ] {
        let plan = build_native_fused_plan_with_provider(
            query,
            true,
            distinctly_named_value_fields_provider(&[
                ("sensor_a", &["temperature"]),
                ("sensor_b", &["humidity"]),
            ])
            .await,
        )
        .await;
        let display = plan.display_indent().to_string();
        let mut bindings = Vec::new();
        discovered_bindings(&plan, &mut bindings);
        assert_eq!(
            vec![(expected.0.to_string(), vec![expected.1.to_string()])],
            bindings,
            "`{query}`: only the metric carrying the named field is read: {display}"
        );
        assert!(
            discovered_union(&plan).is_none(),
            "`{query}`: one metric is left, so there is nothing to union: {display}"
        );
    }
}

/// The scan limit counts the candidates left after a `=` `__field__` matcher narrows them:
/// 1026 tables with one carrying `field_1` read that one, while a field every other table carries
/// still refuses.
#[tokio::test]
async fn native_metric_discovery_limit_counts_the_tables_a_field_selects() {
    let query = r#"{__name__=~"metric_.*", __field__="field_1"}"#;
    let plan =
        build_native_fused_plan_with_provider(query, true, discovery_limit_provider().await).await;
    let display = plan.display_indent().to_string();
    let mut bindings = Vec::new();
    discovered_bindings(&plan, &mut bindings);
    assert_eq!(
        vec![("metric_0000".to_string(), vec!["field_1".to_string()])],
        bindings,
        "`{query}`: only the metric carrying the selected field is read: {display}"
    );
    assert!(
        discovered_union(&plan).is_none(),
        "`{query}`: one metric is left, so there is nothing to union: {display}"
    );

    let query = r#"{__name__=~"metric_.*", __field__="field_0"}"#;
    let error = PromPlanner::stmt_to_plan_with_annotations(
        discovery_limit_provider().await,
        &build_eval_stmt(query),
        &build_query_engine_state(),
        None,
        true,
    )
    .await
    .expect_err("every other table carries `field_0`, over the scan limit");
    assert_eq!(
        format!("the selector plans more than {MAX_DISCOVERED_SCANS} independent scans; narrow it"),
        planning_error_message(error),
    );
}

/// A named metric whose table lacks the field the selector names is refused: only discovery selects
/// among the metrics that carry the column, and one table has nothing to choose between.
#[tokio::test]
async fn native_named_metric_missing_the_selected_field_is_still_refused() {
    assert_eq!(
        "field_selector_names_a_column_the_table_lacks",
        native_decline_reason(
            r#"sensor_b{__field__="temperature"}"#,
            distinctly_named_value_fields_provider(&[
                ("sensor_a", &["temperature"]),
                ("sensor_b", &["humidity"]),
            ])
            .await,
        )
        .await,
        "a named table that lacks the column is an error, not an empty selection"
    );
}

/// The scope is what decides which candidates discovery may consider, so a `__field__` matcher is
/// resolved over the tables the caller may see: `sensor_b` carries no `temperature`, so the
/// caller's selection reads no table, and the plan may not name `sensor_a`, which this caller may
/// not read.
#[tokio::test]
async fn native_metric_discovery_selects_the_named_field_within_the_scope() {
    SCOPE.with(|scope| {
        *scope.borrow_mut() = Some(MetricDiscoveryScope::allowed([(
            DEFAULT_CATALOG_NAME.to_string(),
            DEFAULT_SCHEMA_NAME.to_string(),
            "sensor_b".to_string(),
        )]))
    });
    let provider = distinctly_named_value_fields_provider(&[
        ("sensor_a", &["temperature"]),
        ("sensor_b", &["humidity"]),
    ])
    .await;
    let planned = PromPlanner::stmt_to_plan_with_annotations(
        provider,
        &build_eval_stmt(r#"{__name__=~"sensor_a|sensor_b", __field__="temperature"}"#),
        &build_query_engine_state(),
        None,
        true,
    )
    .await;
    SCOPE.with(|scope| *scope.borrow_mut() = None);

    let plan = planned.expect("the selection is answered by the empty input");
    let display = plan.display_indent().to_string();
    let mut bindings = Vec::new();
    discovered_bindings(&plan, &mut bindings);
    assert!(
        bindings.is_empty(),
        "the only permitted candidate does not carry `temperature`: {display}"
    );
    assert_eq!(
        vec!["temperature".to_string()],
        frame_value_fields(
            find_fused_series(&plan)
                .expect("the selection stays on the native route")
                .children()
                .first()
                .expect("one empty input")
        ),
        "the empty input declares the field the matcher names: {display}"
    );
}

/// A `__field__` selection a candidate cannot resolve states the refusal one table alone states
/// instead of being dropped: a literal `!=` (a known limitation: discovery does not treat it as a
/// literal `!~`) names a column a discovered table's one value field satisfies only by being that
/// column, so it keeps every candidate for the per-table refusal, as does a selection of more than
/// one `=` matcher.
#[tokio::test]
async fn native_metric_discovery_refuses_a_field_selection_one_table_cannot_resolve() {
    for query in [
        r#"{__name__=~"sensor_a|sensor_b", __field__="temperature", __field__!="pressure"}"#,
        r#"{__name__=~"sensor_a|sensor_b", __field__="temperature", __field__="pressure"}"#,
        r#"{__name__=~"sensor_a|sensor_b", __field__!="pressure"}"#,
        r#"{__name__=~"sensor_a|sensor_b", __field__=~"temperature", __field__!="pressure"}"#,
    ] {
        assert_eq!(
            "field_selector_names_a_column_the_table_lacks",
            native_decline_reason(
                query,
                distinctly_named_value_fields_provider(&[
                    ("sensor_a", &["temperature"]),
                    ("sensor_b", &["humidity"]),
                ])
                .await,
            )
            .await,
            "`{query}`: `sensor_a` lacks `pressure`, which the selection names"
        );
    }

    // The same literal `!=` naming a candidate's own one value field reads no field there.
    assert_eq!(
        "selector_reads_no_field",
        native_decline_reason(
            r#"{__name__=~"sensor_a|sensor_b", __field__!="temperature"}"#,
            distinctly_named_value_fields_provider(&[
                ("sensor_a", &["temperature"]),
                ("sensor_b", &["humidity"]),
            ])
            .await,
        )
        .await,
        "`sensor_a`'s one value field is the column `!=` excludes"
    );
}

/// A selection every candidate can resolve reads the same field from each; a positive `=~` matcher
/// drops the candidates whose one field it does not match before any re-declaration.
#[tokio::test]
async fn native_metric_discovery_resolves_a_field_selection_per_table() {
    let query = r#"{__name__=~"sensor_a|sensor_b", __field__="temperature"}"#;
    let plan = build_native_fused_plan_with_provider(
        query,
        true,
        distinctly_named_value_fields_provider(&[
            ("sensor_a", &["temperature"]),
            ("sensor_b", &["temperature"]),
        ])
        .await,
    )
    .await;
    let display = plan.display_indent().to_string();
    let mut bindings = Vec::new();
    discovered_bindings(&plan, &mut bindings);
    assert_eq!(
        vec![
            ("sensor_a".to_string(), vec!["temperature".to_string()]),
            ("sensor_b".to_string(), vec!["temperature".to_string()]),
        ],
        bindings,
        "`{query}`: both metrics read the selected field: {display}"
    );

    let query = r#"{__name__=~"sensor_a|sensor_b", __field__=~"pressure|humidity"}"#;
    let plan = build_native_fused_plan_with_provider(
        query,
        true,
        distinctly_named_value_fields_provider(&[
            ("sensor_a", &["pressure"]),
            ("sensor_b", &["temperature"]),
        ])
        .await,
    )
    .await;
    let display = plan.display_indent().to_string();
    let mut bindings = Vec::new();
    discovered_bindings(&plan, &mut bindings);
    assert_eq!(
        vec![("sensor_a".to_string(), vec!["pressure".to_string()])],
        bindings,
        "`{query}`: `sensor_b`'s one field matches the regex nowhere, so it is no source, while `sensor_a` reads `pressure`: {display}"
    );
    assert!(
        discovered_union(&plan).is_none(),
        "`{query}`: one metric is left, so there is nothing to union or re-declare: {display}"
    );

    let query = r#"{__name__=~"sensor_a|sensor_b", __field__=~"pressure", __field__!~"humidity"}"#;
    let plan = build_native_fused_plan_with_provider(
        query,
        true,
        distinctly_named_value_fields_provider(&[
            ("sensor_a", &["pressure"]),
            ("sensor_b", &["temperature"]),
        ])
        .await,
    )
    .await;
    let display = plan.display_indent().to_string();
    let mut bindings = Vec::new();
    discovered_bindings(&plan, &mut bindings);
    assert_eq!(
        vec![("sensor_a".to_string(), vec!["pressure".to_string()])],
        bindings,
        "`{query}`: the positive regex picks the field, while `sensor_b`'s one field matches it nowhere: {display}"
    );
    assert!(
        discovered_union(&plan).is_none(),
        "`{query}`: one metric is left, so there is nothing to union: {display}"
    );
}

/// A negative `__field__` matcher drops the tables whose one value field it matches: over
/// `sensor_a(temperature)` and `sensor_b(humidity)`, `!~"temperature"` reads `sensor_b` alone, and
/// a positive regex beside it selects among the tables the negative matcher leaves.
#[tokio::test]
async fn native_metric_discovery_drops_the_tables_a_negative_field_matcher_matches() {
    for (query, expected) in [
        (
            r#"sum({__name__=~"sensor_a|sensor_b", __field__!~"temperature"})"#,
            ("sensor_b", "humidity"),
        ),
        (
            r#"{__name__=~"sensor_a|sensor_b", __field__=~"temperature|humidity", __field__!~"humidity"}"#,
            ("sensor_a", "temperature"),
        ),
        (
            r#"{__name__=~"sensor_a|sensor_b", __field__=~"temperature", __field__!~"humidity"}"#,
            ("sensor_a", "temperature"),
        ),
        (
            r#"{__name__=~"sensor_a|sensor_b", __field__!~"humidity|pressure"}"#,
            ("sensor_a", "temperature"),
        ),
    ] {
        let plan = build_native_fused_plan_with_provider(
            query,
            true,
            distinctly_named_value_fields_provider(&[
                ("sensor_a", &["temperature"]),
                ("sensor_b", &["humidity"]),
            ])
            .await,
        )
        .await;
        let display = plan.display_indent().to_string();
        let mut bindings = Vec::new();
        discovered_bindings(&plan, &mut bindings);
        assert_eq!(
            vec![(expected.0.to_string(), vec![expected.1.to_string()])],
            bindings,
            "`{query}`: only the metric whose field the negative matcher leaves is read: {display}"
        );
        assert!(
            discovered_union(&plan).is_none(),
            "`{query}`: one metric is left, so there is nothing to union: {display}"
        );
    }
}

/// Separate positive `=~` `__field__` matchers are a union, as the existing planner's selection
/// unions them: a table whose one field either regex selects is a source, and a table neither
/// selects is not one.
#[tokio::test]
async fn native_metric_discovery_positive_field_regexes_or_keeps_each_matching_table() {
    let plan = build_native_fused_plan_with_provider(
        r#"{__name__=~"sensor_a|sensor_b|sensor_c", __field__=~"pressure", __field__=~"temperature"}"#,
        true,
        distinctly_named_value_fields_provider(&[
            ("sensor_a", &["pressure"]),
            ("sensor_b", &["temperature"]),
            ("sensor_c", &["humidity"]),
        ])
        .await,
    )
    .await;
    let mut bindings = Vec::new();
    discovered_bindings(&plan, &mut bindings);
    assert_eq!(
        vec![
            ("sensor_a".to_string(), vec!["pressure".to_string()]),
            ("sensor_b".to_string(), vec!["temperature".to_string()]),
        ],
        bindings,
        "each metric whose one field either regex selects is a source: {}",
        plan.display_indent()
    );
}

/// A `__field__` selection no candidate's one value field satisfies reads no table and answers the
/// empty vector, under the field the empty layout declares.
#[tokio::test]
async fn native_metric_discovery_reads_no_table_for_a_field_selection_no_field_passes() {
    for (query, declared) in [
        (
            r#"{__name__=~"sensor_a|sensor_b", __field__="pressure"}"#,
            "pressure",
        ),
        (
            r#"{__name__=~"sensor_a|sensor_b", __field__=~"pressure"}"#,
            DEFAULT_FIELD_COLUMN,
        ),
        (
            r#"{__name__=~"sensor_a|sensor_b", __field__!~"temperature|humidity"}"#,
            DEFAULT_FIELD_COLUMN,
        ),
    ] {
        let plan = build_native_fused_plan_with_provider(
            query,
            true,
            distinctly_named_value_fields_provider(&[
                ("sensor_a", &["temperature"]),
                ("sensor_b", &["humidity"]),
            ])
            .await,
        )
        .await;
        let display = plan.display_indent().to_string();
        let fused = find_fused_series(&plan)
            .unwrap_or_else(|| panic!("`{query}` left the native route: {display}"));
        let mut bindings = Vec::new();
        discovered_bindings(&plan, &mut bindings);
        assert!(
            bindings.is_empty(),
            "`{query}`: no candidate's one field passes the selection, so it reads no table: {display}"
        );
        let [LogicalPlan::EmptyRelation(relation)] = fused.children() else {
            panic!("`{query}`: the selection is the one empty input: {display}");
        };
        let declaration = SeriesFrameDeclaration::parse(relation.schema.as_arrow())
            .unwrap_or_else(|error| panic!("`{query}` declares no raw series frame: {error}"));
        assert_eq!(
            vec![declared.to_string()],
            declaration
                .series()
                .fields
                .iter()
                .map(|field| field.name.to_string())
                .collect::<Vec<_>>(),
            "`{query}`: the empty frame reuses the existing empty layout"
        );
        let (_, batches) = execute(plan, &build_query_engine_state()).await;
        assert_eq!(
            0,
            batch_rows(&batches),
            "`{query}` answered rows over a selection that reads no table: {batches:?}"
        );
    }
}

/// `plan` counted by merge scan and by frame re-declaration. A re-declaration must be answered by
/// a merge scan: one shipped inside a merge scan would be a re-declaration a region runs.
fn merge_scans_and_redeclarations(plan: &LogicalPlan) -> (usize, usize) {
    fn walk(plan: &LogicalPlan, merges: &mut usize, redeclarations: &mut usize) {
        if let LogicalPlan::Extension(extension) = plan {
            if extension.node.as_any().is::<MergeScanLogicalPlan>() {
                *merges += 1;
                return;
            }
            if extension.node.as_any().is::<FrameRedeclare>() {
                *redeclarations += 1;
                // A re-declaration is answered by a merge scan, never carried into one.
                let inputs = plan.inputs();
                let [input] = inputs.as_slice() else {
                    panic!("a re-declaration has one input: {plan:?}");
                };
                assert!(
                    matches!(input, LogicalPlan::Extension(extension)
                        if extension.node.as_any().is::<MergeScanLogicalPlan>()),
                    "the re-declaration was shipped to a region: {plan:?}"
                );
            }
        }
        for input in plan.inputs() {
            walk(input, merges, redeclarations);
        }
    }
    let (mut merges, mut redeclarations) = (0, 0);
    walk(plan, &mut merges, &mut redeclarations);
    (merges, redeclarations)
}

/// The metrics the merge scans of `plan` read in their own region, through the source itself.
fn remote_source_metrics(plan: &LogicalPlan) -> Vec<String> {
    fn collect(plan: &LogicalPlan, out: &mut Vec<String>) {
        if let LogicalPlan::Extension(extension) = plan
            && let Some(merge) = extension
                .node
                .as_any()
                .downcast_ref::<MergeScanLogicalPlan>()
        {
            let LogicalPlan::Extension(remote) = merge.input() else {
                panic!("a merge scan reads one plan: {plan:?}");
            };
            let source = remote
                .node
                .as_any()
                .downcast_ref::<RawSeriesSource>()
                .unwrap_or_else(|| panic!("the region reads a source: {plan:?}"));
            out.push(source.metric_name().to_string());
            return;
        }
        for input in plan.inputs() {
            collect(input, out);
        }
    }
    let mut sources = Vec::new();
    collect(plan, &mut sources);
    sources.sort();
    sources
}

/// The two discovered metrics whose tables store their time index in different units: `sensor_a`
/// in milliseconds and `sensor_b` in microseconds, under the same value field name, so only the
/// unit differs.
async fn mixed_time_unit_discovery_plan() -> LogicalPlan {
    build_native_fused_plan_with_provider(
        r#"{__name__=~"sensor_a|sensor_b", host="h"}"#,
        true,
        value_fields_provider_with_units(&[
            (
                "sensor_a",
                &["value"],
                ConcreteDataType::timestamp_millisecond_datatype(),
            ),
            (
                "sensor_b",
                &["value"],
                ConcreteDataType::timestamp_microsecond_datatype(),
            ),
        ])
        .await,
    )
    .await
}

/// A discovered union hands the node above it one unit, so the planner states the finest one the
/// discovered tables use and widens the coarser source into it above its own scan.
#[tokio::test]
async fn native_metric_discovery_widens_the_coarser_source_to_the_finest_time_unit() {
    let plan = mixed_time_unit_discovery_plan().await;
    let display = plan.display_indent().to_string();
    assert_eq!(None, take_reported_decline(), "{display}");
    let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("no fused node: {display}"));
    // The node above the union reads the finest unit, which is what its sources publish.
    for input in fused.tree().root().inputs() {
        assert_eq!(RawTimeUnit::Microsecond, input.time_unit, "{display}");
    }

    let union = discovered_union(&plan).unwrap_or_else(|| panic!("no union in {display}"));
    assert_eq!(2, union.inputs.len(), "{display}");
    // The value field keeps its name; only the unit is widened.
    assert_eq!(
        vec!["value".to_string()],
        frame_value_fields(&union.inputs[0]),
        "{display}"
    );
    let LogicalPlan::Extension(extension) = union.inputs[0].as_ref() else {
        panic!("the millisecond source is not re-declared: {display}");
    };
    let redeclare = extension
        .node
        .as_any()
        .downcast_ref::<FrameRedeclare>()
        .unwrap_or_else(|| panic!("the millisecond source carries no re-declaration: {display}"));
    assert_eq!(
        "value",
        redeclare.field(),
        "the widening keeps the shared field name: {display}"
    );
    assert_eq!(
        Some((RawTimeUnit::Millisecond, RawTimeUnit::Microsecond)),
        redeclare.time_unit(),
        "{display}"
    );
    let [LogicalPlan::Extension(source)] = redeclare.inputs().as_slice() else {
        panic!("the widening does not sit on one source: {display}");
    };
    assert!(
        source.node.as_any().is::<RawSeriesSource>(),
        "the widening does not sit on the source: {display}"
    );
    // The finest source keeps its own ticks: nothing is inserted above it.
    assert!(
        matches!(union.inputs[1].as_ref(), LogicalPlan::Extension(extension)
            if extension.node.as_any().is::<RawSeriesSource>()),
        "the microsecond source needs no conversion: {display}"
    );
    assert!(
        display.contains("time_unit=millisecond->microsecond"),
        "{display}"
    );
}

/// A source that both names its one field differently and stores a coarser time unit re-declares
/// and widens in one node above its scan.
#[tokio::test]
async fn native_metric_discovery_renames_and_widens_one_field_together() {
    let plan = build_native_fused_plan_with_provider(
        r#"{__name__=~"sensor_a|sensor_b", host="h"}"#,
        true,
        value_fields_provider_with_units(&[
            (
                "sensor_a",
                &["value"],
                ConcreteDataType::timestamp_microsecond_datatype(),
            ),
            (
                "sensor_b",
                &["temperature"],
                ConcreteDataType::timestamp_millisecond_datatype(),
            ),
        ])
        .await,
    )
    .await;
    let display = plan.display_indent().to_string();
    assert_eq!(None, take_reported_decline(), "{display}");
    let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("no fused node: {display}"));
    for input in fused.tree().root().inputs() {
        assert_eq!(RawTimeUnit::Microsecond, input.time_unit, "{display}");
    }

    let union = discovered_union(&plan).unwrap_or_else(|| panic!("no union in {display}"));
    assert_eq!(2, union.inputs.len(), "{display}");
    assert_eq!(
        vec!["value".to_string()],
        frame_value_fields(&union.inputs[0]),
        "{display}"
    );
    assert_eq!(
        vec!["value".to_string()],
        frame_value_fields(&union.inputs[1]),
        "{display}"
    );
    let LogicalPlan::Extension(extension) = union.inputs[1].as_ref() else {
        panic!("the millisecond source is not re-declared: {display}");
    };
    let redeclare = extension
        .node
        .as_any()
        .downcast_ref::<FrameRedeclare>()
        .unwrap_or_else(|| panic!("the millisecond source carries no re-declaration: {display}"));
    assert_eq!("value", redeclare.field(), "{display}");
    assert_eq!(
        Some((RawTimeUnit::Millisecond, RawTimeUnit::Microsecond)),
        redeclare.time_unit(),
        "{display}"
    );
    let [LogicalPlan::Extension(source)] = redeclare.inputs().as_slice() else {
        panic!("the rename and widening do not sit on one source: {display}");
    };
    assert!(
        source.node.as_any().is::<RawSeriesSource>(),
        "the rename and widening do not sit on the source: {display}"
    );
    assert!(display.contains("fields=[value]"), "{display}");
    assert!(
        display.contains("time_unit=millisecond->microsecond"),
        "{display}"
    );
}

/// Each source's scan is bounded in the unit its own table stores, before the union reads one.
#[tokio::test]
async fn native_metric_discovery_bounds_each_source_in_its_own_unit() {
    let plan = mixed_time_unit_discovery_plan().await;
    let display = plan.display_indent().to_string();
    assert_eq!(None, take_reported_decline(), "{display}");
    let bounds = table_scans(&plan)
        .into_iter()
        .map(|scan| {
            (
                scan.table_name.table().to_string(),
                scan.filters
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(" AND "),
            )
        })
        .collect::<HashMap<_, _>>();
    assert_eq!(2, bounds.len(), "{display}");
    assert!(
        bounds["sensor_a_phy"].contains(
            "timestamp > TimestampMillisecond(-1000, None) \
             AND timestamp <= TimestampMillisecond(100000000, None)",
        ),
        "{bounds:?}\n{display}"
    );
    assert!(
        bounds["sensor_b_phy"].contains(
            "timestamp > TimestampMicrosecond(-1000000, None) \
             AND timestamp <= TimestampMicrosecond(100000000000, None)",
        ),
        "{bounds:?}\n{display}"
    );
}

/// The widening stays on the frontend, beside the value-field re-declaration: the distributed
/// planner ships the source alone to its region, so a region converts no ticks and needs no other
/// source's unit.
#[tokio::test]
async fn native_metric_discovery_keeps_the_time_unit_widening_on_the_frontend() {
    let plan = mixed_time_unit_discovery_plan().await;
    let state = build_dist_query_engine_state();
    let config = state.session_state().config_options().clone();
    let analyzed = state
        .session_state()
        .analyzer()
        .rules
        .iter()
        .find(|rule| rule.name() == "DistPlannerAnalyzer")
        .expect("the distributed planner is an analyzer rule of this state")
        .analyze(plan, &config)
        .unwrap();
    let display = analyzed.display_indent().to_string();

    let (merges, redeclarations) = merge_scans_and_redeclarations(&analyzed);
    assert_eq!(2, merges, "one merge scan per discovered metric: {display}");
    assert_eq!(
        1, redeclarations,
        "only the coarser metric is widened: {display}"
    );
    assert_eq!(
        vec!["sensor_a".to_string(), "sensor_b".to_string()],
        remote_source_metrics(&analyzed),
        "{display}"
    );
}

/// The typed empty input a discovered selector that matched no metric is planned as, executed.
///
/// The fixture's two metric tables carry one tag `tag_0` and no `job` column, so a `job` matcher
/// that rejects the empty string matches neither: the planner has no scan to bind, which is the
/// case these tests are about.
async fn execute_no_match_discovery(query: &str) -> (LogicalPlan, Vec<RecordBatch>) {
    // One evaluation instant, so a shape that answers a row rather than none answers exactly one.
    let stmt = EvalStmt {
        expr: parser::parse(query).unwrap(),
        start: UNIX_EPOCH,
        end: UNIX_EPOCH,
        interval: Duration::from_secs(5),
        lookback_delta: Duration::from_secs(1),
    };
    let plan = PromPlanner::stmt_to_plan_with_annotations(
        metric_discovery_provider(&["alpha_total", "beta_total"]).await,
        &stmt,
        &build_query_engine_state(),
        None,
        true,
    )
    .await
    .unwrap();
    execute(plan, &build_query_engine_state()).await
}

/// The rows `batches` hold.
fn batch_rows(batches: &[RecordBatch]) -> usize {
    batches.iter().map(|batch| batch.num_rows()).sum()
}

/// A nameless selector that matches no metric table answers with the empty vector, not with an
/// error.
///
/// Every case checks the plan is the native one, so an operator this route declined would fail
/// here instead of quietly passing as a plan the existing planner built. What the empty input owes
/// is that the operators above it keep their own answer for zero series: an ungrouped fold has no
/// group to report - `sum` does not answer 0 - and a step or a reordering has nothing to read.
///
/// A `vector(N)` operand beside the empty input is not asserted here, because these statements
/// are about the empty input rather than about vector matching. What they answer over a selector
/// that matches no metric was recorded by probe: `{job="api"} * vector(2)`,
/// `vector(2) * {job="api"}` and `{job="api"} + vector(2)` each answer no rows - also Prometheus'
/// answer, since a vector operand matches by label set and one side holds no series - and
/// `vector(2) or {job="api"}` and `{job="api"} or vector(2)` each answer the vector's own row.
#[tokio::test]
async fn native_metric_discovery_without_a_matching_metric_answers_with_no_rows() {
    for query in [
        // The selection itself, with and without the modifiers a selector can carry.
        "{job=\"api\"}",
        "{job=\"api\"} @ 300",
        "{job=\"api\"} offset 5m",
        "{job=\"api\"} @ 300 offset -1m",
        // A step reads samples rather than carrying one forward.
        "rate({job=\"api\"}[5m])",
        "abs({job=\"api\"})",
        // A comparison keeps the kept side's samples, and there are none.
        "{job=\"api\"} > 0",
        "{job=\"api\"} * 2",
        // A whole-vector operation has no vector to reorder or to select from.
        "sort({job=\"api\"})",
        "topk(3, {job=\"api\"})",
        "limitk(2, {job=\"api\"})",
        // An ungrouped fold over zero series has no group, so it reports no row at all.
        "sum({job=\"api\"})",
        "count({job=\"api\"})",
        "avg({job=\"api\"})",
        "max({job=\"api\"})",
        // A grouping keeps its label columns, and still has no group to report.
        "sum by (tag_0) ({job=\"api\"})",
    ] {
        let (plan, batches) = execute_no_match_discovery(query).await;
        assert!(
            find_fused_series(&plan).is_some(),
            "`{query}` did not take the native route: {plan:?}"
        );
        assert_eq!(
            0,
            batch_rows(&batches),
            "`{query}` answered rows over a selector that matches no metric: {plan:?}"
        );
    }
}

/// The two shapes whose answer over zero series is a row rather than none.
///
/// `absent` reports the absence of what it reads as one series holding 1, and `or` keeps the right
/// side where the left has nothing. Both are the reason the empty input has to be a series frame
/// the runtime executes rather than a plan that simply produces nothing.
#[tokio::test]
async fn native_metric_discovery_without_a_matching_metric_answers_absent_and_or() {
    // `absent` labels its one series from the selector's equality matchers, which is what the
    // existing planner's `Absent` node does with the same matchers, and the value is reported
    // under the expression's name.
    let absent = "absent({job=\"api\"})";
    let (plan, batches) = execute_no_match_discovery(absent).await;
    assert!(find_fused_series(&plan).is_some(), "{plan:?}");
    assert_eq!(1, batch_rows(&batches), "{plan:?}");
    assert_eq!(
        vec![1.0],
        numeric_values(&batches, &parser::parse(absent).unwrap().to_string()),
        "{plan:?}"
    );
    assert_eq!(
        vec!["api".to_string()],
        batches
            .iter()
            .flat_map(|batch| {
                let job = batch
                    .column_by_name("job")
                    .expect("absent reports the selector's equality labels")
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                (0..batch.num_rows()).map(|row| job.value(row).to_string())
            })
            .collect::<Vec<_>>(),
        "{plan:?}"
    );

    // `vector(1)` has no labels of its own, so the row it contributes holds none. This is the set
    // operator `or`, which the native route answers over an empty side.
    let or = "{job=\"api\"} or vector(1)";
    let (plan, batches) = execute_no_match_discovery(or).await;
    assert!(find_fused_series(&plan).is_some(), "{plan:?}");
    assert_eq!(1, batch_rows(&batches), "{plan:?}");
    assert_eq!(
        vec![1.0],
        numeric_values(&batches, &parser::parse(or).unwrap().to_string()),
        "{plan:?}"
    );
}

/// A `__field__` matcher on a selection that matches no table declares the field it names.
///
/// The matcher is what decides which of a scan's field columns a selection keeps, and no metric
/// table matched this one. The empty frame declares the fields the `=` matchers name, or the
/// default field when no matcher names one, and the statement answers the empty vector, with the
/// layout any one-field selection publishes: the time index, the value named after the expression,
/// and the labels. The frame is what the matcher decides, not the answer.
///
/// A `!=`, `=~` or `!~` matcher states no name of its own: the input declares the default field.
#[tokio::test]
async fn native_empty_discovery_declares_the_field_its_matcher_names() {
    let layout = |plan: &LogicalPlan| {
        plan.schema()
            .fields()
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>()
    };
    // The same statement without a matcher: the value column is named after the expression, so the
    // rows layouts are compared by the types they carry rather than by that name.
    let (plain, _) = execute_no_match_discovery(r#"{job="api"}"#).await;
    for (query, field) in [
        (r#"{__field__="field_0", job="api"}"#, "field_0"),
        // The matcher decides the name: the input declares the field the statement asks for, not
        // the default one this route gives a selection that names no field.
        (r#"{__field__="measured", job="api"}"#, "measured"),
        // A matcher that names no field declares the default one, whether it keeps it or not.
        (r#"{__field__!="field_0", job="api"}"#, "value"),
        (r#"{__field__!="value", job="api"}"#, "value"),
        (r#"{__field__!~"field.*", job="api"}"#, "value"),
        (r#"{__field__!~"value", job="api"}"#, "value"),
        (r#"{__field__=~"value", job="api"}"#, "value"),
        (r#"{__field__=~".*", job="api"}"#, "value"),
        (r#"{__field__=~"field.*", job="api"}"#, "value"),
    ] {
        let (plan, batches) = execute_no_match_discovery(query).await;
        let fused = find_fused_series(&plan)
            .unwrap_or_else(|| panic!("`{query}` left the native route: {plan:?}"));
        assert_eq!(
            0,
            batch_rows(&batches),
            "`{query}` answered rows over a selection that matches no metric: {plan:?}"
        );
        // The one input is the typed empty frame, and it declares the field the matcher names.
        let [LogicalPlan::EmptyRelation(relation)] = fused.children() else {
            panic!("`{query}`: the empty input is the node's only child: {plan:?}");
        };
        let declaration = SeriesFrameDeclaration::parse(relation.schema.as_arrow())
            .unwrap_or_else(|error| panic!("`{query}` declares no raw series frame: {error}"));
        assert_eq!(
            vec![field.to_string()],
            declaration
                .series()
                .fields
                .iter()
                .map(|field| field.name.to_string())
                .collect::<Vec<_>>(),
            "`{query}`: the empty frame declares the field the matcher names"
        );
        assert_eq!(
            layout(&plain),
            layout(&plan),
            "`{query}` publishes the layout a selection of one field publishes: {plan:?}"
        );
        assert_eq!(
            METRIC_NAME,
            plan.schema().fields().last().unwrap().name(),
            "`{query}`: {plan:?}"
        );
    }
}

/// A zero-match discovery selector is a real input even when another selector reads a metric.
#[tokio::test]
async fn native_zero_match_discovery_with_real_selector_binds_both_inputs() {
    for (query, empty_index) in [
        (r#"{__name__=~"no_such_metric_.+"} or alpha_total"#, 0),
        (r#"alpha_total or {__name__=~"no_such_metric_.+"}"#, 1),
    ] {
        // A Prometheus response asks for the per-row name column; a caller's own plan does not, and
        // this test is about the shape the response path gets.
        let plan = build_native_fused_plan_with_provider(
            query,
            true,
            metric_discovery_provider(&["alpha_total", "beta_total"]).await,
        )
        .await;
        let fused = find_fused_series(&plan).expect("both selectors must be planned natively");
        assert_eq!(fused.children().len(), 2, "{query}: {plan:?}");
        assert!(
            matches!(
                input_locality(fused.tree().root()),
                InputLocality::SinglePartition
            ),
            "{query}: {plan:?}"
        );
        assert_eq!(fused.binding().time_index, "timestamp", "{query}: {plan:?}");
        let columns = plan
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>();
        let expression = parser::parse(query).unwrap().to_string();
        for column in ["timestamp", expression.as_str(), "tag_0", METRIC_NAME] {
            assert!(columns.contains(&column), "{query}: {columns:?}");
        }
        assert!(!columns.contains(&"value"), "{query}: {columns:?}");

        fn contains_empty(plan: &LogicalPlan) -> bool {
            super::native::is_typed_empty_input(plan)
                || plan.inputs().iter().any(|child| contains_empty(child))
        }
        fn contains_alpha(plan: &LogicalPlan) -> bool {
            matches!(plan, LogicalPlan::Extension(extension)
                if extension.node.as_any().downcast_ref::<RawSeriesSource>()
                    .is_some_and(|source| source.metric_name() == "alpha_total")
                    || extension.node.as_any().downcast_ref::<FusedSeries>()
                        .is_some_and(|fused| fused.binding().metric_name.as_deref() == Some("alpha_total")))
                || plan.inputs().iter().any(|child| contains_alpha(child))
        }
        assert!(
            contains_empty(&fused.children()[empty_index]),
            "{query}: {plan:?}"
        );
        assert!(
            contains_alpha(&fused.children()[1 - empty_index]),
            "{query}: {plan:?}"
        );
    }
}

/// A fixture whose `x` and `exists` tables exist, so any other metric a selector names has no table
/// to bind.
async fn named_missing_table_provider() -> DfTableSourceProvider {
    build_test_table_provider_with_options(
        &[
            (DEFAULT_SCHEMA_NAME.to_string(), "x".to_string()),
            (DEFAULT_SCHEMA_NAME.to_string(), "exists".to_string()),
        ],
        1,
        1,
        vec![],
        ConcreteDataType::timestamp_millisecond_datatype(),
        false,
        ConcreteDataType::float64_datatype(),
        NATIVE_ENGINE,
    )
    .await
}

/// Whether `plan` holds the typed empty input a selector that read no table is planned as.
fn contains_typed_empty_input(plan: &LogicalPlan) -> bool {
    super::native::is_typed_empty_input(plan)
        || plan
            .inputs()
            .iter()
            .any(|child| contains_typed_empty_input(child))
}

/// A selector that names a metric whose table does not exist is planned natively, as the typed
/// empty input a nameless selector that matches nothing is.
///
/// Prometheus answers each statement below over an empty input, so handing the statement back to
/// the existing planner - which has no table to bind and raises `TableNameNotFound` - is not an
/// answer. `x` and `exists` do exist, and the statements reading them keep the plan they had: an
/// existing table is read through its scan whether or not it holds rows.
#[tokio::test]
async fn native_named_selector_over_a_missing_table_plans_as_an_empty_input() {
    // `(query, reads an existing table)`.
    for (query, reads_existing) in [
        // The selection itself.
        ("nonexistent_metric", false),
        ("nonexistent_metric @ 300", false),
        ("nonexistent offset 5m", false),
        // An operator over the empty input keeps its own answer for zero series.
        ("rate(nonexistent[5m])", false),
        ("sum(nonexistent)", false),
        ("count(nonexistent)", false),
        ("topk(3, nonexistent)", false),
        ("sum by (__name__) (nonexistent)", false),
        // The two shapes whose answer over zero series is a row rather than none.
        ("absent(nonexistent_metric)", false),
        (r#"absent(nonexistent_metric{job="x"})"#, false),
        (r#"absent_over_time(nonexistent{job="x"}[5m])"#, false),
        // A set operation pairs the empty input with a real one, on either side and in either
        // position, and a statement whose selectors are all missing has no real side at all.
        ("nonexistent or exists", true),
        ("nonexistent and exists", true),
        ("nonexistent unless exists", true),
        ("exists or nonexistent", true),
        ("a1 or a2", false),
        // A table that exists is read through its scan, with and without rows.
        ("x", true),
        ("sum(x)", true),
        ("x or nonexistent", true),
    ] {
        let plan = build_native_fused_plan_with_provider(
            query,
            true,
            named_missing_table_provider().await,
        )
        .await;
        assert!(
            find_fused_series(&plan).is_some(),
            "`{query}` did not take the native route: {plan:?}"
        );
        let display = plan.display_indent().to_string();
        if reads_existing {
            assert!(display.contains("TableScan"), "{query}: {display}");
        } else {
            assert!(
                contains_typed_empty_input(&plan),
                "`{query}` is not planned over the typed empty input: {plan:?}"
            );
            assert!(
                !display.contains("TableScan"),
                "`{query}` reads a table it has none of: {display}"
            );
        }
    }

    // A `__field__` matcher narrows the scan to the fields it names, so a table that exists is
    // admitted with that projection rather than refused for its scan's field set.
    let query = r#"x{__field__="field_0"}"#;
    let plan =
        build_native_fused_plan_with_provider(query, true, named_missing_table_provider().await)
            .await;
    assert!(
        find_fused_series(&plan).is_some(),
        "`{query}` narrows the scan to the field it names: {plan:?}"
    );
}

/// A named selector whose label is absent from its table and whose matcher rejects the empty
/// string reads no rows, so it is planned as the typed empty input instead of scanning.
#[tokio::test]
async fn native_named_selector_with_an_absent_label_that_rejects_empty_skips_the_scan() {
    // `(query, reads a table)`.
    for (query, reads_a_table) in [
        (r#"some_metric{absent=~".+"}"#, false),
        (r#"some_metric{absent!=""}"#, false),
        (r#"some_metric{absent!~".*"}"#, false),
        // Case-sensitive label lookup keeps `Tag_0` absent.
        (r#"some_metric{Tag_0=~".+"}"#, false),
        // Every `or` alternative rules the table out.
        (r#"some_metric{absent=~".+" or other=~".+"}"#, false),
        // A special label is resolved before the check, so its table is still read.
        (r#"some_metric{__field__="field_0"}"#, true),
        // A matcher that matches the empty string, or a label the table carries, keeps the scan.
        (r#"some_metric{absent=""}"#, true),
        (r#"some_metric{absent!="x"}"#, true),
        (r#"some_metric{absent=~".*"}"#, true),
        (r#"some_metric{absent!~".+"}"#, true),
        (r#"some_metric{tag_0=~".+"}"#, true),
        // One satisfiable `or` alternative keeps the branch.
        (r#"some_metric{absent=~".+" or tag_0=~".+"}"#, true),
    ] {
        let plan =
            build_native_fused_plan_with_provider(query, true, native_two_tag_provider().await)
                .await;
        assert!(
            find_fused_series(&plan).is_some(),
            "`{query}` did not take the native route: {plan:?}"
        );
        let display = plan.display_indent().to_string();
        if reads_a_table {
            assert!(
                display.contains("TableScan"),
                "`{query}` must scan: {display}"
            );
        } else {
            assert!(
                contains_typed_empty_input(&plan),
                "`{query}` has no typed empty input: {plan:?}"
            );
            assert!(
                !display.contains("TableScan"),
                "`{query}` scans a table it cannot match: {display}"
            );
        }
    }

    // `absent` still reports its row per grid point and `count` still reports none.
    let state = build_query_engine_state();
    let absent = r#"absent(some_metric{absent=~".+"})"#;
    let plan =
        build_native_fused_plan_with_provider(absent, true, native_two_tag_provider().await).await;
    let (_, batches) = execute(plan, &state).await;
    let points = 100_000 / 5 + 1;
    assert_eq!(points, batch_rows(&batches), "{batches:?}");
    assert_eq!(
        vec![1.0; points],
        numeric_values(&batches, &parser::parse(absent).unwrap().to_string()),
        "{batches:?}"
    );
    let plan = build_native_fused_plan_with_provider(
        r#"count(some_metric{absent=~".+"})"#,
        true,
        native_two_tag_provider().await,
    )
    .await;
    let (_, batches) = execute(plan, &state).await;
    assert_eq!(0, batch_rows(&batches), "{batches:?}");

    // The skipped selector stays its own input, so a set operator keeps its sibling's scan.
    let plan = build_native_fused_plan_with_provider(
        r#"some_metric{absent=~".+"} or other_metric"#,
        true,
        native_two_table_provider(vec![]).await,
    )
    .await;
    assert!(contains_typed_empty_input(&plan), "{plan:?}");
    let scans = table_scans(&plan);
    let scanned_tables = scans
        .iter()
        .map(|scan| scan.table_name.table())
        .collect::<Vec<_>>();
    assert_eq!(vec!["other_metric"], scanned_tables, "{plan:?}");

    // A label another logical metric shares the physical table with is still absent from its own
    // table, while the metric that carries it keeps its scan.
    for (query, reads_a_table) in [
        (r#"alpha_total{no_such_label=~".+"}"#, true),
        (r#"beta_total{no_such_label=~".+"}"#, false),
    ] {
        let provider = build_test_table_provider_with_tsid_tag_names(
            &[
                (
                    (DEFAULT_SCHEMA_NAME.to_string(), "alpha_total".to_string()),
                    2,
                    1,
                ),
                (
                    (DEFAULT_SCHEMA_NAME.to_string(), "beta_total".to_string()),
                    1,
                    1,
                ),
            ],
            &[
                vec!["tag_0".to_string(), "no_such_label".to_string()],
                vec!["tag_0".to_string()],
            ],
            None,
        )
        .await;
        let plan = build_native_fused_plan_with_provider(query, true, provider).await;
        assert!(
            find_fused_series(&plan).is_some(),
            "`{query}` did not take the native route: {plan:?}"
        );
        let display = plan.display_indent().to_string();
        assert_eq!(
            reads_a_table,
            display.contains("TableScan"),
            "`{query}`: {display}"
        );
    }
}

/// The same statements plan natively when the engine plans distributed statements.
///
/// Such a planner reads every input above the regions, so each occurrence is source-backed and the
/// typed empty input is the one input that stays itself. The route is the same one the statements
/// above take; what changes is only where the node is placed.
#[tokio::test]
async fn native_named_missing_table_plans_with_the_distributed_planner() {
    let state = QueryEngineState::new(
        new_memory_catalog_manager().unwrap(),
        None,
        None,
        None,
        None,
        None,
        true,
        Plugins::default(),
        QueryOptions::default(),
    );
    for query in [
        "nonexistent_metric",
        "absent(nonexistent_metric)",
        "nonexistent or exists",
        "exists or nonexistent",
    ] {
        let stmt = build_eval_stmt(query);
        let plan = PromPlanner::stmt_to_plan_with_annotations(
            named_missing_table_provider().await,
            &stmt,
            &state,
            None,
            true,
        )
        .await
        .unwrap();
        assert!(
            find_fused_series(&plan).is_some(),
            "`{query}` did not take the native route with the distributed planner: {plan:?}"
        );
    }
}

/// A named selector over a missing table answers what Prometheus answers, executed.
///
/// Prometheus answers the empty vector for a selector that names a metric it holds no samples for,
/// and the operators above it report their own answer for zero series: `sum` and `count` report no
/// group, `absent` reports one series holding 1 named by the selector's equality matchers, and an
/// `or`, `and` or `unless` against an empty side keeps, drops or ignores what the other side holds.
///
/// The rows layout is asserted beside the rows: the answer names no series, so the nullable
/// `__name__` column the native rows root declares stays null rather than naming the metric the
/// selector wrote.
#[tokio::test]
async fn native_named_selector_over_a_missing_table_answers_what_prometheus_answers() {
    /// Runs `query` on the native route over the fixture whose only tables are `x` and `exists`.
    ///
    /// `steps` is the number of five-second steps after the first, so zero is one evaluation
    /// instant and two is a three-point range.
    async fn execute_missing(query: &str, steps: u64) -> (LogicalPlan, Vec<RecordBatch>) {
        let stmt = EvalStmt {
            expr: parser::parse(query).unwrap(),
            start: UNIX_EPOCH,
            end: UNIX_EPOCH
                .checked_add(Duration::from_secs(5 * steps))
                .unwrap(),
            interval: Duration::from_secs(5),
            lookback_delta: Duration::from_secs(1),
        };
        let plan = PromPlanner::stmt_to_plan_with_annotations(
            named_missing_table_provider().await,
            &stmt,
            &build_query_engine_state(),
            None,
            true,
        )
        .await
        .unwrap();
        assert!(
            find_fused_series(&plan).is_some(),
            "`{query}` did not take the native route: {plan:?}"
        );
        execute(plan, &build_query_engine_state()).await
    }

    // A selection over a table that does not exist answers no rows, and its declared layout still
    // names the time index, one value column and the nullable name column.
    for query in [
        "nonexistent_metric",
        "rate(nonexistent[5m])",
        "sum(nonexistent)",
        "topk(3, nonexistent)",
        "count(nonexistent)",
        "sum by (__name__) (nonexistent)",
        // Two missing tables in one statement: neither side has a table to read.
        "a1 or a2",
        // A set operation against an empty side keeps, drops or ignores the other side's series,
        // and the empty side has none to contribute.
        "nonexistent and vector(7)",
        "nonexistent unless vector(7)",
    ] {
        let (plan, batches) = execute_missing(query, 0).await;
        assert_eq!(
            0,
            batch_rows(&batches),
            "`{query}` answered rows over a table that does not exist: {plan:?}"
        );
    }

    /// The column a native rows answer names its value after: the statement it answers.
    fn value_column(query: &str) -> String {
        parser::parse(query).unwrap().to_string()
    }

    // The rows layout of the empty answer: the time index, one value column and the name column
    // the rows root declares, which is nullable because a row that names no series leaves it null.
    // The value column is named after the statement, as it is for every native rows answer: the
    // empty input's own field name is internal to the tree.
    let (plan, _) = execute_missing("nonexistent_metric", 0).await;
    let columns = plan
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .collect::<Vec<_>>();
    let value = value_column("nonexistent_metric");
    assert_eq!(
        vec![DEFAULT_TIME_INDEX_COLUMN, value.as_str(), METRIC_NAME],
        columns,
        "{plan:?}"
    );
    assert!(
        plan.schema()
            .field_with_name(None, METRIC_NAME)
            .expect("the rows root declares the name column")
            .is_nullable(),
        "{plan:?}"
    );

    // `absent` and `absent_over_time` report the absence of what they read as one series holding 1
    // per step, labelled by the selector's equality matchers. A selector without one names nothing,
    // not even the metric it wrote. `(query, steps, job label)`.
    for (query, steps, job) in [
        ("absent(nonexistent_metric)", 0, None),
        (r#"absent(nonexistent_metric{job="x"})"#, 0, Some("x")),
        (
            r#"absent_over_time(nonexistent{job="x"}[5m])"#,
            0,
            Some("x"),
        ),
        (r#"absent(nonexistent_metric{job="x"})"#, 2, Some("x")),
    ] {
        let (plan, batches) = execute_missing(query, steps).await;
        let points = steps as usize + 1;
        assert_eq!(points, batch_rows(&batches), "`{query}`: {plan:?}");
        assert_eq!(
            vec![1.0; points],
            numeric_values(&batches, &value_column(query)),
            "`{query}`: {plan:?}"
        );
        for batch in &batches {
            let column = match job {
                Some(_) => "job",
                None => METRIC_NAME,
            };
            let labels = batch
                .column_by_name(column)
                .unwrap_or_else(|| panic!("`{query}` declares no `{column}` column"))
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            assert!(
                labels.iter().all(|label| label == job),
                "`{query}`: {batch:?}"
            );
        }
    }

    // An `or` keeps the side that holds a series, in either position.
    for query in ["nonexistent or vector(7)", "vector(7) or nonexistent"] {
        let (plan, batches) = execute_missing(query, 0).await;
        assert_eq!(1, batch_rows(&batches), "`{query}`: {plan:?}");
        assert_eq!(
            vec![7.0],
            numeric_values(&batches, &value_column(query)),
            "`{query}`: {plan:?}"
        );
    }
}

/// A skipped scan retains the bound table-key order for the aliased answer.
#[tokio::test]
async fn native_aliased_absent_keeps_key_order_for_typed_empty_input() {
    let stmt = QueryLanguageParser::apply_alias_extension(
        operator_eval_stmt(r#"absent(m{a="x",z="y",missing=~".+"})"#),
        "v",
    );
    let plan = PromPlanner::stmt_to_plan_with_annotations(
        native_tables_provider(&[("m", &["z", "a"], "event_ts", "value")]),
        &stmt,
        &build_query_engine_state(),
        None,
        true,
    )
    .await
    .unwrap();
    assert!(find_fused_series(&plan).is_some(), "{plan}");
    assert!(contains_typed_empty_input(&plan), "{plan}");
    assert_eq!(
        vec!["v", "z", "a", "event_ts"],
        plan.schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>()
    );
}

/// An alias on `absent` still requires one Native output field.
#[tokio::test]
async fn native_aliased_absent_rejects_multiple_value_fields() {
    let state = build_query_engine_state();
    for query in [
        "absent(metric)",
        "(absent(metric))",
        "absent_over_time(metric[5m])",
    ] {
        let stmt = QueryLanguageParser::apply_alias_extension(operator_eval_stmt(query), "v");
        let error = PromPlanner::stmt_to_plan_with_annotations(
            native_two_value_field_provider(),
            &stmt,
            &state,
            None,
            true,
        )
        .await
        .unwrap_err();
        assert!(
            error.to_string().contains("alias on multi-value result"),
            "{query}: {error}"
        );
    }
}

/// Preserve the time index chosen for a binary expression, but only publish native labels.
#[tokio::test]
async fn native_alias_uses_native_labels_and_preserves_existing_time_index() {
    let state = build_query_engine_state();
    for (query, expected) in [
        ("absent(m1 + m2)", vec!["v", "t2"]),
        ("first_over_time(m[5m])", vec!["v", "a", "rack", "ts"]),
        (r#"absent(m{a="x"}) == 1"#, vec!["v", "a", "ts"]),
        (r#"absent(rate(m{a="x"}[5m]))"#, vec!["v", "ts"]),
    ] {
        let stmt = QueryLanguageParser::apply_alias_extension(operator_eval_stmt(query), "v");
        let provider = native_tables_provider(&[
            ("m1", &[], "t1", "v1"),
            ("m2", &[], "t2", "v2"),
            ("m", &["a", "rack"], "ts", "val"),
        ]);
        let plan = PromPlanner::stmt_to_plan_with_annotations(provider, &stmt, &state, None, true)
            .await
            .unwrap();
        assert!(find_fused_series(&plan).is_some(), "`{query}`: {plan}");
        let columns = plan
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>();
        assert_eq!(expected, columns, "`{query}`: {plan}");
    }
}

/// A matcher named after the grid column does not make a missing table fall back.
///
/// `absent(missing{time="x"})` publishes a label named `time` while the route would name its grid
/// column `time` too, so the synthetic name has to be chosen before the segmented root is built -
/// otherwise schema construction fails first and the statement leaves the route. The answer is the
/// one Prometheus gives for an absent selector: one sample of 1 carrying the matcher's label.
#[tokio::test]
async fn native_absent_over_a_missing_table_names_its_grid_beside_a_time_label() {
    let query = r#"absent(missing{time="x"})"#;
    // One evaluation instant, so the answer is one sample rather than one per step of a range.
    let stmt = EvalStmt {
        expr: parser::parse(query).unwrap(),
        start: UNIX_EPOCH,
        end: UNIX_EPOCH,
        interval: Duration::from_secs(5),
        lookback_delta: Duration::from_secs(1),
    };
    let plan = PromPlanner::stmt_to_plan_with_annotations(
        named_missing_table_provider().await,
        &stmt,
        &build_query_engine_state(),
        None,
        true,
    )
    .await
    .unwrap();
    assert!(
        find_fused_series(&plan).is_some(),
        "`{query}` did not take the native route: {plan:?}"
    );
    let value = parser::parse(query).unwrap().to_string();
    let columns = plan
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .collect::<Vec<_>>();
    assert_eq!(
        vec!["native_time_0", value.as_str(), "time", METRIC_NAME],
        columns,
        "`{query}`: the grid takes a free name beside the matcher's label: {plan:?}"
    );
    let (_, batches) = execute(plan, &build_query_engine_state()).await;
    assert_eq!(1, batch_rows(&batches), "`{query}`: {batches:?}");
    assert_eq!(vec![1.0], numeric_values(&batches, &value), "`{query}`");

    // Legacy's synthetic column names must not displace matcher labels in an aliased answer.
    for (query, expected) in [
        (query, vec!["v", "time", "native_time_0"]),
        (r#"absent(missing{value="x"})"#, vec!["v", "value", "time"]),
        (r#"absent(missing{value=""})"#, vec!["v", "time"]),
    ] {
        let stmt = QueryLanguageParser::apply_alias_extension(operator_eval_stmt(query), "v");
        let plan = PromPlanner::stmt_to_plan_with_annotations(
            named_missing_table_provider().await,
            &stmt,
            &build_query_engine_state(),
            None,
            true,
        )
        .await
        .unwrap();
        let columns = plan
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>();
        assert_eq!(expected, columns, "`{query}` AS v: {plan:?}");
    }
}

/// A field selection over a missing table is empty, so a `__field__` matcher answers the empty
/// vector on the native route.
///
/// A `__field__` matcher narrows the field set of the table its selector reads. A missing table has
/// no field set to narrow, so every field selection over it is empty whichever field the matcher
/// names: the answer does not depend on whether the table happens to exist. The existing planner
/// answers these statements with the empty vector for the same reason - a missing table is planned
/// as `EmptyMetric` before the projection a `__field__` matcher builds, so the matcher is never
/// resolved against a fabricated layout.
///
/// The rows layout is the one every empty native answer publishes: the synthetic `time` grid, one
/// value column named after the statement and the nullable `__name__` column. The placeholder field
/// of the typed empty input is internal to the tree, so neither it nor the field the matcher names
/// is ever published.
#[tokio::test]
async fn native_missing_table_with_a_field_matcher_answers_the_empty_vector() {
    for query in [
        // The placeholder field the empty input declares, a field no fabricated layout holds, a
        // regex that would select several fields of a real table, and a negative matcher.
        r#"nonexistent_metric{__field__="value"}"#,
        r#"nonexistent_metric{__field__="field_0"}"#,
        r#"nonexistent{__field__=~"field_.*"}"#,
        r#"nonexistent_metric{__field__!="value"}"#,
        // The same empty answer through the nameless spelling: it reaches the zero-match branch
        // rather than the named one, and a field selection over a table with no rows is empty
        // either way.
        r#"{__name__="nonexistent", __field__="v"}"#,
    ] {
        let plan = build_native_fused_plan_with_provider(
            query,
            true,
            named_missing_table_provider().await,
        )
        .await;
        assert!(
            find_fused_series(&plan).is_some(),
            "`{query}` did not take the native route: {plan:?}"
        );
        assert!(
            contains_typed_empty_input(&plan),
            "`{query}` is not planned over the typed empty input: {plan:?}"
        );
        // No row names a field, so the published layout is the empty answer's: the grid, one value
        // column named after the statement, and the nullable name column.
        let columns = plan
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>();
        let value = parser::parse(query).unwrap().to_string();
        assert_eq!(
            vec![DEFAULT_TIME_INDEX_COLUMN, value.as_str(), METRIC_NAME],
            columns,
            "`{query}`: {plan:?}"
        );
        assert!(
            plan.schema()
                .field_with_name(None, METRIC_NAME)
                .expect("the rows root declares the name column")
                .is_nullable(),
            "`{query}`: {plan:?}"
        );
        let state = build_query_engine_state();
        let (_, batches) = execute(plan, &state).await;
        assert_eq!(
            0,
            batch_rows(&batches),
            "`{query}` answered rows over a table that does not exist: {batches:?}"
        );
    }
}

/// A zero-match selector is laid out by the operand of the set operation it is compared against.
///
/// `wide_total` carries two fields and `narrow_total` one, and the empty branch is the left operand
/// of an `or` whose right operand is `narrow_total`. A layout taken from the statement's first real
/// input - `wide_total` - gives the empty side two fields, and the compiler refuses a set operator
/// whose sides pair a different number of fields, which declines the whole statement.
#[tokio::test]
async fn native_zero_match_takes_the_layout_of_its_set_operand() {
    let table_provider = build_test_table_provider_with_tsid_tag_names(
        &[
            (
                (DEFAULT_SCHEMA_NAME.to_string(), "wide_total".to_string()),
                1,
                2,
            ),
            (
                (DEFAULT_SCHEMA_NAME.to_string(), "narrow_total".to_string()),
                1,
                1,
            ),
        ],
        &[vec!["tag_0".to_string()], vec!["tag_0".to_string()]],
        None,
    )
    .await;
    let query = r#"wide_total + on(tag_0) ({__name__=~"no_such_metric_.+"} or narrow_total)"#;
    let plan = build_native_fused_plan_with_provider(query, true, table_provider).await;
    let fused = find_fused_series(&plan)
        .unwrap_or_else(|| panic!("`{query}` did not take the native route: {plan:?}"));
    // A settled plan may wrap each input in its own segment, so the empty branch is found by what
    // it is rather than by where it sits.
    fn find_empty(plan: &LogicalPlan) -> Option<&LogicalPlan> {
        if super::native::is_typed_empty_input(plan) {
            return Some(plan);
        }
        plan.inputs().into_iter().find_map(find_empty)
    }
    let empty = fused
        .children()
        .iter()
        .find_map(find_empty)
        .unwrap_or_else(|| panic!("the empty branch is not one of the node's inputs: {plan:?}"));
    // The empty input is a raw series frame, so its series fields are what its layout is.
    let declaration =
        datatypes::series::frame::SeriesFrameDeclaration::parse(empty.schema().as_arrow())
            .unwrap_or_else(|error| panic!("the empty branch is not a raw series frame: {error}"));
    let empty_fields = declaration
        .series()
        .fields
        .iter()
        .map(|field| field.name.as_ref())
        .collect::<Vec<_>>();
    assert_eq!(
        empty_fields,
        vec!["field_0"],
        "the empty branch is not laid out by `narrow_total`"
    );
    // The operation above pairs fields by position and keeps the shorter side's, which is the one
    // field of `narrow_total`. The published layout names its values after the statement, so the
    // answer is the one value column the shorter side brings, not the wider side's two.
    let output = plan
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .collect::<Vec<_>>();
    let values = plan
        .schema()
        .fields()
        .iter()
        .filter(|field| field.data_type() == &ArrowDataType::Float64)
        .map(|field| field.name().as_str())
        .collect::<Vec<_>>();
    let expression = parser::parse(query).unwrap().to_string();
    assert_eq!(vec![expression.as_str()], values, "{output:?}");
}

/// A skipped selector keeps the field layout of its own table rather than borrowing a sibling's.
///
/// `narrow_total` carries one field and `wide_total` two. Laying the typed empty out from
/// `wide_total` would give `absent` two value columns instead of the one its table selects.
#[tokio::test]
async fn native_skipped_selector_keeps_its_table_layout() {
    let table_provider = build_test_table_provider_with_tsid_tag_names(
        &[
            (
                (DEFAULT_SCHEMA_NAME.to_string(), "wide_total".to_string()),
                1,
                2,
            ),
            (
                (DEFAULT_SCHEMA_NAME.to_string(), "narrow_total".to_string()),
                1,
                1,
            ),
        ],
        &[vec!["tag_0".to_string()], vec!["tag_0".to_string()]],
        None,
    )
    .await;
    let query = r#"absent(narrow_total{missing!=""}) + on() wide_total"#;
    let plan = build_native_fused_plan_with_provider(query, true, table_provider).await;
    assert!(find_fused_series(&plan).is_some(), "{plan:?}");
    let values = plan
        .schema()
        .fields()
        .iter()
        .filter(|field| field.data_type() == &ArrowDataType::Float64)
        .map(|field| field.name().as_str())
        .collect::<Vec<_>>();
    let expression = parser::parse(query).unwrap().to_string();
    assert_eq!(vec![expression.as_str()], values, "{plan:?}");
}

/// A skipped selector lays out the time column under its table's name before a live sibling's.
///
/// `lhs` carries the time index `ts`, `rhs` `event_ts`, and both carry the same fields. The typed
/// empty `lhs{missing!=""}` is the first input with a known layout, so the answer publishes `ts`
/// while only `rhs` scans. Without the skipping matcher both inputs scan and the answer still
/// publishes `ts`.
#[tokio::test]
async fn native_skipped_selector_keeps_its_time_name_before_a_live_scan() {
    async fn table_provider() -> DfTableSourceProvider {
        build_test_table_provider_with_tsid_tag_fields_and_field_order_and_times(
            &[
                ((DEFAULT_SCHEMA_NAME.to_string(), "lhs".to_string()), 1, 1),
                ((DEFAULT_SCHEMA_NAME.to_string(), "rhs".to_string()), 1, 1),
            ],
            &[vec!["tag_0".to_string()], vec!["tag_0".to_string()]],
            None,
            &["ts".to_string(), "event_ts".to_string()],
        )
        .await
    }
    let time_column = |plan: &LogicalPlan| {
        plan.schema()
            .fields()
            .iter()
            .filter(|field| matches!(field.data_type(), ArrowDataType::Timestamp(_, _)))
            .map(|field| field.name().clone())
            .collect::<Vec<_>>()
    };
    let query = r#"lhs{missing!=""} or rhs"#;
    let plan = build_native_fused_plan_with_provider(query, true, table_provider().await).await;
    assert!(find_fused_series(&plan).is_some(), "{plan:?}");
    assert_eq!(vec!["ts"], time_column(&plan), "{plan:?}");
    let scans = table_scans(&plan);
    assert_eq!(1, scans.len(), "{plan:?}");
    let filters = scans[0]
        .filters
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>();
    assert!(
        filters.iter().any(|filter| filter.contains("event_ts")),
        "the live scan binds its own time index: {plan:?}"
    );

    let query = "lhs or rhs";
    let plan = build_native_fused_plan_with_provider(query, true, table_provider().await).await;
    assert!(find_fused_series(&plan).is_some(), "{plan:?}");
    assert_eq!(vec!["ts"], time_column(&plan), "{plan:?}");
    let scans = table_scans(&plan);
    assert_eq!(2, scans.len(), "{plan:?}");
    let filters = scans
        .iter()
        .flat_map(|scan| scan.filters.iter())
        .map(ToString::to_string)
        .collect::<Vec<_>>();
    assert!(
        filters.iter().any(|filter| filter.contains("event_ts")),
        "{plan:?}"
    );
    assert!(
        filters
            .iter()
            .any(|filter| !filter.contains("event_ts") && filter.contains("ts")),
        "{plan:?}"
    );
}

/// Plans `query` with the native fused-series route on or off.
///
/// The table is the one [`build_test_table_provider`] builds — one tag `tag_0`, the millisecond
/// time index `timestamp`, one field `field_0` — which is the shape the selector context resolves
/// to a raw series schema of one field.
/// `absent_over_time` is answered natively, by `absent`'s own operation over a presence read of the
/// window, and its labels come from the selector's matchers.
///
/// The existing plan answers the call with a per-series UDF, which needs a metric name to read a
/// table from: a selector that names none - the shape `absent_over_time` is asked for when nothing
/// matches - has no name to write, so this is the plan that has to answer it.
#[tokio::test]
async fn native_absent_over_time_plans_over_discovered_metrics() {
    // Only one of the two metrics carries `no_such_label`, so the matcher that wants a value of it
    // narrows the discovery to that one metric and the route plans. A selector that narrowed to
    // both - checked below - plans as well, since each discovered metric answers for itself.
    let specs = ["alpha_total", "beta_total"]
        .into_iter()
        .map(|name| ((DEFAULT_SCHEMA_NAME.to_string(), name.to_string()), 2, 1))
        .collect::<Vec<_>>();
    let tags = vec![
        vec!["tag_0".to_string(), "no_such_label".to_string()],
        vec!["tag_0".to_string()],
    ];
    let provider = build_test_table_provider_with_tsid_tag_names(&specs, &tags, None).await;
    let plan = build_native_fused_plan_with_provider(
        r#"absent_over_time({no_such_label="x", tag_0="api"}[5m])"#,
        true,
        provider,
    )
    .await;
    let display = plan.display_indent().to_string();
    assert!(display.contains("FusedSeries"), "{display}");
    assert!(
        !display.contains("prom_absent_over_time"),
        "the answer must not be the existing per-series UDF: {display}"
    );
    let fused = find_fused_series(&plan).expect("fused plan");
    let tree = fused.tree().to_string();
    assert!(
        tree.contains(r#"Vector: absent {no_such_label="x", tag_0="api"}"#),
        "the labels are the selector's matchers: {tree}"
    );
    // A statement whose window runs where its samples are is planned as one tree per stage, so the
    // presence read is asserted across the plan rather than under the root node the frontend holds.
    let trees = fused_trees(&plan).join("\n");
    assert!(
        trees.contains("Window: last_over_time [300000ms]"),
        "the presence read folds the window: {trees}"
    );
    // The metric name is not a label of an `absent` answer, so the output has none.
    let names: Vec<&str> = plan
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .collect();
    for expected in ["tag_0", "no_such_label", "timestamp"] {
        assert!(
            names.contains(&expected),
            "{expected} missing from {names:?}"
        );
    }
    // The layout declares the per-row name column behind the labels, and an `absent` answer names
    // no row: the column is there, null for every row, and no label of the answer is the name.
    assert_eq!(Some(&METRIC_NAME), names.last(), "{names:?}");
    assert!(
        !names[..names.len() - 1].contains(&METRIC_NAME),
        "{names:?}"
    );

    // A selector that matches no metric table at all reads the typed empty input, and the route
    // still answers: no candidate table carries `no_such_label`, so the presence read finds nothing
    // and `absent` reports its matchers' labels at every point.
    let plan = build_native_fused_plan_with_provider(
        r#"absent_over_time({no_such_label="x", tag_0="api"}[5m])"#,
        true,
        metric_discovery_provider(&["alpha_total", "beta_total"]).await,
    )
    .await;
    let display = plan.display_indent().to_string();
    assert!(display.contains("FusedSeries"), "{display}");
    let fused = find_fused_series(&plan).expect("fused plan");
    let tree = fused.tree().to_string();
    assert!(
        tree.contains(r#"Vector: absent {no_such_label="x", tag_0="api"}"#),
        "a selector that matched no table still answers its matchers: {tree}"
    );

    // The same selector over metrics that all carry the label narrows to several, and it plans: each
    // discovered metric is read through its own raw source, so the presence read keeps every name
    // and the fused node is handed the union of those sources rather than a scan to bind.
    let specs = ["alpha_total", "beta_total"]
        .into_iter()
        .map(|name| ((DEFAULT_SCHEMA_NAME.to_string(), name.to_string()), 2, 1))
        .collect::<Vec<_>>();
    let tags = vec![
        vec!["tag_0".to_string(), "no_such_label".to_string()],
        vec!["tag_0".to_string(), "no_such_label".to_string()],
    ];
    let provider = build_test_table_provider_with_tsid_tag_names(&specs, &tags, None).await;
    let plan = build_native_fused_plan_with_provider(
        r#"absent_over_time({no_such_label="x", tag_0="api"}[5m])"#,
        true,
        provider,
    )
    .await;
    let display = plan.display_indent().to_string();
    assert!(display.contains("FusedSeries"), "{display}");
    assert!(
        !display.contains("prom_absent_over_time"),
        "the answer must not be the existing per-series UDF: {display}"
    );
    let fused = find_fused_series(&plan).expect("fused plan");
    // One input holds the whole discovery: its source binds both metric names.
    assert_eq!(1, fused.inputs().len(), "{plan:?}");
    fn source_metrics(plan: &LogicalPlan, out: &mut Vec<String>) {
        if let LogicalPlan::Extension(extension) = plan
            && let Some(source) = extension.node.as_any().downcast_ref::<RawSeriesSource>()
        {
            if source.bindings().is_empty() {
                out.push(source.metric_name().to_string());
            } else {
                out.extend(source.bindings().iter().map(|(_, name)| name.to_string()));
            }
        }
        for input in plan.inputs() {
            source_metrics(input, out);
        }
    }
    let mut sources = Vec::new();
    for input in fused.inputs() {
        source_metrics(input, &mut sources);
    }
    sources.sort();
    assert_eq!(vec!["alpha_total", "beta_total"], sources, "{plan:?}");
    // The tree reads presence through a fold that keeps the name, which is what tells two metrics
    // apart at runtime; a fold that dropped it would read them as one series.
    let trees = fused_trees(&plan).join("\n");
    assert!(
        trees.contains(r#"Vector: absent {no_such_label="x", tag_0="api"}"#),
        "the labels are the selector's matchers: {trees}"
    );
    assert!(
        trees.contains("Window: last_over_time [300000ms]"),
        "the presence read folds the window: {trees}"
    );
    assert!(
        !trees.contains("present_over_time"),
        "the fold keeps the name rather than dropping it: {trees}"
    );
    // The layout still declares the per-row name column, and an `absent` answer names no row: the
    // column is the nullable one every row leaves empty.
    let names = plan.schema().fields();
    let last = names.last().expect("the plan publishes a name column");
    assert_eq!(METRIC_NAME, last.name().as_str(), "{names:?}");
    assert_eq!(&ArrowDataType::Utf8, last.data_type(), "{names:?}");
    assert!(last.is_nullable(), "{names:?}");
    assert_eq!(
        1,
        names
            .iter()
            .filter(|field| field.name() == METRIC_NAME)
            .count(),
        "the name column is declared once: {names:?}"
    );
    // The binding below the node names no metric: the frames it reads name their own, so the lifted
    // assumption - that such a tree does not need the binding's name - is what is being pinned here.
    assert!(fused.binding().metric_name.is_none(), "{plan:?}");

    // A selector that names its metric answers with that metric's other equality matchers alone.
    let plan =
        build_native_fused_plan(r#"absent_over_time(some_metric{tag_0="x"}[5m])"#, true).await;
    let display = plan.display_indent().to_string();
    assert!(display.contains("FusedSeries"), "{display}");
    let fused = find_fused_series(&plan).expect("fused plan");
    let tree = fused.tree().to_string();
    assert!(
        tree.contains(r#"Vector: absent {tag_0="x"}"#),
        "a named metric is not a label of the answer: {tree}"
    );
}

/// Whether any canonical merge in `plan` asks to hand histogram frames across a boundary.
///
/// A merge hands on the samples it was given, so its answer kind is its child's - which is the fact
/// the admission gate this route used to carry read, and the reason it kept such a statement on the
/// existing plan. This reads the same fact off the plan the route now builds, so a test says
/// "histogram frames cross this boundary" about the node that carries them rather than about the
/// statement's answer kind.
fn fused_merges_answer_histograms(plan: &LogicalPlan) -> bool {
    fn visit(plan: &LogicalPlan, found: &mut bool) {
        if let LogicalPlan::Extension(Extension { node }) = plan
            && let Some(fused) = node.as_any().downcast_ref::<FusedSeries>()
        {
            *found |= fused.tree().root().any(&|node| {
                matches!(node.expr, NativeExpr::Merge { .. })
                    && node.output_field_kind(Some(FieldKind::Histogram))
                        == Some(FieldKind::Histogram)
            });
        }
        for input in plan.inputs() {
            visit(input, found);
        }
    }
    let mut found = false;
    visit(plan, &mut found);
    found
}

/// Every native tree the plan carries, outermost first: one per stage the plan splits into.
fn fused_trees(plan: &LogicalPlan) -> Vec<String> {
    fused_stages(plan)
        .into_iter()
        .map(|fused| fused.tree().to_string())
        .collect()
}

/// The fixture `build_native_fused_plan` plans against, for tests that state the outcome themselves.
async fn build_native_fused_table_provider() -> DfTableSourceProvider {
    build_test_table_provider_with_options(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
        1,
        1,
        vec![],
        ConcreteDataType::timestamp_millisecond_datatype(),
        false,
        ConcreteDataType::float64_datatype(),
        NATIVE_ENGINE,
    )
    .await
}

async fn build_native_fused_plan(query: &str, native_fused: bool) -> LogicalPlan {
    let table_provider = build_native_fused_table_provider().await;
    build_native_fused_plan_with_provider(query, native_fused, table_provider).await
}

async fn build_native_fused_plan_with_provider(
    query: &str,
    native_fused: bool,
    table_provider: DfTableSourceProvider,
) -> LogicalPlan {
    let eval_stmt = build_eval_stmt(query);
    PromPlanner::stmt_to_plan_with_annotations(
        table_provider,
        &eval_stmt,
        &build_query_engine_state(),
        None,
        native_fused,
    )
    .await
    .unwrap()
}

fn find_metric_physical_scan(plan: &LogicalPlan) -> Option<datafusion::logical_expr::TableScan> {
    if let LogicalPlan::Extension(Extension { node }) = plan {
        let fused = node.as_any().downcast_ref::<FusedSeries>()?;
        if let Some(LogicalPlan::TableScan(scan)) = fused.inputs().first() {
            return Some(scan.clone());
        }
        return fused
            .inputs()
            .into_iter()
            .find_map(find_metric_physical_scan);
    }
    plan.inputs()
        .into_iter()
        .find_map(find_metric_physical_scan)
}

fn is_fused_series(plan: &LogicalPlan) -> bool {
    matches!(
        plan,
        LogicalPlan::Extension(Extension { node }) if node.as_any().is::<FusedSeries>()
    )
}

fn find_fused_series(plan: &LogicalPlan) -> Option<&FusedSeries> {
    if let LogicalPlan::Extension(Extension { node }) = plan
        && let Some(fused) = node.as_any().downcast_ref::<FusedSeries>()
    {
        return Some(fused);
    }

    plan.inputs().into_iter().find_map(find_fused_series)
}

/// Whether `field` holds sample values: the native route declares one output column per field.
fn is_value_column(field: &Field) -> bool {
    field.data_type() == &ArrowDataType::Float64
        || field.data_type()
            == &common_query::native_histogram::native_histogram_value_type().as_arrow_type()
}

/// The field columns the narrowed scan of the plan projects, in the order it reads them.
fn scan_projected_field_names(plan: &LogicalPlan) -> Option<Vec<&str>> {
    fn visit<'a>(plan: &'a LogicalPlan, selection: &mut Option<Vec<&'a str>>) {
        if let LogicalPlan::TableScan(scan) = plan
            && scan.projection.is_some()
        {
            let fields = scan
                .projected_schema
                .fields()
                .iter()
                .filter(|field| is_value_column(field))
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>();
            selection.get_or_insert(fields);
        }
        for input in plan.inputs() {
            visit(input, selection);
        }
    }

    let mut selection = None;
    visit(plan, &mut selection);
    selection
}

fn value_field_count(plan: &LogicalPlan) -> usize {
    plan.schema()
        .fields()
        .iter()
        .filter(|field| is_value_column(field))
        .count()
}

/// The value column of a native producer's output.
///
/// The native route names a value column after the expression that produced it, not after the
/// tree's field, so the sample kind is what identifies it: the one column typed `Float64` or the
/// canonical native histogram struct. Every other column is time or a tag.
fn native_value_field<'a>(fused: &'a FusedSeries, context: &str) -> &'a Field {
    let mut values = fused.schema().fields().iter().filter(|field| {
        field.data_type() == &ArrowDataType::Float64
            || field.data_type() == &native_histogram_value_type().as_arrow_type()
    });
    let field = values
        .next()
        .unwrap_or_else(|| panic!("{context} published no field column"));
    assert!(
        values.next().is_none(),
        "{context} published more than one field column"
    );
    field
}

/// Timestamp over raw and evaluated vectors both use native execution, with anchors and offsets retained.
#[tokio::test]
async fn native_fused_timestamp_admits_raw_and_evaluated_vectors() {
    for (query, raw_selector) in [
        ("timestamp(some_metric @ 300 offset 1m)", true),
        ("timestamp(some_metric @ 300 offset -1m)", true),
        ("timestamp(abs(some_metric @ 300 offset 1m))", false),
        ("timestamp(abs(some_metric @ 300 offset -1m))", false),
    ] {
        let plan = build_native_fused_plan(query, true).await;
        let fused = find_fused_series(&plan).expect("timestamp should use the native route");
        if raw_selector {
            assert!(matches!(
                &fused.tree().root().expr,
                NativeExpr::Instant { op, .. } if op.value == promql::native::plan::InstantValue::Timestamp
            ));
        } else {
            assert!(matches!(
                &fused.tree().root().expr,
                NativeExpr::Timestamp { .. }
            ));
        }
    }
}

/// A multi-field row is one sample, so `timestamp` over it answers one value column natively.
#[tokio::test]
async fn native_fused_timestamp_over_multiple_fields_answers_one_value() {
    for query in ["timestamp(some_metric)", "timestamp(abs(some_metric))"] {
        let provider = build_test_table_provider_with_options(
            &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
            1,
            2,
            vec![],
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
            ConcreteDataType::float64_datatype(),
            NATIVE_ENGINE,
        )
        .await;
        let plan = build_native_fused_plan_with_provider(query, true, provider).await;
        let fused = find_fused_series(&plan)
            .unwrap_or_else(|| panic!("{query}: {}", plan.display_indent_schema()));
        native_value_field(fused, query);
    }
}

/// Literal roots need no raw scan, while a literal beside a selector broadcasts over that input.
///
/// `pi()` is a constant the statement itself decides, so it is bound where a literal is: as a scalar
/// root, as the constant side of a binary operation, and as a call's parameter.
#[tokio::test]
async fn native_fused_supports_constant_roots_and_selector_broadcasts() {
    for (query, value) in [("1 + 2", 3.0), ("-1", -1.0), ("pi()", std::f64::consts::PI)] {
        let plan = build_native_fused_plan(query, true).await;
        let fused = find_fused_series(&plan).expect("constant root uses native route");
        assert!(
            fused.children().is_empty(),
            "{query}: {:?}",
            fused.children()
        );
        let NativeExpr::Scalar(scalar) = &fused.tree().root().expr else {
            panic!("{query}: {:?}", fused.tree().root().expr);
        };
        assert_eq!(value, scalar.value, "{query}");
    }

    for query in [
        "some_metric * 100",
        "100 / some_metric",
        "-some_metric",
        "rate(some_metric[5m]) * 100",
        // `pi()` over a selector is the multiplication it was written as, and as a parameter it is
        // the kernel constant a literal would bind.
        "pi() * some_metric",
        "clamp_max(some_metric, pi())",
    ] {
        let plan = build_native_fused_plan(query, true).await;
        let fused = find_fused_series(&plan).expect("selector expression uses native route");
        assert_eq!(1, fused.children().len(), "{query}");
        assert!(
            matches!(fused.children()[0], LogicalPlan::TableScan(_)),
            "{query}"
        );
    }
}

/// A statement that reads no data plans without a scan, and one that reads a scan through a scalar
/// keeps the native route.
///
/// `scalar(v)` binds `NativeExpr::ScalarOf`, and a tree that holds it reads the whole vector: it is
/// classified `SinglePartition`, so it is not cut per series and the statement plans natively. It
/// must not be mistaken for a tree that keeps its source's matching key — that reading used to send
/// it, and `topk`/`histogram_quantile` with it, back to the previous planner.
#[tokio::test]
async fn native_fused_plans_dynamic_scalars() {
    for query in ["time() - 60", "vector(time())", "hour()"] {
        let plan = build_native_fused_plan(query, true).await;
        let fused = find_fused_series(&plan).expect("a data-free statement uses the native route");
        assert!(fused.children().is_empty(), "{query}");
    }
    for (query, expected_value, expected_label, expected_formatted_value) in [
        ("count_values(\"l\", vector(1))", "value", "l", "1"),
        (
            "count_values(\"value\", vector(1))",
            "native_value_0",
            "value",
            "1",
        ),
        ("count_values(\"time\", vector(1))", "value", "time", "1"),
        (
            "count_values(\"value\", vector(1)) by (native_value_0)",
            "native_value_1",
            "value",
            "1",
        ),
        (
            "count_values(\"vector(s)\", vector(1))",
            "value",
            "vector(s)",
            "1",
        ),
        (
            "count_values(\"__name__\", vector(1))",
            "value",
            "__name__",
            "1",
        ),
        ("count_values(\"值\", vector(1))", "value", "值", "1"),
        (
            "count_values(\"value\", vector(time() - time() + 1))",
            "native_value_0",
            "value",
            "1",
        ),
        (
            "count_values(\"value\", hour())",
            "native_value_0",
            "value",
            "__hour__",
        ),
        (
            "count_values(\"value\", abs(vector(1)))",
            "native_value_0",
            "value",
            "1",
        ),
        (
            "count_values(\"value\", count_values(\"native_value_0\", vector(1)))",
            "native_value_1",
            "value",
            "1",
        ),
    ] {
        let plan = build_native_fused_plan(query, true).await;
        let fused = find_fused_series(&plan).expect("data-free count_values takes native route");
        assert!(fused.children().is_empty(), "{query}");
        let expected_time = if expected_label == "time" {
            "native_time_0"
        } else {
            DEFAULT_TIME_INDEX_COLUMN
        };
        let expression = parser::parse(query).unwrap().to_string();
        // A data-free `count_values` is a samples root, so its rows layout declares the per-row
        // name column behind the label the node writes. When the label it writes is the name
        // itself, that one column is both: the layout names each column once. The value is named
        // after the expression, as in every other rows layout.
        let mut expected_schema = vec![expected_time, expression.as_str(), expected_label];
        if expected_label != METRIC_NAME {
            expected_schema.push(METRIC_NAME);
        }
        let root_fields = fused.tree().root().output.samples().unwrap();
        assert_eq!(
            vec![expected_value],
            root_fields
                .fields
                .iter()
                .map(|field| field.name.as_ref())
                .collect::<Vec<_>>(),
            "{query} native value field"
        );
        assert_eq!(
            expected_schema,
            fused
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            "{query} output schema"
        );
        let encoded = fused.serialize().unwrap();
        let decoded = FusedSeries::deserialize(&encoded).unwrap();
        assert_eq!(fused.schema(), decoded.schema(), "{query} roundtrip schema");
        let plan = LogicalPlan::Extension(Extension {
            node: Arc::new(decoded),
        });
        let (_, batches) = execute(plan, &build_query_engine_state()).await;
        assert!(!batches.is_empty(), "{query}");
        for batch in &batches {
            assert_eq!(
                expected_schema,
                batch
                    .schema()
                    .fields()
                    .iter()
                    .map(|field| field.name().as_str())
                    .collect::<Vec<_>>(),
                "{query} Arrow schema"
            );
            assert!(batch.num_rows() > 0, "{query}: {batch:?}");
            let output_label = batch
                .column(2)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let output_count = batch
                .column(1)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap();
            for row in 0..batch.num_rows() {
                let expected = if expected_formatted_value == "__hour__" {
                    let timestamp = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<TimestampMillisecondArray>()
                        .unwrap()
                        .value(row);
                    ((timestamp / 3_600_000).rem_euclid(24)).to_string()
                } else {
                    expected_formatted_value.to_string()
                };
                assert_eq!(
                    expected,
                    output_label.value(row),
                    "{query}: formatted label at row {row}"
                );
                assert_eq!(1.0, output_count.value(row), "{query}: count at row {row}");
            }
        }
    }
    let query = "sum(count_values(\"time\", vector(1)))";
    let plan = build_native_fused_plan(query, true).await;
    let fused = find_fused_series(&plan).expect("a data-free time label keeps the native route");
    assert!(fused.children().is_empty(), "{query}");
    assert_eq!(
        vec!["value"],
        fused
            .tree()
            .root()
            .output
            .samples()
            .unwrap()
            .fields
            .iter()
            .map(|field| field.name.as_ref())
            .collect::<Vec<_>>(),
        "{query} native value field"
    );
    let (_, batches) = execute(plan, &build_query_engine_state()).await;
    assert!(!batches.is_empty(), "{query}");

    // `scalar(m)` reads the whole vector: which series carries the one value at a point decides the
    // answer, so the tree runs where every series of `m` is gathered rather than per partition. That
    // still plans natively, as one fused node over the scan.
    let plan = build_native_fused_plan("scalar(some_metric)", true).await;
    let fused = find_fused_series(&plan)
        .unwrap_or_else(|| panic!("scalar() over a scan uses the native route: {plan}"));
    assert!(
        matches!(fused.tree().root().expr, NativeExpr::ScalarOf { .. }),
        "scalar() binds its own node: {plan}"
    );
    // The scalar side of a broadcast reads the whole vector, even when both sides read the same
    // table. Both selector occurrences bind their own source and the tree gathers before evaluation.
    let query = "some_metric > bool scalar(some_metric)";
    let plan = build_native_fused_plan(query, true).await;
    let fused = find_fused_series(&plan)
        .unwrap_or_else(|| panic!("same-table scalar broadcast uses the native route: {plan}"));
    assert_eq!(2, fused.inputs().len(), "{query}: {plan}");
    assert_eq!(
        vec!["some_metric".to_string(), "some_metric".to_string()],
        fused_input_metrics(&plan),
        "{query}: each selector occurrence binds its own source: {plan}"
    );
    assert!(
        matches!(
            input_locality(fused.tree().root()),
            InputLocality::SinglePartition
        ),
        "{query}: scalar() must see the whole vector: {plan}"
    );
}

/// An aggregate's parameter is part of the tree a data-free statement names its value field from.
///
/// The grouping label `value` in the parameter makes the synthetic value field of the data-free
/// vectors step aside to `native_value_0`, so the field name does not collide with the label.
#[tokio::test]
async fn native_fused_plans_a_dynamic_topk_parameter_grouped_by_the_value_field() {
    let query = "topk(scalar(sum by (value) (vector(1))), vector(2))";
    let plan = build_native_fused_plan(query, true).await;
    {
        let fused = find_fused_series(&plan).expect("a data-free topk uses the native route");
        assert!(fused.children().is_empty(), "{query}");
        assert_eq!(
            vec!["native_value_0"],
            fused
                .tree()
                .root()
                .output
                .samples()
                .unwrap()
                .fields
                .iter()
                .map(|field| field.name.as_ref())
                .collect::<Vec<_>>(),
            "{query} native value field"
        );
    }
    let (_, batches) = execute(plan, &build_query_engine_state()).await;
    let mut answers = Vec::new();
    for batch in &batches {
        let values = batch
            .column(1)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        answers.extend((0..batch.num_rows()).map(|row| values.value(row)));
    }
    assert!(!answers.is_empty(), "{query} answered nothing");
    assert!(
        answers.iter().all(|value| *value == 2.0),
        "{query} answered {answers:?}"
    );
}

/// A map whose parameter reads no data runs per partition over its scan.
#[tokio::test]
async fn native_fused_plans_varying_map_parameters() {
    let plan = build_native_fused_plan("round(some_metric, time() / 1e9)", true).await;
    let fused = find_fused_series(&plan).expect("a data-free parameter uses the native route");
    assert_eq!(1, fused.children().len());
    // Such a map is still one series at a time, so it can be one side of a two-scan match.
    let query = "round(some_metric, time() / 1e9) - on(tag_0) some_metric";
    let plan = build_native_fused_plan(query, true).await;
    let fused = find_fused_series(&plan).expect("the match uses the native route");
    assert_eq!(2, fused.children().len(), "{query}");
}

/// `max_of` and `min_of` are answered by the native route: the statement plans to one fused node
/// whose root is the scalar map the call binds, and the answer is the value the call computes.
///
/// The existing path has a kernel for neither name, so a statement that falls back answers nothing:
/// what answers these two is the tree, and the number it reports is the call's own.
#[tokio::test]
async fn native_fused_answers_max_of_and_min_of_over_two_scalars() {
    for (query, expected) in [("max_of(1, 2)", 2.0), ("min_of(1, 2)", 1.0)] {
        let plan = build_native_fused_plan(query, true).await;
        let fused = find_fused_series(&plan)
            .unwrap_or_else(|| panic!("a call of two scalars uses the native route: {plan}"));
        assert!(
            matches!(
                fused.tree().root().expr,
                NativeExpr::ParameterizedMap {
                    op: ParameterizedOp::MaxOf | ParameterizedOp::MinOf,
                    ..
                }
            ),
            "{query} bound another root: {}",
            fused.tree()
        );
        let (_, batches) = execute(plan, &build_query_engine_state()).await;
        let mut answers = Vec::new();
        for batch in &batches {
            let values = batch
                .column(1)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap();
            answers.extend((0..batch.num_rows()).map(|row| values.value(row)));
        }
        assert!(!answers.is_empty(), "{query} answered nothing");
        assert!(
            answers.iter().all(|value| *value == expected),
            "{query} answered {answers:?}"
        );
    }
}

#[tokio::test]
async fn native_frame_request_plans_an_evaluated_vector()
-> std::result::Result<(), Box<dyn std::error::Error>> {
    let mut ctx = QueryContext::arc();
    Arc::make_mut(&mut ctx).request_promql_series_frame();
    let (provider, _, _) = build_test_table_provider_with_tsid_tag_fields_and_ctx(
        &[((DEFAULT_SCHEMA_NAME.into(), "some_metric".into()), 1, 1)],
        &[vec!["host".into()]],
        None,
        &["timestamp".into()],
        vec![],
        ctx,
        false,
    )
    .await;
    let plan = build_native_fused_plan_with_provider(
        "sum by(host)(rate(some_metric[5m]))",
        true,
        provider,
    )
    .await;
    let frame = SeriesFrameDeclaration::parse(plan.schema().as_arrow())?;
    assert_eq!(frame.content(), FrameContent::Evaluated);
    assert_eq!(frame.labels(), FrameLabelMode::Explicit);
    Ok(())
}

/// The flag on and a shape the compiler accepts: the statement plans to one native node.
#[tokio::test]
async fn native_fused_rate_plans_to_a_fused_series_node() {
    let plan = build_native_fused_plan("rate(some_metric[5m])", true).await;

    let display = plan.display_indent().to_string();
    assert!(
        display.contains("native_tree=[\nWindow: rate [300000ms]"),
        "{display}"
    );
    // The node reads the selector's own scan; nothing between them packs the frame it reads.
    assert!(display.contains("TableScan: some_metric"), "{display}");
    // The plan line is the compiled tree, not the query text the tree was compiled from.
    let fused = find_fused_series(&plan).expect("the plan holds a native node");
    assert_eq!(
        // The value is named after the expression, and the rows layout declares the per-row name
        // column behind the labels.
        vec!["timestamp", "rate(some_metric[5m])", "tag_0", "__name__"],
        plan.schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>()
    );
    // The scan below is chosen during physical planning, so the route cannot know whether it is
    // the legacy scan (`KeyThenTime`) or the two-phase one (`Contiguous`) and must bind the weaker
    // guarantee both provide. `rate` compiles to one window over that raw input. The canonical
    // merge planner test uses an evaluated subquery window.
    let NativeExpr::Window { input, .. } = &fused.tree().root().expr else {
        panic!("the root is not a window: {:?}", fused.tree().root().expr);
    };
    let NativeExpr::Input(bound) = &input.expr else {
        panic!("the window's input is not an input: {:?}", input.expr);
    };
    assert_eq!(
        SeriesOrdering::Contiguous,
        bound.ordering,
        "the tree claimed an ordering a raw-series scan need not guarantee"
    );
    // A single-metric `rate` streams: the window drops the metric name, but every series the scan
    // hands over is named the same one, so the drop tells none of them apart and nothing has to
    // collect what the window hands out.
    assert_eq!(Some("some_metric"), fused.binding().metric_name.as_deref());
    assert!(!fused.is_canonical_producer(), "{display}");
    let [LogicalPlan::TableScan(_)] = fused.children() else {
        panic!("the window does not read the scan itself: {display}");
    };
}

/// A `rate` over a selector that discovered several metrics keeps its collection: two of those
/// metrics can agree on every ordinary label, so the name the window drops is the only thing
/// telling them apart - and the merge is what reports the collision.
#[tokio::test]
async fn native_fused_multi_metric_rate_keeps_its_canonical_merge() {
    let query = r#"rate({tag_0="x"}[5m])"#;
    let plan = build_native_fused_plan_with_provider(
        query,
        true,
        metric_discovery_provider(&["alpha_total", "beta_total"]).await,
    )
    .await;
    let consumer =
        find_fused_series(&plan).unwrap_or_else(|| panic!("`{query}` is not native: {plan}"));
    let [child] = consumer.children() else {
        panic!("`{query}`: the boundary has one producer: {plan}");
    };
    let producer = find_fused_series(child).unwrap_or_else(|| panic!("`{query}`: {plan}"));
    assert!(producer.is_canonical_producer(), "`{query}`: {plan}");
    assert!(
        matches!(producer.tree().root().expr, NativeExpr::Merge { .. }),
        "`{query}`: the window's pieces are collected: {:?}",
        producer.tree().root().expr
    );
}

/// A fold already answers one series per group, so a drop above it has nothing left to collect.
#[tokio::test]
async fn a_drop_above_a_fold_needs_no_collection() {
    for query in [
        "sum(some_metric) * 2",
        "-sum(some_metric)",
        "abs(sum by (tag_0) (some_metric))",
    ] {
        let plan = build_native_fused_plan(query, true).await;
        let trees = fused_trees(&plan);
        assert!(
            !trees.is_empty(),
            "`{query}` left the native route: {}",
            plan.display_indent_schema()
        );
        assert!(
            !trees.iter().any(|tree| tree.contains("Merge")),
            "`{query}` collected a drop the fold's own labels already told apart: {trees:?}"
        );
    }
}

/// A scan that carries `__type__` or `__unit__` as a tag can hold two series that agree on
/// everything else, and a range function drops those two along with the name. A fixed metric name
/// proves nothing about them, so the collection stays.
#[tokio::test]
async fn native_fused_metadata_tag_in_the_binding_keeps_the_collection() {
    for metadata in ["__type__", "__unit__"] {
        let query = "rate(some_metric[5m])";
        let specs = vec![(
            (DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string()),
            2,
            1,
        )];
        let tags = vec![vec!["tag_0".to_string(), metadata.to_string()]];
        let plan = build_native_fused_plan_with_provider(
            query,
            true,
            build_test_table_provider_with_tsid_tag_names(&specs, &tags, None).await,
        )
        .await;
        let consumer = find_fused_series(&plan)
            .unwrap_or_else(|| panic!("{metadata}: `{query}` is not native: {plan}"));
        let [child] = consumer.children() else {
            panic!("{metadata}: `{query}`: the boundary has one producer: {plan}");
        };
        let producer =
            find_fused_series(child).unwrap_or_else(|| panic!("{metadata}: `{query}`: {plan}"));
        assert!(
            matches!(producer.tree().root().expr, NativeExpr::Merge { .. }),
            "{metadata}: `{query}` keeps the collection: {:?}",
            producer.tree().root().expr
        );
    }
}

#[tokio::test]
async fn native_fused_time_partitioned_table_reads_through_a_raw_source() {
    let table_provider = native_engine_provider(vec![1]).await;
    let native =
        build_native_fused_plan_with_provider("rate(some_metric[2m])", true, table_provider).await;
    let fallback_provider = native_engine_provider(vec![1]).await;
    let without_flag =
        build_native_fused_plan_with_provider("rate(some_metric[2m])", false, fallback_provider)
            .await;
    // A table partitioned on its time index splits one series across regions, so the selector reads
    // it through a raw source and the window is evaluated above the reconciliation. Previously the
    // route declined here, which meant the existing plan did that work instead.
    let fused = find_fused_series(&native).expect("a split-series table is read natively");
    assert!(
        matches!(
            fused.inputs().first(),
            Some(LogicalPlan::Extension(extension))
                if extension.node.as_any().is::<promql::extension_plan::RawSeriesSource>()
        ),
        "{}",
        native.display_indent()
    );
    assert!(
        !without_flag
            .display_indent()
            .to_string()
            .contains("FusedSeries")
    );
}

/// A time index stored in seconds, microseconds or nanoseconds is read as stored, and the scan is
/// bounded by literals in that unit rather than by a cast of the column.
#[tokio::test]
async fn native_fused_reads_a_non_millisecond_time_index() {
    for (time_index, literal) in [
        (
            ConcreteDataType::timestamp_second_datatype(),
            "TimestampSecond(",
        ),
        (
            ConcreteDataType::timestamp_microsecond_datatype(),
            "TimestampMicrosecond(",
        ),
        (
            ConcreteDataType::timestamp_nanosecond_datatype(),
            "TimestampNanosecond(",
        ),
    ] {
        let table_provider = build_test_table_provider_with_options(
            &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
            1,
            1,
            vec![],
            time_index.clone(),
            false,
            ConcreteDataType::float64_datatype(),
            NATIVE_ENGINE,
        )
        .await;
        let native =
            build_native_fused_plan_with_provider("rate(some_metric[5m])", true, table_provider)
                .await;
        let display = native.display_indent().to_string();
        assert!(
            find_fused_series(&native).is_some(),
            "{time_index:?}: {display}"
        );
        assert_eq!(take_reported_decline(), None, "{time_index:?}: {display}");
        assert!(display.contains(literal), "{time_index:?}: {display}");
    }
}

/// A native histogram read without a window keeps every sample's own time, so a time index finer
/// than milliseconds is admitted: no window retains a histogram sample at the time it was read.
#[tokio::test]
async fn native_fused_instant_histogram_over_a_microsecond_time_index_is_admitted() {
    let table_provider = build_test_table_provider_with_options(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
        1,
        1,
        vec![],
        ConcreteDataType::timestamp_microsecond_datatype(),
        false,
        native_histogram_value_type().clone(),
        MITO_ENGINE,
    )
    .await;
    let native =
        build_native_fused_plan_with_provider("avg(some_metric)", true, table_provider).await;
    let display = native.display_indent().to_string();
    assert!(
        find_fused_series(&native).is_some(),
        "`avg(some_metric)` left the native route: {display}"
    );
    assert_eq!(take_reported_decline(), None, "{display}");
}

/// A window keeps one time per sample, where a histogram sample finer than a millisecond needs the
/// window time beside the payload, so a raw histogram window is still refused.
#[tokio::test]
async fn native_fused_histogram_window_over_a_microsecond_time_index_is_declined() {
    let table_provider = build_test_table_provider_with_options(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
        1,
        1,
        vec![],
        ConcreteDataType::timestamp_microsecond_datatype(),
        false,
        native_histogram_value_type().clone(),
        MITO_ENGINE,
    )
    .await;
    assert_eq!(
        "histogram_over_a_sub_millisecond_time_index",
        native_decline_reason("count_over_time(some_metric[5m])", table_provider).await,
        "a raw histogram window needs a millisecond timeline"
    );
}

/// A per-point quantile window keeps one time per sample as a plain window does, so a raw histogram
/// window over a sub-millisecond time index is declined at planning rather than failing while it
/// ingests a timestamp it cannot carry.
#[tokio::test]
async fn native_fused_parameterized_histogram_window_over_a_microsecond_time_index_is_declined() {
    let table_provider = build_test_table_provider_with_options(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
        1,
        1,
        vec![],
        ConcreteDataType::timestamp_microsecond_datatype(),
        false,
        native_histogram_value_type().clone(),
        MITO_ENGINE,
    )
    .await;
    assert_eq!(
        "histogram_over_a_sub_millisecond_time_index",
        native_decline_reason(
            "quantile_over_time(time() / 120, some_metric[5m])",
            table_provider
        )
        .await,
        "a per-point histogram window needs a millisecond timeline"
    );
}

/// An append-mode table is served by the fused node, not handed back to the existing plan: its raw
/// series stream collapses a repeated timestamp to the row the existing plan reads, so both agree.
#[tokio::test]
async fn native_fused_append_mode_table_still_plans_fused_series() {
    let table_provider = build_test_table_provider_with_options(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
        1,
        1,
        vec![],
        ConcreteDataType::timestamp_millisecond_datatype(),
        true,
        ConcreteDataType::float64_datatype(),
        NATIVE_ENGINE,
    )
    .await;
    let native =
        build_native_fused_plan_with_provider("rate(some_metric[5m])", true, table_provider).await;
    let fallback_provider = build_test_table_provider_with_options(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
        1,
        1,
        vec![],
        ConcreteDataType::timestamp_millisecond_datatype(),
        true,
        ConcreteDataType::float64_datatype(),
        NATIVE_ENGINE,
    )
    .await;
    let without_flag =
        build_native_fused_plan_with_provider("rate(some_metric[5m])", false, fallback_provider)
            .await;
    assert!(native.display_indent().to_string().contains("FusedSeries"));
    assert_ne!(
        native.display_indent().to_string(),
        without_flag.display_indent().to_string()
    );
}

#[tokio::test]
async fn native_fused_tag_partitioned_table_still_plans_fused_series() {
    let table_provider = native_engine_provider(vec![0]).await;
    let plan =
        build_native_fused_plan_with_provider("rate(some_metric[5m])", true, table_provider).await;
    assert!(plan.display_indent().to_string().contains("FusedSeries"));
}

/// A destination label that names a value field is the statement's error, not a lost value.
///
/// A tag is published under its own name, so a value field of that name has nowhere to go: the
/// projection used to skip the field, answering the statement without its value. Prometheus keeps
/// both, which one row cannot hold, so the collision is reported.
///
/// The form whose regex does not match is the same collision reached from the other side: the label
/// the statement does not replace stays null, and the filter that keeps rows with a value then drops
/// the row, so a rename would answer no samples at all.
#[tokio::test]
async fn label_functions_reject_a_destination_label_that_names_a_value_field() {
    for query in [
        // The overwrite: the destination label is the value field itself.
        r#"label_replace(some_metric, "field_0", "oops", "tag_0", ".*")"#,
        // The same destination label on the rows the regex leaves alone.
        r#"label_replace(some_metric, "field_0", "oops", "tag_0", "does-not-match")"#,
        // A missing source with a non-matching regex is a no-op before the rewrite is built.
        r#"label_replace(some_metric, "field_0", "oops", "missing", "does-not-match")"#,
        // An empty replacement for a new label is also a no-op before the rewrite is built.
        r#"label_replace(some_metric, "field_0", "", "tag_0", ".*")"#,
        r#"label_replace(some_metric, "field_0", "", "missing", ".*")"#,
        r#"label_join(some_metric, "field_0", "-", "tag_0", "tag_0")"#,
    ] {
        let eval_stmt = build_eval_stmt(query);
        let table_provider = build_test_table_provider(
            &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
            1,
            1,
        )
        .await;
        let error = PromPlanner::stmt_to_plan_with_annotations(
            table_provider,
            &eval_stmt,
            &build_query_engine_state(),
            None,
            false,
        )
        .await
        .expect_err("a destination label cannot take a value field's name");
        let message = error.to_string();
        assert!(
            message.contains("collides with a value field"),
            "`{query}` reports the collision: {message}"
        );
        assert!(
            message.contains("field_0"),
            "`{query}` names the colliding field: {message}"
        );
    }
}

/// A label rewrite that collapses the partition column runs as a canonical boundary.
///
/// The rewrite gives series from different regions one label set, so the pieces of that set have to
/// meet before the answer is written. A region-local producer only sees the partitions of the region
/// it runs in, which is why this shape used to keep the existing plan. Reading the occurrence through
/// its own `RawSeriesSource` instead puts the merge's producer on the frontend, above every region,
/// with its canonical router above all of them - the placement the distributed planner already used -
/// so each label set is collected from every region's contribution.
///
/// Only a tree with a canonical merge claims a label-set answer: `rate` on the same partitioned table
/// keeps fusing over the bare scan it read, which the tag-partitioned test above asserts.
#[tokio::test]
async fn native_fused_partitioned_table_label_rewrite_plans_a_canonical_boundary() {
    let query = r#"label_replace(some_metric, "tag_0", "same", "tag_0", ".*")"#;
    let plan =
        build_native_fused_plan_with_provider(query, true, native_engine_provider(vec![0]).await)
            .await;
    let fused = find_fused_series(&plan).unwrap_or_else(|| {
        panic!(
            "a collapsing rewrite over a partitioned table must fuse: {}",
            plan.display_indent()
        )
    });
    // The boundary is the two nodes: the producer merges the pieces of one label set on the
    // frontend, and the consumer above it publishes the rows.
    assert!(
        matches!(fused.tree().root().expr, NativeExpr::Input(_)),
        "the statement's rows are read from the boundary below: {}",
        plan.display_indent()
    );
    let trees = fused_trees(&plan);
    assert!(
        trees
            .iter()
            .any(|tree| tree.contains("Merge: canonical label-set merge")),
        "{query} answers without the boundary the rewrite needs: {trees:?}\n{}",
        plan.display_indent()
    );
    // The occurrence reads through its own raw source, which is what the producer above the regions
    // reads: a bare scan would be read region-locally and the frame would never reach the producer.
    assert_eq!(
        vec![("some_metric".to_string(), vec!["field_0".to_string()])],
        fused_sources(&plan),
        "{query}: the boundary reads the occurrence through its own source: {}",
        plan.display_indent()
    );
}

/// A `predict_linear` horizon whose instant leaves `i64` keeps the native route: the regression
/// reads only how far each sample is from it, so the kernel takes the shift widened.
///
/// The window is wrapped in `topk`, a whole-vector consumer: it makes the route cut the window as a
/// segment and decide the statement's plan while planning.
///
/// A platform whose `SystemTime` cannot represent the `5e18 ms` start skips the shape;
/// `native_tree_supported_declines_the_fold_offsets_that_overflow` covers admission there.
#[tokio::test]
async fn native_fused_predict_linear_horizon_past_i64_keeps_the_native_route() {
    // The far end of the `i64` millisecond range, one step apart. Windows' `SystemTime` and
    // 32-bit `time_t` targets cannot represent it, so they cannot build this statement.
    let Some(far_start) = UNIX_EPOCH.checked_add(Duration::from_millis(5_000_000_000_000_000_000))
    else {
        return;
    };
    let plan_for = |query: &str, native_fused| {
        let query = query.to_string();
        async move {
            let mut eval_stmt = build_eval_stmt(&query);
            eval_stmt.start = far_start;
            eval_stmt.end = eval_stmt
                .start
                .checked_add(Duration::from_millis(10_000))
                .unwrap();
            let provider = build_test_table_provider_with_options(
                &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
                1,
                1,
                vec![],
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
                ConcreteDataType::float64_datatype(),
                NATIVE_ENGINE,
            )
            .await;
            PromPlanner::stmt_to_plan_with_annotations(
                provider,
                &eval_stmt,
                &build_query_engine_state(),
                None,
                native_fused,
            )
            .await
            .unwrap()
        }
    };
    // `@ 0` folds to the grid's own start, which the horizon then adds to a point of the grid.
    let query = "topk(1, predict_linear(some_metric[1m] @ 0, 60))";
    let native = plan_for(query, true).await;
    assert!(
        find_fused_series(&native).is_some(),
        "{query} reads an instant the runtime computes and must take the native route: {}",
        native.display_indent()
    );
    let fallback = plan_for(query, false).await;
    assert!(
        find_fused_series(&fallback).is_none(),
        "{query}: the existing planner reads no native tree: {}",
        fallback.display_indent()
    );
    // The same shape over a statement near the epoch fits, so the route is not narrowed.
    let near = plan_for("topk(1, rate(some_metric[5m]))", true).await;
    assert!(
        find_fused_series(&near).is_some(),
        "a window that fits must keep the native route: {}",
        near.display_indent()
    );
}

/// A collapsing rewrite on an unsplit table lowers the same canonical tree to its producer.
#[tokio::test]
async fn native_fused_label_rewrite_lowers_canonical_boundary() {
    let query = r#"label_replace(some_metric, "tag_0", "same", "tag_0", ".*")"#;
    let plan = build_native_fused_plan(query, true).await;
    let consumer = find_fused_series(&plan).expect("the canonical boundary has a consumer");
    assert!(matches!(consumer.tree().root().expr, NativeExpr::Input(_)));
    let [child] = consumer.children() else {
        panic!("the consumer must read one canonical producer: {plan}");
    };
    let producer = find_fused_series(child).expect("the boundary has a canonical producer");
    assert!(producer.is_canonical_producer(), "{plan}");
    assert!(matches!(
        producer.tree().root().expr,
        NativeExpr::Merge { .. }
    ));
    assert!(
        producer
            .schema()
            .fields()
            .iter()
            .any(|field| field.name() == "labels"),
        "the producer exports labeled frames: {plan}"
    );
    assert!(
        sorted_column_names(&plan).contains(&"tag_0".to_string()),
        "the consumer retains the rewritten output label: {plan}"
    );
    let expression = parser::parse(query).unwrap().to_string();
    assert!(
        sorted_column_names(&plan)
            .iter()
            .any(|name| name == &expression),
        "the boundary publishes the expression-named value column `{expression}`: {plan}"
    );
}

/// A metric provider whose physical table is stored in Narthex when `narthex` is set.
async fn count_narthex_metric_provider(narthex: bool) -> DfTableSourceProvider {
    count_projection_metric_provider(&["tag_0"], narthex).await
}

/// A one-field metric provider with `tags` in source order, stored in Narthex when `narthex` is
/// set.
async fn count_projection_metric_provider(tags: &[&str], narthex: bool) -> DfTableSourceProvider {
    let tag_names = vec![
        tags.iter()
            .map(|tag| (*tag).to_string())
            .collect::<Vec<_>>(),
    ];
    build_test_table_provider_with_tsid_tag_fields_and_ctx(
        &[(
            (DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string()),
            tags.len(),
            1,
        )],
        &tag_names,
        None,
        &["timestamp".to_string()],
        vec![],
        QueryContext::arc(),
        narthex,
    )
    .await
    .0
}

/// The physical metric table fixture's id, whose single region route proves every series complete.
const COUNT_PROJECTION_PHYSICAL_TABLE_ID: u32 = 999;

async fn build_dist_proven_state(table_id: u32) -> QueryEngineState {
    use common_meta::key::{MetadataKey, MetadataValue};

    let backend: KvBackendRef = Arc::new(MemoryKvBackend::<common_meta::error::Error>::default());
    backend
        .put(
            PutRequest::new()
                .with_key(TableRouteKey::new(table_id).to_bytes())
                .with_value(
                    TableRouteValue::physical(vec![RegionRoute {
                        region: Region {
                            id: RegionId::new(table_id, 0),
                            ..Default::default()
                        },
                        ..Default::default()
                    }])
                    .try_as_raw_value()
                    .unwrap(),
                ),
        )
        .await
        .unwrap();
    let table_route_cache = Arc::new(new_table_route_cache(
        "count-projection-route-test".to_string(),
        CacheBuilder::new(16).build(),
        backend.clone(),
    ));
    let partition_info_cache = Arc::new(new_partition_info_cache(
        "count-projection-partition-test".to_string(),
        CacheBuilder::new(16).build(),
        table_route_cache.clone(),
    ));
    let partition_rule_manager = Arc::new(PartitionRuleManager::new(
        backend,
        table_route_cache,
        partition_info_cache,
    ));
    QueryEngineState::new(
        new_memory_catalog_manager().unwrap(),
        Some(partition_rule_manager),
        None,
        None,
        None,
        None,
        true,
        Plugins::default(),
        QueryOptions::default(),
    )
}

async fn build_dist_count_projection_plan(
    query: &str,
    provider: DfTableSourceProvider,
    state: &QueryEngineState,
) -> LogicalPlan {
    PromPlanner::stmt_to_plan_with_annotations(provider, &build_eval_stmt(query), state, None, true)
        .await
        .unwrap()
}

/// The `Partial` split is placed by the complete-series route proof, so a table without the
/// verified Narthex rewrite keeps its full scan projection. A two-field table splits while pruning
/// tags the ungrouped count does not read, and an unproven route keeps a raw source with complete
/// tags.
#[tokio::test]
async fn native_group_projection_follows_partial_label_dependencies() {
    let state = build_dist_proven_state(COUNT_PROJECTION_PHYSICAL_TABLE_ID).await;
    let query = "count(rate(some_metric[5m]))";
    let plan =
        build_dist_count_projection_plan(query, count_narthex_metric_provider(false).await, &state)
            .await;
    let display = plan.display_indent_schema().to_string();
    let partial = find_final_split(&plan)
        .and_then(partial_below)
        .unwrap_or_else(|| panic!("`{query}` must split: {display}"));
    assert!(
        partial.binding().tags.contains(&"tag_0".to_string()),
        "`{query}` keeps its bound tags: {display}"
    );
    let [LogicalPlan::TableScan(scan)] = partial.inputs()[..] else {
        panic!("`{query}` keeps the bare scan: {display}");
    };
    assert!(
        scan.projected_schema
            .fields()
            .iter()
            .any(|field| field.name() == "tag_0"),
        "`{query}` without the verified Narthex rewrite keeps the full scan projection: {display}"
    );

    // Two value fields are one Partial state with two accumulator columns; they keep their value
    // projection and prune tags the ungrouped count does not read.
    let two_fields = build_test_table_provider_with_tsid_tag_fields_and_ctx(
        &[(
            (DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string()),
            1,
            2,
        )],
        &[vec!["tag_0".to_string()]],
        None,
        &["timestamp".to_string()],
        vec![],
        QueryContext::arc(),
        true,
    )
    .await
    .0;
    let plan = build_dist_count_projection_plan("count(some_metric)", two_fields, &state).await;
    let display = plan.display_indent_schema().to_string();
    let partial = find_final_split(&plan)
        .and_then(partial_below)
        .unwrap_or_else(|| panic!("the two-field count must split: {display}"));
    assert!(
        partial.binding().tags.is_empty(),
        "a two-field count binds no tag: {display}"
    );
    let [LogicalPlan::TableScan(scan)] = partial.inputs()[..] else {
        panic!("the two-field count keeps the bare scan: {display}");
    };
    assert!(
        !scan
            .projected_schema
            .fields()
            .iter()
            .any(|field| field.name() == "tag_0"),
        "a two-field count drops an unrelated tag: {display}"
    );
    let mut fields = scan_projected_field_names(&plan).unwrap_or_default();
    fields.sort_unstable();
    assert_eq!(vec!["field_0", "field_1"], fields, "{display}");

    // Without a complete-series route proof the count reads through a RawSeriesSource. It drops the
    // tag too, and binds the series ID, by which the frontend puts a split series together.
    let unproven = build_dist_query_engine_state();
    let plan = build_dist_count_projection_plan(
        "count(some_metric)",
        count_narthex_metric_provider(true).await,
        &unproven,
    )
    .await;
    let display = plan.display_indent_schema().to_string();
    let partial = find_final_split(&plan)
        .and_then(partial_below)
        .unwrap_or_else(|| panic!("the unproven count must split: {display}"));
    let [LogicalPlan::Extension(Extension { node })] = partial.inputs()[..] else {
        panic!("the unproven route reads through a raw source: {display}");
    };
    let source = node
        .as_any()
        .downcast_ref::<RawSeriesSource>()
        .unwrap_or_else(|| panic!("the unproven route reads through RawSeriesSource: {display}"));
    assert_eq!(["__tsid"], source.tags(), "{display}");
    assert!(!source.merges_label_sets(), "{display}");
}

/// The names of `tags` that `scan` projects.
fn projected_tags<'a>(
    scan: &datafusion::logical_expr::TableScan,
    tags: &[&'a str],
) -> Vec<&'a str> {
    let schema = scan.projected_schema.as_arrow();
    tags.iter()
        .copied()
        .filter(|tag| schema.column_with_name(tag).is_some())
        .collect()
}

/// Every selector of a statement reads only the labels the statement needs from it, on every
/// placement. Shapes that compare whole label sets, or publish them, read all.
#[tokio::test]
async fn native_scans_read_only_the_labels_a_statement_needs() {
    const ALL: &[&str] = &["tag_0", "tag_1", "tag_2"];
    let proven = build_dist_proven_state(COUNT_PROJECTION_PHYSICAL_TABLE_ID).await;
    let unproven = build_dist_query_engine_state();
    let standalone = build_query_engine_state();
    for (query, expected) in [
        ("m_a", &[ALL][..]),
        ("m_a and on(tag_0) m_b", &[ALL, &["tag_0"]]),
        ("m_a unless on(tag_0) m_b", &[ALL, &["tag_0"]]),
        ("m_a or on(tag_0) m_b", &[ALL, ALL]),
        ("m_a and m_b", &[ALL, ALL]),
        ("sum by (tag_1) (m_a and on(tag_0) m_b)", &[ALL, &["tag_0"]]),
        ("sum by (tag_1) (m_a or on(tag_0) m_b)", &[ALL, ALL]),
        ("m_a / on(tag_0) m_b", &[&["tag_0"], &["tag_0"]]),
        ("m_a / m_b", &[ALL, ALL]),
        ("m_a * on(tag_0) group_left(tag_9) m_b", &[ALL, &["tag_0"]]),
        (
            "sum by (tag_9) (m_a * on(tag_0) group_left(tag_9) m_b)",
            &[ALL, &["tag_0"]],
        ),
        (
            "sum by (tag_1) (m_a * on(tag_0) group_left(tag_1) m_b)",
            &[ALL, &["tag_0", "tag_1"]],
        ),
        (
            "sum by (tag_1) (m_a * on(tag_0) group_right() m_b)",
            &[&["tag_0"], ALL],
        ),
        ("absent(m_a)", &[&[]]),
        ("scalar(m_a)", &[&[]]),
        ("m_a * scalar(m_b)", &[ALL, &[]]),
        ("quantile by (tag_0) (0.5, m_a)", &[&["tag_0"]]),
        ("quantile(0.5, rate(m_a[5m]))", &[&[]]),
        ("count(m_a > 0)", &[&[]]),
        ("group by (tag_0) (m_a)", &[&["tag_0"]]),
        ("sum without (tag_0) (m_a)", &[&["tag_1", "tag_2"]]),
        ("count_values by (tag_0) (\"v\", m_a)", &[&["tag_0"]]),
        ("topk by (tag_0) (1, m_a)", &[ALL]),
        ("sum by (tag_0) (topk(1, m_a))", &[ALL]),
        ("stdvar(sort(m_a))", &[ALL]),
        ("stdvar(sort_by_label(m_a, \"tag_0\"))", &[ALL]),
        (
            "quantile by (dst) (0.5, label_replace(m_a, \"dst\", \"$1\", \"tag_1\", \"(.*)\"))",
            &[&["tag_1"]],
        ),
        // The user's own `__tsid` is not a label of any series.
        ("m_a and on(__tsid) m_b", &[ALL, ALL]),
        ("quantile by (__tsid) (0.5, m_a)", &[ALL]),
        (
            "count(m_a and on(tag_0) label_replace(m_b, \"__tsid\", \"1\", \"tag_0\", \".*\"))",
            &[ALL, ALL],
        ),
    ] {
        for state in [&proven, &unproven, &standalone] {
            let specs = ["m_a", "m_b"]
                .map(|name| ((DEFAULT_SCHEMA_NAME.to_string(), name.to_string()), 3, 1));
            let tag_names = vec![ALL.iter().map(|tag| tag.to_string()).collect::<Vec<_>>(); 2];
            let provider = build_test_table_provider_with_tsid_tag_fields_and_ctx(
                &specs,
                &tag_names,
                None,
                &["timestamp".to_string(), "timestamp".to_string()],
                vec![],
                QueryContext::arc(),
                true,
            )
            .await
            .0;
            let plan = build_dist_count_projection_plan(query, provider, state).await;
            let display = plan.display_indent_schema().to_string();
            let read = table_scans(&plan)
                .iter()
                .map(|scan| projected_tags(scan, ALL))
                .collect::<Vec<_>>();
            // A regional `Partial` of `without` is the one producer that reads fewer.
            if query.contains("without") && !std::ptr::eq(state, &proven) {
                assert_eq!(vec![ALL.to_vec()], read, "{query}: {display}");
            } else {
                assert_eq!(expected, read, "{query}: {display}");
            }
            assert!(
                !plan
                    .schema()
                    .fields()
                    .iter()
                    .any(|field| field.name() == "__tsid"),
                "{query}: {display}"
            );
        }
    }
}

/// A selector whose labels are only compared binds a digest of the labels that nothing names. Its
/// scan still reads them all.
#[tokio::test]
async fn native_sources_bind_a_digest_of_the_labels_they_only_compare() {
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};

    const ALL: &[&str] = &["tag_0", "tag_1", "tag_2"];
    const DIGEST: &[&str] = &[OMITTED_LABELS_DIGEST];
    let state = build_query_engine_state();
    for (query, expected) in [
        ("m_a and m_b", &[ALL, DIGEST][..]),
        ("m_a unless m_b", &[ALL, DIGEST]),
        ("m_a or m_b", &[ALL, ALL]),
        ("m_a / m_b", &[ALL, DIGEST]),
        ("quantile(0.5, m_a and m_b)", &[DIGEST, DIGEST]),
        ("quantile(0.5, m_a or m_b)", &[DIGEST, DIGEST]),
        ("quantile(0.5, m_a / m_b)", &[DIGEST, DIGEST]),
        // Results that come from `m_a` must differ in their labels. `m_b` only filters, or is the
        // "one" side.
        (
            "quantile(0.5, m_a and on(tag_0) m_b)",
            &[&[OMITTED_LABELS_DIGEST, "tag_0"], &["__tsid", "tag_0"]],
        ),
        (
            "quantile(0.5, m_a * on(tag_0) group_left(tag_1) m_b)",
            &[
                &[OMITTED_LABELS_DIGEST, "tag_0", "tag_1"],
                &["__tsid", "tag_0", "tag_1"],
            ],
        ),
        (
            "quantile(0.5, m_b * on(tag_0) group_right(tag_1) m_a)",
            &[
                &["__tsid", "tag_0", "tag_1"],
                &[OMITTED_LABELS_DIGEST, "tag_0", "tag_1"],
            ],
        ),
        (
            "quantile by (tag_1) (0.5, m_a / ignoring(tag_0) m_b)",
            &[
                &[OMITTED_LABELS_DIGEST, "tag_0", "tag_1"],
                &[OMITTED_LABELS_DIGEST, "tag_0"],
            ],
        ),
        (
            "quantile(0.5, sum without (tag_0) (m_a))",
            &[&[OMITTED_LABELS_DIGEST, "tag_0"]],
        ),
        (
            "quantile(0.5, label_replace(m_a, \"tag_2\", \"$1\", \"tag_1\", \"(.*)\") and m_b)",
            &[&[OMITTED_LABELS_DIGEST, "tag_1", "tag_2"], DIGEST],
        ),
    ] {
        let specs =
            ["m_a", "m_b"].map(|name| ((DEFAULT_SCHEMA_NAME.to_string(), name.to_string()), 3, 1));
        let tag_names = vec![ALL.iter().map(|tag| tag.to_string()).collect::<Vec<_>>(); 2];
        let provider = build_test_table_provider_with_tsid_tag_fields_and_ctx(
            &specs,
            &tag_names,
            None,
            &["timestamp".to_string(), "timestamp".to_string()],
            vec![],
            QueryContext::arc(),
            true,
        )
        .await
        .0;
        let plan = build_dist_count_projection_plan(query, provider, &state).await;
        let display = plan.display_indent_schema().to_string();
        let mut bound = Vec::new();
        plan.apply(|plan| {
            if let LogicalPlan::Extension(Extension { node }) = plan
                && let [LogicalPlan::TableScan(_)] = plan.inputs()[..]
            {
                let node = node.as_any();
                let mut tags = match node.downcast_ref::<RawSeriesSource>() {
                    Some(source) => source.tags().to_vec(),
                    None => node
                        .downcast_ref::<FusedSeries>()
                        .unwrap()
                        .binding()
                        .tags
                        .clone(),
                };
                tags.sort();
                bound.push(tags);
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        assert_eq!(expected, bound, "{query}: {display}");
        for (scan, bound) in table_scans(&plan).iter().zip(&bound) {
            if !bound.iter().any(|tag| tag == "__tsid") {
                assert_eq!(ALL, projected_tags(scan, ALL), "{query}: {display}");
            }
        }
    }
}

/// `rate` and `increase` choose their kernel by the OTLP temporality label, so its column is read
/// even when no consumer above them asks for it.
#[tokio::test]
async fn native_unsplit_scans_keep_the_temporality_label() {
    let temporality = OTLP_AGGREGATION_TEMPORALITY_LABEL;
    let tags = ["tag_0", temporality];
    for (query, expected) in [
        ("quantile(0.5, rate(some_metric[5m]))", &[temporality][..]),
        ("quantile(0.5, irate(some_metric[5m]))", &[]),
        ("absent(increase(some_metric[5m]))", &[temporality]),
    ] {
        let plan = build_dist_count_projection_plan(
            query,
            count_projection_metric_provider(&tags, true).await,
            &build_dist_query_engine_state(),
        )
        .await;
        let display = plan.display_indent_schema().to_string();
        let read = table_scans(&plan)
            .iter()
            .map(|scan| projected_tags(scan, &tags))
            .collect::<Vec<_>>();
        assert_eq!(vec![expected.to_vec()], read, "{query}: {display}");
    }
}

/// The `Partial` split is placed by the complete-series route proof; projection pruning only
/// narrows that already-placed producer's scan. Beyond grouping tags, the projection keeps labels
/// the admitted aggregate kinds, windows, maps and scalar binaries read; a pushed-only filter
/// column stays in the scan predicate rather than its output projection.
#[tokio::test]
async fn native_partial_projection_keeps_dependencies_and_drops_unrelated_tags() {
    let state = build_dist_proven_state(COUNT_PROJECTION_PHYSICAL_TABLE_ID).await;
    for (query, expected) in [
        ("count(some_metric)", vec![]),
        ("sum(some_metric)", vec![]),
        (r#"sum(some_metric{tag_1="x"})"#, vec![]),
        ("count by (tag_0) (some_metric)", vec!["tag_0"]),
        ("sum by (tag_0) (some_metric)", vec!["tag_0"]),
        ("count(rate(some_metric[5m]))", vec![]),
        ("sum by (tag_0) (rate(some_metric[5m]))", vec!["tag_0"]),
        ("sum by (__name__) (some_metric)", vec![]),
        ("count by (__name__) (some_metric)", vec![]),
        ("sum by (missing) (some_metric)", vec![]),
        (
            r#"sum by (tag_0) (rate(some_metric{tag_1="x"}[5m]))"#,
            vec!["tag_0"],
        ),
        ("sum without (tag_0) (some_metric)", vec!["tag_1", "tag_2"]),
        (
            "count without (tag_0) (some_metric)",
            vec!["tag_1", "tag_2"],
        ),
        ("sum without (tag_0, tag_1) (some_metric)", vec!["tag_2"]),
        (
            "sum without (missing) (some_metric)",
            vec!["tag_0", "tag_1", "tag_2"],
        ),
        ("sum by (tag_0) (abs(rate(some_metric[5m])))", vec!["tag_0"]),
        ("sum by (tag_0) (rate(some_metric[5m]) * 2)", vec!["tag_0"]),
        ("sum by (tag_0) (2 - rate(some_metric[5m]))", vec!["tag_0"]),
        (
            "sum by (tag_0) (last_over_time(some_metric[5m]))",
            vec!["tag_0"],
        ),
        ("sum by (tag_0) (timestamp(some_metric))", vec!["tag_0"]),
        (
            r#"sum by (tag_0) (label_replace(some_metric, "dst", "$1", "tag_1", "(.*)"))"#,
            vec!["tag_0", "tag_1"],
        ),
        (
            r#"sum by (dst) (label_join(some_metric, "dst", "-", "tag_0", "tag_1"))"#,
            vec!["tag_0", "tag_1"],
        ),
        (
            r#"sum by (dst) (label_replace(some_metric, "dst", "$1", "tag_0", "(.*)"))"#,
            vec!["tag_0"],
        ),
        (
            r#"sum without (tag_1) (label_replace(some_metric, "dst", "x", "tag_0", "(.*)"))"#,
            vec!["tag_0", "tag_2"],
        ),
    ] {
        let plan = build_dist_count_projection_plan(
            query,
            count_projection_metric_provider(&["tag_0", "tag_1", "tag_2"], true).await,
            &state,
        )
        .await;
        let display = plan.display_indent_schema().to_string();
        let partial = find_final_split(&plan)
            .and_then(partial_below)
            .unwrap_or_else(|| panic!("`{query}` must split: {display}"));
        let [LogicalPlan::TableScan(scan)] = partial.inputs()[..] else {
            panic!("`{query}` keeps the bare scan: {display}");
        };
        let mut kept: Vec<String> = ["tag_0", "tag_1", "tag_2"]
            .iter()
            .filter(|tag| {
                scan.projected_schema
                    .fields()
                    .iter()
                    .any(|field| field.name() == **tag)
            })
            .map(|tag| (*tag).to_string())
            .collect();
        kept.sort();
        let mut expected: Vec<String> = expected.iter().map(|tag| (*tag).to_string()).collect();
        expected.sort();
        assert_eq!(kept, expected, "`{query}` projected tags: {display}");
        assert_eq!(
            Some(vec!["field_0"]),
            scan_projected_field_names(&plan),
            "`{query}` keeps its value field: {display}"
        );
        assert_eq!(
            Some("some_metric"),
            partial.binding().metric_name.as_deref(),
            "{display}"
        );
        // `without` needs every label it does not name, so its binding stays complete and only the
        // scan narrows.
        let mut bound = partial.binding().tags.clone();
        bound.sort();
        if query.contains("without") {
            expected = ["tag_0", "tag_1", "tag_2"].map(String::from).to_vec();
        }
        assert_eq!(
            expected, bound,
            "`{query}` binds the tags it reads: {display}"
        );
        assert!(
            scan.filters
                .iter()
                .any(|filter| format!("{filter:?}").contains("__table_id")),
            "`{query}` keeps the logical table restriction: {display}"
        );
        assert!(
            scan.filters
                .iter()
                .any(|filter| format!("{filter:?}").contains("timestamp")),
            "`{query}` keeps the time bound: {display}"
        );
        let tag_predicate = query.contains(r#"{tag_1="x"}"#);
        assert_eq!(
            tag_predicate,
            scan.filters
                .iter()
                .any(|filter| format!("{filter:?}").contains("tag_1")),
            "`{query}` keeps a tag predicate when stated: {display}"
        );
        if tag_predicate {
            datafusion_optimizer::analyzer::AnalyzerRule::analyze(
                &crate::optimizer::const_normalization::ConstNormalizationRule,
                plan.clone(),
                &datafusion_common::config::ConfigOptions::default(),
            )
            .unwrap_or_else(|error| panic!("`{query}` must normalize its matcher filter: {error}"));
        }
    }
}

/// A range kernel that reads the OTLP temporality label needs it projected when the binding
/// carries the tag, while one that does not read it drops the label; a binding without the tag
/// needs no such dependency.
#[tokio::test]
async fn native_partial_projection_tracks_temporality_dependency() {
    let state = build_dist_proven_state(COUNT_PROJECTION_PHYSICAL_TABLE_ID).await;
    let temporality = OTLP_AGGREGATION_TEMPORALITY_LABEL;
    for (query, tags, expected) in [
        (
            "sum(rate(some_metric[5m]))",
            &["tag_0", temporality][..],
            vec![temporality],
        ),
        (
            "sum by (tag_0) (increase(some_metric[5m]))",
            &["tag_0", temporality][..],
            vec!["tag_0", temporality],
        ),
        (
            "sum(irate(some_metric[5m]))",
            &["tag_0", temporality][..],
            vec![],
        ),
        (
            "sum(avg_over_time(some_metric[5m]))",
            &["tag_0", temporality][..],
            vec![],
        ),
        (
            "sum(rate(some_metric[5m]))",
            &["tag_0", "tag_1"][..],
            vec![],
        ),
        (
            "sum by (tag_0) (increase(some_metric[5m]))",
            &["tag_0", "tag_1"][..],
            vec!["tag_0"],
        ),
    ] {
        let plan = build_dist_count_projection_plan(
            query,
            count_projection_metric_provider(tags, true).await,
            &state,
        )
        .await;
        let display = plan.display_indent_schema().to_string();
        let partial = find_final_split(&plan)
            .and_then(partial_below)
            .unwrap_or_else(|| panic!("`{query}` must split: {display}"));
        let [LogicalPlan::TableScan(scan)] = partial.inputs()[..] else {
            panic!("`{query}` keeps the bare scan: {display}");
        };
        let mut kept: Vec<String> = tags
            .iter()
            .filter(|tag| {
                scan.projected_schema
                    .fields()
                    .iter()
                    .any(|field| field.name() == **tag)
            })
            .map(|tag| (*tag).to_string())
            .collect();
        kept.sort();
        let mut expected: Vec<String> = expected.iter().map(|tag| (*tag).to_string()).collect();
        expected.sort();
        assert_eq!(kept, expected, "`{query}` projected tags: {display}");
    }
}

/// Whether `filters` carries a regex matcher on `label`, whatever pattern text the planner anchors
/// it to.
fn carries_regex(filters: &[DfExpr], label: &str) -> bool {
    filters.iter().any(|filter| {
        matches!(filter, DfExpr::BinaryExpr(binary)
            if binary.op == Operator::RegexMatch && binary.left.as_ref() == &col(label))
    })
}

/// The patterns `filters` states on `label`, anchored as the parser states a matcher.
fn regex_patterns(filters: &[DfExpr], label: &str) -> Vec<String> {
    filters
        .iter()
        .filter_map(|filter| match filter {
            DfExpr::BinaryExpr(binary)
                if binary.op == Operator::RegexMatch && binary.left.as_ref() == &col(label) =>
            {
                match binary.right.as_ref() {
                    DfExpr::Literal(ScalarValue::Utf8(Some(pattern)), _) => Some(pattern.clone()),
                    _ => None,
                }
            }
            _ => None,
        })
        .collect()
}

/// Whether a `Partial` producer reads its region's bare scan, the shape only a proven whole-series
/// route places on the regions.
fn runs_a_regional_partial(plan: &LogicalPlan) -> bool {
    fused_stages(plan).into_iter().any(|fused| {
        matches!(
            &fused.tree().root().expr,
            NativeExpr::Aggregate { op, .. } if op.stage == AggregateStage::Partial
        ) && fused
            .children()
            .iter()
            .any(|child| matches!(child, LogicalPlan::TableScan(_)))
    })
}

/// A match forwards the matcher on the labels it joins by to both operands, and keeps one stated on
/// any other label on the side that states it: the aggregate's regional scan filters on the grouping
/// regex and never on the many side's `instance` regex, which that side's own scan carries.
#[tokio::test]
async fn native_binary_aggregate_operands_project_and_preserve_filters() {
    let state = build_dist_proven_state(COUNT_PROJECTION_PHYSICAL_TABLE_ID).await;
    let tags = ["job", "instance", "pod"];
    for (query, aggregate_index, group, many_is_aggregate) in [
        (
            r#"some_metric{job=~"a.*",instance=~"a|b"} * on(job) group_left() max by(job)(some_metric)"#,
            1,
            "job",
            false,
        ),
        (
            r#"max by(job)(some_metric) * on(job) group_right() some_metric{job=~"a.*",instance=~"a|b"}"#,
            0,
            "job",
            false,
        ),
        (
            r#"count(some_metric{job=~"a.*",instance=~"a|b"} * on(job) group_left() max by(job)(some_metric))"#,
            1,
            "job",
            false,
        ),
        (
            r#"2 * (some_metric{job=~"a.*",instance=~"a|b"} * on(job) group_left() max by(job)(some_metric))"#,
            1,
            "job",
            false,
        ),
        (
            r#"some_metric{pod=~"a.*",instance=~"a|b"} / on(pod) group_left() sum by(pod)(some_metric)"#,
            1,
            "pod",
            false,
        ),
        (
            r#"max by(job,pod)(some_metric{job=~"a.*",instance=~"a|b"}) * on(job) group_left() max by(job)(some_metric)"#,
            1,
            "job",
            true,
        ),
    ] {
        let plan = build_dist_count_projection_plan(
            query,
            count_projection_metric_provider(&tags, true).await,
            &state,
        )
        .await;
        let display = plan.display_indent_schema().to_string();
        let scans = table_scans(&plan);
        assert_eq!(2, scans.len(), "{query}: {display}");
        for scan in &scans {
            assert!(
                carries_regex(&scan.filters, group),
                "{query}: the grouping regex is absent from a scan: {display}"
            );
            assert!(
                scan.filters
                    .iter()
                    .any(|filter| format!("{filter:?}").contains("__table_id")),
                "{query}: {display}"
            );
            assert!(
                scan.filters
                    .iter()
                    .any(|filter| format!("{filter:?}").contains("timestamp")),
                "{query}: {display}"
            );
        }
        assert!(
            carries_regex(&scans[1 - aggregate_index].filters, "instance"),
            "{query}: the many side's instance regex filters its own scan: {display}"
        );
        assert!(
            !carries_regex(&scans[aggregate_index].filters, "instance"),
            "{query}: the many-only instance regex must not reach the aggregate scan: {display}"
        );
        let projected_tags = |scan: &datafusion::logical_expr::TableScan| {
            tags.iter()
                .copied()
                .filter(|tag| {
                    scan.projected_schema
                        .fields()
                        .iter()
                        .any(|field| field.name() == *tag)
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(
            vec![group],
            projected_tags(&scans[aggregate_index]),
            "{query}: {display}"
        );
        assert_eq!(
            if many_is_aggregate {
                vec!["job", "pod"]
            } else {
                tags.to_vec()
            },
            projected_tags(&scans[1 - aggregate_index]),
            "{query}: {display}"
        );
        for scan in &scans {
            for column in ["field_0", "timestamp", "__table_id", "__tsid"] {
                assert!(
                    scan.projected_schema
                        .fields()
                        .iter()
                        .any(|field| field.name() == column),
                    "{query}: missing {column}: {display}"
                );
            }
        }
        let finals = fused_stages(&plan)
            .into_iter()
            .filter(|fused| fused.reads_aggregate_state())
            .collect::<Vec<_>>();
        assert_eq!(
            if many_is_aggregate { 2 } else { 1 },
            finals.len(),
            "{query}: {display}"
        );
        for final_node in finals {
            let partial = partial_below(final_node)
                .unwrap_or_else(|| panic!("{query}: no Partial: {display}"));
            assert!(
                matches!(&partial.tree().root().expr, NativeExpr::Aggregate { op, .. } if op.stage == AggregateStage::Partial),
                "{query}: {display}"
            );
            assert!(final_node.tree().root().any(&|node| matches!(&node.expr, NativeExpr::Aggregate { op, .. } if op.stage == AggregateStage::Final)), "{query}: {display}");
            assert_eq!(
                Some("some_metric"),
                partial.binding().metric_name.as_deref(),
                "{query}: {display}"
            );
            let [LogicalPlan::TableScan(scan)] = partial.inputs()[..] else {
                panic!("{query}: {display}");
            };
            assert_eq!(
                projected_tags(scan),
                partial
                    .binding()
                    .tags
                    .iter()
                    .map(String::as_str)
                    .collect::<Vec<_>>(),
                "{query}: {display}"
            );
        }
        if !query.starts_with("count(") {
            // A grouping aggregate publishes only its grouping labels, so `max by (job, pod)`
            // leaves `instance` out of the result.
            let output_tags: &[&str] = if many_is_aggregate {
                &["job", "pod", "__name__"]
            } else {
                &["job", "instance", "pod", "__name__"]
            };
            assert_eq!(
                expected_native_column_names(query, output_tags),
                sorted_column_names(&plan),
                "{query}: {display}"
            );
        } else {
            assert_eq!(
                expected_native_column_names(query, &["__name__"]),
                sorted_column_names(&plan),
                "{query}: {display}"
            );
        }
    }
}

/// The projection a proven route's `Partial` may narrow is the scan's own: a table without the
/// verified Narthex rewrite keeps every tag it reads, and a route that proves no series spans
/// regions places no `Partial` on the regions at all - the split, when the shape has one, stays the
/// frontend's.
#[tokio::test]
async fn native_binary_aggregate_projection_keeps_unproven_inputs() {
    for (state, narthex, regional_partial) in [
        (build_dist_query_engine_state(), true, false),
        (
            build_dist_proven_state(COUNT_PROJECTION_PHYSICAL_TABLE_ID).await,
            false,
            true,
        ),
    ] {
        let query = r#"some_metric{job=~"a.*"} * on(job) group_left() max by(job)(some_metric)"#;
        let tags = ["job", "instance", "pod"];
        let plan = build_dist_count_projection_plan(
            query,
            count_projection_metric_provider(&tags, narthex).await,
            &state,
        )
        .await;
        let display = plan.display_indent_schema().to_string();
        assert_eq!(
            regional_partial,
            runs_a_regional_partial(&plan),
            "{query}: a proven route places the Partial on the regions and only a verified Narthex \
             rewrite narrows its scan, while an unproven route keeps no regional Partial: {display}"
        );
        let read = table_scans(&plan)
            .iter()
            .map(|scan| projected_tags(scan, &tags))
            .collect::<Vec<_>>();
        // The unproven Narthex input still reads only the label the aggregate groups by.
        let aggregate = if narthex { vec!["job"] } else { tags.to_vec() };
        assert_eq!(vec![tags.to_vec(), aggregate], read, "{query}: {display}");
    }
    let state = build_dist_proven_state(COUNT_PROJECTION_PHYSICAL_TABLE_ID).await;
    for query in [
        r#"some_metric{job=~"prod.+"} * on(job) group_left() max by(__name__,job)(some_metric)"#,
        r#"some_metric{job=~"prod.+"} * on(job) group_left() topk(1, max by(job)(some_metric))"#,
    ] {
        let plan = build_dist_count_projection_plan(
            query,
            count_projection_metric_provider(&["job", "instance", "pod"], true).await,
            &state,
        )
        .await;
        let display = plan.display_indent_schema().to_string();
        let scans = table_scans(&plan);
        assert_eq!(2, scans.len(), "{query}: {display}");
        assert_eq!(1, scans.iter().filter(|scan| scan.filters.iter().any(|filter| matches!(filter, DfExpr::BinaryExpr(binary) if binary.op == Operator::RegexMatch && binary.left.as_ref() == &col("job")))).count(), "{query}: {display}");
        if query.contains("__name__") {
            assert!(find_final_split(&plan).is_none(), "{query}: {display}");
        }
    }
}

/// A nested match constrains the one side of its own layer only: in `A + (B * C)` the inner `job`
/// matcher reaches `C`'s scan, while `B`'s `instance` matcher, `C`'s own `pod` matcher and the
/// untouched `A` stay on the scans that state them.
#[tokio::test]
async fn native_nested_matches_constrain_only_their_own_one_side() {
    let state = build_dist_proven_state(COUNT_PROJECTION_PHYSICAL_TABLE_ID).await;
    let tags = ["job", "instance", "pod"];
    // Each occurrence states a pattern no other occurrence states; `one_side_of` names the many side
    // of the layer the occurrence is the one side of.
    for (query, occurrences) in [
        (
            r#"some_metric{job=~"a-job.+",instance=~"a-instance.+"} + (some_metric{job=~"b-job.+",instance=~"b-instance.+"} * on(job) group_left() max by(job)(some_metric{pod=~"c-pod.+"}))"#,
            &[
                ("a", &["instance", "job"][..], None),
                ("b", &["instance", "job"][..], None),
                ("c", &["pod"][..], Some("b")),
            ][..],
        ),
        (
            r#"(some_metric{job=~"a-job.+",instance=~"a-instance.+"} * on(job) group_left() max by(job)(some_metric{pod=~"b-pod.+"})) + (some_metric{job=~"c-job.+",instance=~"c-instance.+"} * on(job) group_left() max by(job)(some_metric{pod=~"d-pod.+"}))"#,
            &[
                ("a", &["instance", "job"][..], None),
                ("b", &["pod"][..], Some("a")),
                ("c", &["instance", "job"][..], None),
                ("d", &["pod"][..], Some("c")),
            ][..],
        ),
    ] {
        let plan = build_dist_count_projection_plan(
            query,
            count_projection_metric_provider(&tags, true).await,
            &state,
        )
        .await;
        let display = plan.display_indent_schema().to_string();
        assert!(
            find_fused_series(&plan).is_some(),
            "{query}: the statement stays native: {display}"
        );
        let scans = table_scans(&plan);
        assert_eq!(occurrences.len(), scans.len(), "{query}: {display}");
        // The only scan stating `marker` as a regex matcher on `label`.
        let scan_of = |marker: &str, label: &str| -> usize {
            let mut found = scans
                .iter()
                .enumerate()
                .filter(|(_, scan)| {
                    regex_patterns(&scan.filters, label)
                        .iter()
                        .any(|pattern| pattern.contains(marker))
                })
                .map(|(index, _)| index);
            let Some(index) = found.next() else {
                panic!("{query}: no scan states `{marker}`: {display}");
            };
            assert!(
                found.next().is_none(),
                "{query}: one scan states `{marker}`: {display}"
            );
            index
        };
        for (letter, stated, one_side_of) in occurrences {
            // The first label an occurrence states is never a matching key, so no layer copies it.
            let located_by = stated[0];
            let scan = &scans[scan_of(&format!("{letter}-{located_by}"), located_by)];
            for label in ["job", "instance", "pod"] {
                if stated.contains(&label) {
                    let own = regex_patterns(&scan.filters, label);
                    assert_eq!(
                        1,
                        own.len(),
                        "{query}: `{letter}` states one {label} matcher: {display}"
                    );
                    assert!(
                        own[0].contains(&format!("{letter}-{label}")),
                        "{query}: `{letter}` keeps its own {label} matcher: {display}"
                    );
                } else if label != "job" || one_side_of.is_none() {
                    assert!(
                        regex_patterns(&scan.filters, label).is_empty(),
                        "{query}: `{letter}` carries no {label} matcher it did not state: {display}"
                    );
                }
            }
            if let Some(many) = one_side_of {
                let many_scan = &scans[scan_of(&format!("{many}-instance"), "instance")];
                assert_eq!(
                    regex_patterns(&many_scan.filters, "job"),
                    regex_patterns(&scan.filters, "job"),
                    "{query}: the one side `{letter}` takes `{many}`'s job matcher alone: {display}"
                );
            }
        }
    }
}

#[tokio::test]
async fn native_nested_aggregate_operand_planning_is_bounded() {
    let state = build_dist_proven_state(COUNT_PROJECTION_PHYSICAL_TABLE_ID).await;
    let mut query = "some_metric".to_string();
    for _ in 0..8 {
        query = format!("({query}) + on(job) group_left() max by(job)(some_metric)");
        let _ = take_native_attempts();
        let plan = build_dist_count_projection_plan(
            &query,
            count_projection_metric_provider(&["job", "instance", "pod"], true).await,
            &state,
        )
        .await;
        assert_eq!(
            1,
            take_native_attempts(),
            "{query}: {}",
            plan.display_indent()
        );
        assert!(
            find_final_split(&plan).is_some(),
            "{query}: {}",
            plan.display_indent()
        );
    }
}

/// A label rewrite collects the label set it collapses before the aggregate above answers, so the
/// fold stays complete over the canonical merge and the scan below keeps the rewritten tag.
#[tokio::test]
async fn native_group_projection_requires_the_canonical_merge_for_label_replace() {
    let state = build_dist_proven_state(COUNT_PROJECTION_PHYSICAL_TABLE_ID).await;
    let query = r#"sum(label_replace(some_metric, "tag_0", "x", "tag_0", "(.*)"))"#;
    let plan =
        build_dist_count_projection_plan(query, count_narthex_metric_provider(true).await, &state)
            .await;
    let display = plan.display_indent_schema().to_string();
    let complete = find_fused_series(&plan)
        .unwrap_or_else(|| panic!("`{query}` must keep the native route: {display}"));
    assert!(
        matches!(
            &complete.tree().root().expr,
            NativeExpr::Aggregate { op, .. } if op.stage == AggregateStage::Complete
        ),
        "`{query}` answers complete above the rewrite's boundary: {display}"
    );
    let merge = fused_stages(&plan)
        .into_iter()
        .find(|fused| matches!(fused.tree().root().expr, NativeExpr::Merge { .. }))
        .unwrap_or_else(|| panic!("`{query}` must collect its rewritten label sets: {display}"));
    assert!(
        merge.is_canonical_producer(),
        "`{query}` collects the rewritten label set canonically: {display}"
    );
    let scans = table_scans(&plan);
    assert_eq!(1, scans.len(), "`{query}` keeps its bare scan: {display}");
    assert!(
        scans[0]
            .projected_schema
            .fields()
            .iter()
            .any(|field| field.name() == "tag_0"),
        "`{query}` keeps the tag projection: {display}"
    );
}

/// A direct physical metric table still merges equal label sets, so its count keeps the label
/// source and tags.
#[tokio::test]
async fn native_count_over_physical_metric_table_keeps_label_set_merge() {
    let state = build_dist_proven_state(COUNT_PROJECTION_PHYSICAL_TABLE_ID).await;
    let plan = build_dist_count_projection_plan(
        "count(phy)",
        count_narthex_metric_provider(true).await,
        &state,
    )
    .await;
    let display = plan.display_indent_schema().to_string();
    let partial = find_final_split(&plan)
        .and_then(partial_below)
        .unwrap_or_else(|| panic!("count over the physical table must split: {display}"));
    assert!(
        partial.binding().tags.contains(&"tag_0".to_string()),
        "a physical metric table keeps its tags: {display}"
    );
    let [LogicalPlan::Extension(Extension { node })] = partial.inputs()[..] else {
        panic!("the physical table is read through a source: {display}");
    };
    let source = node
        .as_any()
        .downcast_ref::<RawSeriesSource>()
        .unwrap_or_else(|| panic!("the physical table is read through RawSeriesSource: {display}"));
    assert!(source.merges_label_sets(), "{display}");
}

/// Metric logical scans retain their table-id restriction on the direct fused scan input.
#[tokio::test]
async fn native_fused_metric_engine_table_is_accepted() {
    let native = build_native_fused_plan_with_provider(
        "rate(some_metric[5m])",
        true,
        build_test_table_provider_with_tsid(
            &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
            1,
            1,
        )
        .await,
    )
    .await;
    let legacy = build_native_fused_plan_with_provider(
        "rate(some_metric[5m])",
        false,
        build_test_table_provider_with_tsid(
            &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
            1,
            1,
        )
        .await,
    )
    .await;
    assert!(
        find_fused_series(&native).is_some(),
        "{}",
        native.display_indent()
    );
    assert!(
        legacy
            .display_indent()
            .to_string()
            .contains("PromRangeManipulate")
    );
    let scan = find_metric_physical_scan(&native).expect("fused route keeps physical scan");
    let source_schema = scan.source.schema();
    let projected_names = scan
        .projection
        .as_ref()
        .unwrap()
        .iter()
        .map(|index| source_schema.field(*index).name())
        .collect::<Vec<_>>();
    assert_eq!(
        projected_names
            .iter()
            .filter(|name| name.starts_with("field_"))
            .copied()
            .collect::<Vec<_>>(),
        vec!["field_0"]
    );
    assert!(scan.filters.iter().any(|filter| {
        *filter
            == datafusion::logical_expr::Expr::Column(datafusion_common::Column::new(
                Some(datafusion_common::TableReference::bare("phy")),
                DATA_SCHEMA_TABLE_ID_COLUMN_NAME.to_string(),
            ))
            .eq(datafusion::logical_expr::lit(1024u32))
    }));
    assert!(
        scan.filters
            .iter()
            .any(|filter| format!("{filter:?}").contains("timestamp"))
    );
}

/// Metric fields follow logical metadata order even when physical columns use another order.
#[tokio::test]
async fn native_fused_metric_fields_follow_logical_order() {
    let native = build_native_fused_plan_with_provider(
        "rate(some_metric[5m])",
        true,
        build_test_table_provider_with_tsid_tag_fields_and_field_order(
            &[(
                (DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string()),
                1,
                2,
            )],
            Some(&[1, 0]),
        )
        .await,
    )
    .await;
    assert!(
        find_fused_series(&native).is_some(),
        "{}",
        native.display_indent()
    );
    let scan = find_metric_physical_scan(&native).expect("fused route keeps physical scan");
    let source_schema = scan.source.schema();
    let projected_names = scan
        .projection
        .as_ref()
        .unwrap()
        .iter()
        .map(|index| source_schema.field(*index).name())
        .collect::<Vec<_>>();
    assert_eq!(projected_names[..2], ["field_1", "field_0"]);
    assert!(scan.filters.iter().any(|filter| {
        *filter
            == datafusion::logical_expr::Expr::Column(datafusion_common::Column::new(
                Some(datafusion_common::TableReference::bare("phy")),
                DATA_SCHEMA_TABLE_ID_COLUMN_NAME.to_string(),
            ))
            .eq(datafusion::logical_expr::lit(1024u32))
    }));
}

/// Every raw source or directly bound scan below `plan` names its own metric occurrence.
fn fused_input_metrics(plan: &LogicalPlan) -> Vec<String> {
    fn visit(plan: &LogicalPlan, metrics: &mut Vec<String>) {
        if let LogicalPlan::Extension(Extension { node }) = plan {
            if let Some(source) = node.as_any().downcast_ref::<RawSeriesSource>() {
                if source.bindings().is_empty() {
                    metrics.push(source.metric_name().to_string());
                } else {
                    metrics.extend(source.bindings().iter().map(|(_, name)| name.to_string()));
                }
            } else if let Some(fused) = node.as_any().downcast_ref::<FusedSeries>()
                && let Some(metric) = &fused.binding().metric_name
            {
                // A single-source segment binds its own metric rather than wrapping its scan in
                // RawSeriesSource, even when other segments read different logical tables.
                for _ in fused
                    .children()
                    .iter()
                    .filter(|child| matches!(child, LogicalPlan::TableScan(_)))
                {
                    metrics.push(metric.to_string());
                }
            }
        }
        // Segmented boundaries may add projections above extension nodes.
        for child in plan.inputs() {
            visit(child, metrics);
        }
    }
    let mut metrics = Vec::new();
    visit(plan, &mut metrics);
    metrics
}

/// Two metric logical tables over one physical table are two metrics, one input each, though one
/// selector over either of them is one input and one binding.
///
/// Both logical tables are rewritten to scans of the same physical table, so their scans name the
/// same table and only the id the rewrite restricts to tells them apart: a plan that read the first
/// binding for both inputs would report the first metric's answer twice.
#[tokio::test]
async fn native_fused_metric_engine_selectors_keep_their_own_logical_table() {
    let tables = [
        (DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string()),
        (DEFAULT_SCHEMA_NAME.to_string(), "other_metric".to_string()),
    ];
    let provider = || build_test_table_provider_with_tsid(&tables, 1, 1);
    let single =
        build_native_fused_plan_with_provider("other_metric", true, provider().await).await;
    let fused = find_fused_series(&single).unwrap_or_else(|| panic!("{single}"));
    assert_eq!(Some("other_metric"), fused.binding().metric_name.as_deref());
    for (query, expected_metrics) in [
        (
            "some_metric / other_metric",
            vec!["some_metric", "other_metric"],
        ),
        (
            "some_metric + other_metric + some_metric",
            vec!["some_metric", "other_metric", "some_metric"],
        ),
    ] {
        let native = build_native_fused_plan_with_provider(query, true, provider().await).await;
        assert!(has_pair_node(&native), "{query}: {native}");
        let fused = find_fused_series(&native).unwrap_or_else(|| panic!("{query}: {native}"));
        assert_eq!(None, fused.binding().metric_name, "{query}");
        assert_eq!(
            expected_metrics,
            fused_input_metrics(&native),
            "{query}: {native}"
        );
    }
    let pair =
        build_native_fused_plan_with_provider("some_metric / other_metric", true, provider().await)
            .await;
    assert_eq!(
        vec!["some_metric".to_string(), "other_metric".to_string()],
        fused_input_metrics(&pair),
        "{pair}"
    );
    // Two selectors of one logical table are one metric read twice, so they keep the one binding
    // and the direct scans that name it.
    let repeated =
        build_native_fused_plan_with_provider("some_metric + some_metric", true, provider().await)
            .await;
    let fused = find_fused_series(&repeated).unwrap_or_else(|| panic!("{repeated}"));
    assert_eq!(2, fused.inputs().len(), "{repeated}");
    assert_eq!(
        Some("some_metric"),
        fused.binding().metric_name.as_deref(),
        "{repeated}"
    );
}

/// Two aggregates over two metric logical tables of one physical table are one multi-input
/// evaluation, not an aggregate split: the node folds every input partition in one execution.
#[tokio::test]
async fn native_fused_metric_engine_two_aggregate_pair_is_one_execution() {
    let tables = [
        (DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string()),
        (DEFAULT_SCHEMA_NAME.to_string(), "other_metric".to_string()),
    ];
    let provider = || build_test_table_provider_with_tsid(&tables, 1, 1);
    for (query, tags) in [
        ("sum(some_metric) / sum(other_metric)", vec![]),
        ("sum(sum(some_metric)) / sum(other_metric)", vec![]),
        (
            "sum by (tag_0) (some_metric) / sum by (tag_0) (other_metric)",
            vec!["tag_0"],
        ),
    ] {
        let expression = parser::parse(query).unwrap().to_string();
        // The value is named after the expression, and the rows layout declares the per-row name
        // column last.
        let columns = std::iter::once("timestamp")
            .chain(std::iter::once(expression.as_str()))
            .chain(tags)
            .chain(std::iter::once("__name__"))
            .collect::<Vec<_>>();
        let native = build_native_fused_plan_with_provider(query, true, provider().await).await;
        let fused = find_fused_series(&native)
            .unwrap_or_else(|| panic!("{query}: no fused node: {native}"));
        assert_eq!(
            columns,
            native
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            "{query}: segmented output uses the expression name"
        );
        assert_eq!(2, fused.inputs().len(), "{query}: {native}");
        assert!(
            find_final_split(&native).is_none(),
            "{query}: every input partition folds in one execution: {native}"
        );
        let input_metrics = fused
            .inputs()
            .iter()
            .map(|input| {
                let LogicalPlan::Extension(Extension { node }) = input else {
                    panic!("{query}: expected a segment FusedSeries input, got {input}");
                };
                node.as_any()
                    .downcast_ref::<FusedSeries>()
                    .unwrap_or_else(|| {
                        panic!("{query}: expected a segment FusedSeries, got {input}")
                    })
                    .binding()
                    .metric_name
                    .as_deref()
                    .unwrap_or_else(|| panic!("{query}: segment has no metric binding: {input}"))
                    .to_string()
            })
            .collect::<Vec<_>>();
        assert_eq!(
            vec!["some_metric".to_string(), "other_metric".to_string()],
            input_metrics,
            "{query}: {native}"
        );
    }
}

/// Every statement is offered to the native route once, and a statement the flag leaves alone is
/// offered none.
///
/// The count is what bounds planning: one offer compiles the whole tree below it, so a route that
/// re-offered a subtree for every operator below it would cost the square of the expression's size.
#[tokio::test]
async fn native_offer_is_counted_once_per_statement() {
    let _ = take_native_attempts();
    let plan = build_native_fused_plan("rate(some_metric[5m])", true).await;
    assert!(find_fused_series(&plan).is_some(), "{plan}");
    assert_eq!(
        1,
        take_native_attempts(),
        "the statement is offered exactly once"
    );

    let plan = build_native_fused_plan("rate(some_metric[5m])", false).await;
    assert!(find_fused_series(&plan).is_none(), "{plan}");
    assert_eq!(
        0,
        take_native_attempts(),
        "the flag off offers nothing to the native route"
    );
}

/// Every table scan the plan carries, in the order the plan lists them.
fn table_scans(plan: &LogicalPlan) -> Vec<datafusion::logical_expr::TableScan> {
    fn visit(plan: &LogicalPlan, scans: &mut Vec<datafusion::logical_expr::TableScan>) {
        if let LogicalPlan::TableScan(scan) = plan {
            scans.push(scan.clone());
        }
        for input in plan.inputs() {
            visit(input, scans);
        }
    }

    let mut scans = Vec::new();
    visit(plan, &mut scans);
    scans
}

/// The `name = value` matcher a statement states, as the predicate a scan carries for it: asserting
/// on the predicate says the matcher reached the scan, not that a rendering contains it.
fn tag_is(name: &str, value: &str) -> DfExpr {
    let value = DfExpr::Literal(ScalarValue::Utf8(Some(value.to_string())), None);
    DfExpr::Column(Column::from_name(name)).eq(value)
}

/// The `tag_0 = "x"` matcher the propagation fixtures state.
fn tag_0_is_x() -> DfExpr {
    tag_is("tag_0", "x")
}

/// A statement is offered to the native route once, whatever the depth of the operand below it: the
/// offer compiles the whole tree, so `N` operators under a binary buy one offer.
#[tokio::test]
async fn native_offer_counts_a_propagated_operand_once() {
    // The same match with the operand under it two operators deep and six deep: the four extra
    // operators are that operand's subtree rather than more expressions to offer.
    let shallow = "((some_metric * 2) * 2) / on(tag_0) \
                   some_metric{tag_0=\"x\",__field__=\"field_0\"}";
    let deep = "((((((some_metric * 2) * 2) * 2) * 2) * 2) * 2) / on(tag_0) \
                some_metric{tag_0=\"x\",__field__=\"field_0\"}";
    let mut counts = Vec::new();
    for query in [shallow, deep] {
        let _ = take_native_attempts();
        let plan = build_native_fused_plan(query, true).await;
        // One scan per operand, and the matcher is a filter of the one that states it.
        let scans = table_scans(&plan);
        assert_eq!(
            2,
            scans.len(),
            "`{query}` reads one scan per operand: {}",
            plan.display_indent()
        );
        assert_eq!(
            1,
            scans
                .iter()
                .filter(|scan| scan.filters.contains(&tag_0_is_x()))
                .count(),
            "`{query}`: the stated matcher filters its own scan and no other: {}",
            plan.display_indent()
        );
        counts.push(take_native_attempts());
    }
    // One offer either way: a per-operator re-offer would make the deep answer five rather than one.
    assert_eq!(
        (1, 1),
        (counts[0], counts[1]),
        "a statement is offered once, whatever the depth of the operand below it"
    );
}

/// The same matcher-carrying match, with the operand beside it `depth` operators deep.
fn propagation_query(depth: usize) -> String {
    let operand = (0..depth).fold("some_metric".to_string(), |inner, _| {
        format!("({inner} * 2)")
    });
    format!("{operand} / on(tag_0) some_metric{{tag_0=\"x\",__field__=\"field_0\"}}")
}

/// How a statement of [`propagation_query`] plans: whether a native node answers it, and whether
/// the matcher the statement states became a filter of the scan it binds.
async fn propagation_route(depth: usize) -> (bool, bool) {
    let plan = build_native_fused_plan(&propagation_query(depth), true).await;
    (
        find_fused_series(&plan).is_some(),
        table_scans(&plan)
            .iter()
            .filter(|scan| scan.filters.contains(&tag_0_is_x()))
            .count()
            == 1,
    )
}

/// A chain beside a matcher-carrying operand plans on the stack a query worker has.
///
/// The planner recurses once per operator and charges every level's frame to the stack of the level
/// above it, so a chain of constant multiplications deep enough - eight operators was enough on a
/// two-megabyte thread before the descent grew its own stack - aborted the process rather than
/// answering. nextest's own test thread is not a worker's, so the depths are planned on a thread
/// this test sizes like one.
#[test]
fn a_deep_propagated_operand_plans_within_a_worker_stack() {
    let route = std::thread::Builder::new()
        .name("deep_propagated_operand".to_string())
        .stack_size(2 * 1024 * 1024)
        .spawn(|| {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("a current-thread runtime");
            runtime.block_on(async {
                let shallow = propagation_route(2).await;
                for depth in [8, 10, 12] {
                    assert_eq!(
                        shallow,
                        propagation_route(depth).await,
                        "an operand {depth} operators deep plans as one 2 operators deep does"
                    );
                }
                shallow
            })
        })
        .expect("a thread with a worker's stack")
        .join()
        .expect("operands 2, 8, 10 and 12 operators deep plan on a two-megabyte stack");
    assert_eq!(
        (true, true),
        route,
        "the statement is native and the matcher it states filters the scan it binds"
    );
}

/// A metric table without logical-table metadata is refused, naming the missing scanner.
#[tokio::test]
async fn native_fused_metric_table_without_logical_metadata_is_declined() {
    let table_provider = build_test_table_provider_with_options(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
        1,
        1,
        vec![],
        ConcreteDataType::timestamp_millisecond_datatype(),
        false,
        ConcreteDataType::float64_datatype(),
        METRIC_ENGINE,
    )
    .await;
    assert_eq!(
        "engine_without_raw_series_scanner",
        native_decline_reason("rate(some_metric[5m])", table_provider).await,
        "a metric table with no logical table behind it has no raw series scanner"
    );
}

/// A selector naming a metric-engine physical table runs natively, reading the table through a
/// source that answers each label set once: the logical tables on it key their series by
/// `__table_id` and `__tsid`, which are not labels.
#[tokio::test]
async fn native_physical_metric_table_reads_through_a_label_set_merge() {
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};

    for query in ["phy", "rate(phy[5m])", "sum by (tag_0) (phy)"] {
        let plan = build_native_fused_plan_with_provider(
            query,
            true,
            metric_discovery_provider(&["a", "b"]).await,
        )
        .await;
        assert_eq!(None, take_reported_decline(), "{query}: {plan}");
        assert!(find_fused_series(&plan).is_some(), "{query}: {plan}");
        // Every read of the table, including the partial half of a split aggregate, goes through
        // the merging source: a bare scan would hand the node one stored series per logical table.
        let mut sources = Vec::new();
        plan.apply(|node| {
            if let LogicalPlan::Extension(extension) = node
                && let Some(source) = extension.node.as_any().downcast_ref::<RawSeriesSource>()
            {
                sources.push(source.merges_label_sets());
            }
            if let LogicalPlan::Extension(extension) = node
                && let Some(fused) = extension.node.as_any().downcast_ref::<FusedSeries>()
            {
                assert!(
                    !fused
                        .inputs()
                        .iter()
                        .any(|input| matches!(input, LogicalPlan::TableScan(_))),
                    "{query}: {plan}"
                );
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        assert_eq!(sources, vec![true], "{query}: {plan}");
    }
    // A logical table on the same physical table keeps its own scan: its series are unique per
    // label set already.
    let plan = build_native_fused_plan_with_provider(
        "rate(a[5m])",
        true,
        metric_discovery_provider(&["a", "b"]).await,
    )
    .await;
    assert!(find_metric_physical_scan(&plan).is_some(), "{plan}");
}

/// A file-engine table has no raw-series scanner, so each selector reads it through a
/// `RowSeriesSource`, which sorts the table's rows into series.
///
/// The source reads every tag as text with `NULL` as `''`, as Prometheus labels are, and applies the
/// matchers and the time range to those rows itself: a file-engine scan only prunes with its
/// filters. The time range is also pushed into the scan for that pruning.
#[tokio::test]
async fn native_fused_file_engine_reads_through_a_row_source() {
    let native = build_native_fused_plan_with_provider(
        "rate(some_metric{tag_0=\"a\"}[5m])",
        true,
        build_test_table_provider_with_options(
            &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
            1,
            1,
            vec![],
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
            ConcreteDataType::float64_datatype(),
            FILE_ENGINE,
        )
        .await,
    )
    .await;
    let fused = find_fused_series(&native).expect("a file-engine table runs natively");
    let [LogicalPlan::Extension(source)] = fused.inputs().as_slice() else {
        panic!("expected one row source below the fused node: {native}");
    };
    let source = source
        .node
        .as_any()
        .downcast_ref::<promql::extension_plan::RowSeriesSource>()
        .unwrap_or_else(|| panic!("expected a RowSeriesSource: {native}"));
    let LogicalPlan::Filter(time) = source.input() else {
        panic!("the row source must filter its rows by time: {native}");
    };
    assert!(
        time.predicate.to_string().contains("timestamp <="),
        "{native}"
    );
    let LogicalPlan::Filter(matchers) = time.input.as_ref() else {
        panic!("the row source must filter its rows by the matchers: {native}");
    };
    assert!(
        matchers
            .predicate
            .to_string()
            .contains("tag_0 = Utf8(\"a\")"),
        "{native}"
    );
    let LogicalPlan::Projection(labels) = matchers.input.as_ref() else {
        panic!("the row source must read its tags as label values: {native}");
    };
    assert!(
        labels.expr[0].to_string().starts_with("coalesce("),
        "{}",
        labels.expr[0]
    );
    let LogicalPlan::TableScan(scan) = labels.input.as_ref() else {
        panic!("{native}");
    };
    assert_eq!(scan.filters.len(), 1, "only the time range prunes the scan");
}

/// The cause a declined offer reports.
fn decline_reason(error: &crate::promql::error::Error) -> &str {
    match error {
        crate::promql::error::Error::NativeDeclined { reason, .. } => reason,
        other => panic!("expected a native decline, got {other:?}"),
    }
}

/// The message of the `Plan` error a planning refusal carries.
fn planning_error_message(error: crate::promql::error::Error) -> String {
    match error {
        crate::promql::error::Error::DataFusionPlanning {
            error: datafusion::error::DataFusionError::Plan(message),
            ..
        } => message,
        other => panic!("expected a DataFusion planning error, got {other:?}"),
    }
}

/// The cause the native route refuses `query` with, for a route the query asked for.
///
/// The offer answers a statement or fails with the cause it recorded, so a test holds the route to
/// that cause instead of to a plan some other route would have built.
async fn native_decline_reason(query: &str, table_provider: DfTableSourceProvider) -> String {
    let error = PromPlanner::stmt_to_plan_with_annotations(
        table_provider,
        &build_eval_stmt(query),
        &build_query_engine_state(),
        None,
        true,
    )
    .await
    .expect_err("the native route answered this statement");
    decline_reason(&error).to_string()
}

/// A statement shell no parser builds, standing for an extension this planner does not know.
#[derive(Debug)]
struct ForeignExtension(parser::Expr);

impl promql_parser::parser::ast::ExtensionExpr for ForeignExtension {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn name(&self) -> &str {
        "FOREIGN"
    }

    fn value_type(&self) -> promql_parser::parser::value::ValueType {
        self.0.value_type()
    }

    fn children(&self) -> &[parser::Expr] {
        std::slice::from_ref(&self.0)
    }

    fn with_new_children(
        &self,
        children: Vec<parser::Expr>,
    ) -> Arc<dyn promql_parser::parser::ast::ExtensionExpr> {
        Arc::new(Self(
            children
                .into_iter()
                .next()
                .unwrap_or_else(|| self.0.clone()),
        ))
    }
}

/// A statement shell this planner does not know is refused by name when the route is asked for,
/// and keeps the plan the existing route builds when it is not.
#[tokio::test]
async fn native_fused_refuses_an_unknown_statement_extension() {
    let mut stmt = build_eval_stmt("time()");
    let inner = stmt.expr.clone();
    stmt.expr = parser::Expr::Extension(promql_parser::parser::ast::Extension {
        expr: Arc::new(ForeignExtension(inner)),
    });
    let error = PromPlanner::stmt_to_plan_with_annotations(
        native_mixed_kind_provider().await,
        &stmt,
        &build_query_engine_state(),
        None,
        true,
    )
    .await
    .expect_err("the native route answered an extension it does not know");
    assert_eq!("unsupported_statement_extension", decline_reason(&error));

    let plan = PromPlanner::stmt_to_plan_with_annotations(
        native_mixed_kind_provider().await,
        &stmt,
        &build_query_engine_state(),
        None,
        false,
    )
    .await
    .unwrap();
    assert!(
        matches!(plan, LogicalPlan::EmptyRelation(_)),
        "a route that was never asked for keeps the existing plan: {plan:?}"
    );
}

/// A value field the raw-series readers cannot serve is refused, whatever the shape.
///
/// The route admits two kinds: a `Float64`, which every reader serves, and the canonical native
/// histogram struct, which the ordinary scan reads while the columnar samples - `Float64` only -
/// are skipped for that selection. Everything else - a string, a boolean, a decimal - has no raw
/// representation, including the shapes that publish a `Float64` for a numeric field: `some_metric
/// * 2` casts a string as readily as an integer, and no raw frame can hold the values.
#[tokio::test]
async fn native_fused_unsupported_field_type_is_declined() {
    for (field_type, reason) in [
        // A text column is no value kind of this route's at all, so it is named as such.
        (
            ConcreteDataType::string_datatype(),
            "text_field_is_not_a_table_key",
        ),
        (ConcreteDataType::boolean_datatype(), "mixed_field_kinds"),
        // Arrow's `is_numeric` includes the decimals, so a decimal field only stays out because
        // the route's own numeric set leaves the decimals out; asking Arrow would let it through.
        (
            ConcreteDataType::decimal128_datatype(10, 2),
            "mixed_field_kinds",
        ),
    ] {
        for query in [
            "some_metric",
            // The scalar operand has no raw kind at all, so the pair is refused before the kinds
            // are compared.
            "some_metric * 2",
            "sum(some_metric)",
            "min(some_metric)",
            "rate(some_metric[5m])",
        ] {
            assert_eq!(
                reason,
                native_decline_reason(
                    query,
                    build_test_table_provider_with_field_type(field_type.clone()).await
                )
                .await,
                "{field_type} has no raw series representation: {query}"
            );
        }
    }
}

/// The `Float64` field every raw reader serves is admitted whichever shape reads it.
#[tokio::test]
async fn native_fused_float64_field_is_accepted() {
    let plan = build_native_fused_plan_with_provider(
        "some_metric",
        true,
        build_test_table_provider_with_field_type(ConcreteDataType::float64_datatype()).await,
    )
    .await;

    assert!(
        find_fused_series(&plan).is_some(),
        "a `Float64` field must still fold: {}",
        plan.display_indent()
    );
}

/// `rate` and `increase` over a table carrying the OTLP temporality marker run natively, also
/// through a subquery: the window picks the delta math per series from the labels that reach it,
/// as the existing planner does.
#[tokio::test]
async fn native_fused_delta_temporality_rates_run_natively() {
    for query in [
        "rate(some_metric[5m])",
        "increase(some_metric[5m])",
        "abs(rate(some_metric[5m]))",
        "(rate(some_metric[5m]))",
        "sum(rate(some_metric[5m]))",
        "sum(increase(some_metric[5m]))",
        "max_over_time(rate(some_metric[5m])[10m:1m])",
        "rate((some_metric)[5m:1m])",
        "increase(some_metric[5m:1m])",
    ] {
        let plan = build_native_fused_plan_with_provider(
            query,
            true,
            native_engine_temporality_marker_provider().await,
        )
        .await;
        assert!(
            find_fused_series(&plan).is_some(),
            "`{query}`: {}",
            plan.display_indent()
        );
        assert_eq!(take_reported_decline(), None, "`{query}`");
    }
}

/// `rate` and `increase` over native histograms marked as delta temporality run natively.
///
/// The existing plan picks the delta math only for float samples and rates a native histogram as a
/// counter whatever its marker says, so a native histogram window ignores the marker too, even
/// through a subquery.
#[tokio::test]
async fn native_fused_delta_temporality_histogram_rates_run_natively() {
    for query in [
        "rate(some_metric[5m])",
        "increase(some_metric[5m])",
        "histogram_count(rate(some_metric[5m]))",
        "sum(rate(some_metric[5m]))",
        "rate((some_metric)[5m:1m])",
    ] {
        let plan = build_native_fused_plan_with_provider(
            query,
            true,
            build_test_native_histogram_table_provider_with_marker("some_metric", true).await,
        )
        .await;
        assert!(
            find_fused_series(&plan).is_some(),
            "`{query}`: {}",
            plan.display_indent()
        );
        assert_eq!(take_reported_decline(), None, "`{query}`");
    }
}

/// A marker on an unrelated selector must not prevent a native binary.
#[tokio::test]
async fn native_fused_delta_temporality_is_selector_scoped() {
    for query in [
        "rate(unmarked_metric[5m]) / on(tag_0) some_metric",
        "rate(unmarked_metric[5m]) / on(tag_0) clamp(some_metric, 0, 1)",
    ] {
        let plan = build_native_fused_plan_with_provider(
            query,
            true,
            native_engine_temporality_marker_provider().await,
        )
        .await;
        let display = plan.display_indent().to_string();
        let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("{query}: {display}"));
        assert_eq!(2, fused.children().len(), "{query}: {display}");
        assert!(
            matches!(fused.tree().root().expr, NativeExpr::Binary { .. }),
            "{query}: {display}"
        );
        assert!(!display.contains("Join:"), "{query}: {display}");
    }
}

/// The marker alone does not decline a query: only `rate`/`increase` are refused.
#[tokio::test]
async fn native_fused_delta_temporality_non_counter_math_still_folds() {
    for query in ["some_metric", "abs(some_metric)"] {
        let plan = build_native_fused_plan_with_provider(
            query,
            true,
            native_engine_temporality_marker_provider().await,
        )
        .await;
        assert!(
            find_fused_series(&plan).is_some(),
            "`{query}` needs no per-series delta math and must still fold: {}",
            plan.display_indent()
        );
    }
}

/// A whole-vector operation reaches the native route like any other call the compiler folds.
///
/// `sort` and `absent` read across a vector rather than one series at a time, which is why an
/// earlier version of this route refused them by name. The refusal was a second capability list
/// beside the compiler's, and it disagreed with it: these calls compile, so the list was the only
/// thing turning them away.
#[tokio::test]
async fn native_fused_whole_vector_operations_are_admitted() {
    for query in ["sort(some_metric)", "absent(some_metric)"] {
        let native = build_native_fused_plan(query, true).await;
        assert!(
            find_fused_series(&native).is_some(),
            "`{query}` compiles, so the native route plans it: {native:?}"
        );
    }
}

#[tokio::test]
async fn native_fused_deeper_than_64_is_not_a_legacy_join() {
    let schema = Arc::new(datatypes::series::samples::SeriesSchema {
        fields: Arc::from([datatypes::series::samples::FieldSpec { name: "v0".into() }]),
        eval_grid: None,
    });
    // Scalar broadcasts stay distinct Binary nodes rather than folding into one math map.
    let query = format!("clamp(some_metric{} , 0, 1000)", " + 1".repeat(80));
    let compiled = crate::promql::native_compile::compile_selectors(
        &build_eval_stmt(&query),
        &|_| Ok(Arc::clone(&schema)),
        SeriesOrdering::KeyThenTime,
        Some(FieldKind::Float),
    )
    .expect("a tree deeper than 64 compiles");
    fn depth(node: &NativeNode) -> usize {
        1 + match &node.expr {
            NativeExpr::Input(_) | NativeExpr::Scalar(_) => 0,
            NativeExpr::Map { input, .. } | NativeExpr::Instant { input, .. } => depth(input),
            NativeExpr::Binary { left, right, .. } => depth(left).max(depth(right)),
            other => panic!("unexpected node: {other:?}"),
        }
    }
    assert!(depth(compiled.tree.root()) > 64);
    let plan = build_native_fused_plan(&query, true).await;
    let display = plan.display_indent().to_string();
    let fused = find_fused_series(&plan).expect("deep tree uses the native route");
    assert!(depth(fused.tree().root()) > 64, "{display}");
    assert!(!display.contains("Join:"), "{display}");
}

async fn native_mixed_kind_provider() -> DfTableSourceProvider {
    let catalog = MemoryCatalogManager::with_default_setup();
    for table in [
        operator_metric_table_with_engine(
            "hist",
            10_101,
            "a",
            None,
            DirectOrValue::NativeHistogram(direct_or_histogram()),
            MITO_ENGINE,
        ),
        operator_metric_table_with_engine(
            "other_hist",
            10_102,
            "a",
            None,
            DirectOrValue::NativeHistogram(direct_or_histogram()),
            MITO_ENGINE,
        ),
        operator_metric_table_with_engine(
            "floats",
            10_103,
            "a",
            None,
            DirectOrValue::Float64(2.0),
            MITO_ENGINE,
        ),
    ] {
        let info = table.table_info();
        catalog
            .register_table_sync(RegisterTableRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: info.name.clone(),
                table_id: info.ident.table_id,
                table,
            })
            .unwrap();
    }
    DfTableSourceProvider::new(
        catalog,
        false,
        QueryContext::arc(),
        DummyDecoder::arc(),
        false,
    )
}

/// Two operands whose many side carries a label the one side does not: `hist_extra` has `extra`,
/// `floats_plain` only `host`.
async fn native_include_tag_provider() -> DfTableSourceProvider {
    let catalog = MemoryCatalogManager::with_default_setup();
    for table in [
        operator_metric_table_with_tags(
            "hist_extra",
            10_203,
            &[("job", "a"), ("extra", "e")],
            DirectOrValue::NativeHistogram(direct_or_histogram()),
            MITO_ENGINE,
        ),
        operator_metric_table_with_tags(
            "floats_plain",
            10_204,
            &[("host", "h")],
            DirectOrValue::Float64(2.0),
            MITO_ENGINE,
        ),
    ] {
        let info = table.table_info();
        catalog
            .register_table_sync(RegisterTableRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: info.name.clone(),
                table_id: info.ident.table_id,
                table,
            })
            .unwrap();
    }
    DfTableSourceProvider::new(
        catalog,
        false,
        QueryContext::arc(),
        DummyDecoder::arc(),
        false,
    )
}

/// Two operands whose label schemas differ: `hist` carries `job`, `floats` only `host`.
async fn native_disjoint_tag_provider() -> DfTableSourceProvider {
    let catalog = MemoryCatalogManager::with_default_setup();
    for table in [
        operator_metric_table_with_tags(
            "hist",
            10_201,
            &[("job", "a")],
            DirectOrValue::NativeHistogram(direct_or_histogram()),
            MITO_ENGINE,
        ),
        operator_metric_table_with_tags(
            "floats",
            10_202,
            &[("host", "h")],
            DirectOrValue::Float64(2.0),
            MITO_ENGINE,
        ),
    ] {
        let info = table.table_info();
        catalog
            .register_table_sync(RegisterTableRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: info.name.clone(),
                table_id: info.ident.table_id,
                table,
            })
            .unwrap();
    }
    DfTableSourceProvider::new(
        catalog,
        false,
        QueryContext::arc(),
        DummyDecoder::arc(),
        false,
    )
}

/// A histogram and a float selector pair as two evaluated frames, and the declared value column
/// follows the output kind: `histogram * float` and `histogram / float` answer histograms, while
/// unsupported histogram arithmetic still runs the native matcher and declares an empty float.
#[tokio::test]
async fn native_fused_composes_independent_histogram_binary_frames() {
    // `(query, fills_left, fills_right, histogram)`.
    for (query, fills_left, fills_right, histogram) in [
        ("hist * on(tag_0) floats", false, false, true),
        ("floats * on(tag_0) hist", false, false, true),
        ("hist / on(tag_0) floats", false, false, true),
        ("clamp(floats, 1, 2) * on(tag_0) hist", false, false, true),
        ("clamp(floats, 1, 2) + on(tag_0) hist", false, false, false),
        ("hist + on(tag_0) clamp(floats, 1, 2)", false, false, false),
        // A filled right side is a float meeting a histogram here, and `histogram * float` answers a
        // histogram: the same column carries the matched rows and the filled ones.
        ("hist * on(tag_0) fill_right(0) floats", false, true, true),
    ] {
        let plan =
            build_native_fused_plan_with_provider(query, true, native_mixed_kind_provider().await)
                .await;
        let display = plan.display_indent().to_string();
        let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("{query}: {display}"));
        let NativeExpr::Binary {
            left,
            right,
            matching,
        } = &fused.tree().root().expr
        else {
            panic!("expected Binary for {query}: {display}");
        };
        assert!(
            matches!(left.expr, NativeExpr::Input(_)) && matches!(right.expr, NativeExpr::Input(_)),
            "{query}: {display}"
        );
        assert_eq!(
            (fills_left, fills_right),
            (matching.fill.lhs.is_some(), matching.fill.rhs.is_some()),
            "{query}: {display}"
        );
        assert_eq!(2, fused.children().len(), "{query}: {display}");
        for child in fused.children() {
            let frame = find_fused_series(child)
                .unwrap_or_else(|| panic!("missing operand frame: {display}"));
            assert_eq!(
                promql::extension_plan::FusedOutputFormat::SeriesFrame,
                frame.format(),
                "{query}: {display}"
            );
        }
        assert!(!display.contains("Join:"), "{query}: {display}");
        let expected = if histogram {
            native_histogram_value_type().as_arrow_type()
        } else {
            ArrowDataType::Float64
        };
        let expression = parser::parse(query).unwrap().to_string();
        let field = plan
            .schema()
            .field_with_unqualified_name(&expression)
            .unwrap_or_else(|_| panic!("`{query}` names its value after the statement: {display}"));
        assert_eq!(&expected, field.data_type(), "{query}: {display}");
        assert_eq!(
            expected_native_column_names(query, &["tag_0", "__name__"]),
            sorted_column_names(&plan),
            "{query}: {display}"
        );
    }
}

/// A pair of two histogram metrics runs in one native node over both sources.
///
/// `histogram - histogram` and a filled `*` answer histograms; an unfilled `histogram * histogram`
/// answers nothing, which keeps the legacy float layout.
#[tokio::test]
async fn a_pair_of_histogram_metrics_runs_natively() {
    for (query, fills_left, fills_right, histogram) in [
        ("hist - on(tag_0) other_hist", false, false, true),
        ("hist * on(tag_0) other_hist", false, false, false),
        ("hist * on(tag_0) fill(0) other_hist", true, true, true),
        (
            "hist * on(tag_0) fill_left(0) other_hist",
            true,
            false,
            true,
        ),
    ] {
        let plan =
            build_native_fused_plan_with_provider(query, true, native_mixed_kind_provider().await)
                .await;
        let display = plan.display_indent().to_string();
        assert_eq!(None, take_reported_decline(), "{query}: {display}");
        let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("{query}: {display}"));
        let NativeExpr::Binary {
            left,
            right,
            matching,
        } = &fused.tree().root().expr
        else {
            panic!("expected Binary for {query}: {display}");
        };
        assert_eq!(
            (fills_left, fills_right),
            (matching.fill.lhs.is_some(), matching.fill.rhs.is_some()),
            "{query}: {display}"
        );
        assert!(!display.contains("Join:"), "{display}");
        // The composed route also roots a Binary, but over bare `Input`s reading one evaluated
        // frame per operand; this route selects each operand itself, straight from its raw source.
        for side in [left, right] {
            assert!(
                matches!(&side.expr, NativeExpr::Instant { input, .. }
                    if matches!(input.expr, NativeExpr::Input(_))),
                "{query}: {display}"
            );
        }
        assert_eq!(2, fused.inputs().len(), "{query}: {display}");
        for input in fused.inputs() {
            assert!(
                matches!(input, LogicalPlan::Extension(extension)
                    if extension.node.as_any().is::<RawSeriesSource>()),
                "{query}: {display}"
            );
        }
        let expression = parser::parse(query).unwrap().to_string();
        let fields = plan.schema().fields();
        let field = fields
            .iter()
            .find(|field| field.name() == &expression)
            .unwrap_or_else(|| panic!("`{query}` names its value after the statement: {display}"));
        let expected = if histogram {
            native_histogram_value_type().as_arrow_type()
        } else {
            ArrowDataType::Float64
        };
        assert_eq!(field.data_type(), &expected, "{query}: {display}");
        assert_eq!(
            expected_native_column_names(query, &["tag_0", "__name__"]),
            sorted_column_names(&plan),
            "{display}"
        );
    }
}

/// Fill modifiers are part of the composed binary's matching, decided by the output kind they imply.
#[tokio::test]
async fn native_composed_binary_admits_fill() {
    // A filled left side meets the right side alone, and `float * float` is a float: with a
    // histogram on the right, one column would have to carry a histogram row and a float row. The
    // kind walk refuses that shape, so the route refuses the statement - the two refusals are the
    // type's, not a whitelist's.
    for query in [
        "hist * on(tag_0) fill_left(0) floats",
        "hist * on(tag_0) fill(0) floats",
    ] {
        assert_eq!(
            "no_output_kind_for_the_pair",
            native_decline_reason(query, native_mixed_kind_provider().await).await,
            "{query}: no single column carries a histogram row and a float row"
        );
    }

    // Whole-native fill is unaffected: one node over one table's two selectors.
    let plan = build_native_fused_plan_with_provider(
        "floats + on(tag_0) fill(0) floats",
        true,
        native_mixed_kind_provider().await,
    )
    .await;
    let display = plan.display_indent().to_string();
    let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("{display}"));
    assert!(
        matches!(fused.tree().root().expr, NativeExpr::Binary { .. }),
        "{display}"
    );
    assert!(!display.contains("Join:"), "{display}");
}

/// A composed binary reports the labels a grouped match produces, not a one-to-one narrowing.
///
/// The composed route hands `fused_root_schema` the two operands' own tag sets, in the order their
/// inputs are bound, and the walk over the tree derives the result labels from them. `group_left`
/// keeps the many side's labels as they are, `group_right` keeps the right side's, and each copies
/// the labels its modifier names from the one side; only a one-to-one match narrows them by `on` or
/// `ignoring`. The legacy plan is the reference for each: it projects the many side's label columns
/// (`hist.*` for `group_left`, `floats.*` for `group_right`) and no label column at all for the
/// one-to-one pair.
#[tokio::test]
async fn native_composed_binary_grouped_cardinality_keeps_many_side_labels() {
    for (query, many_to_one, many_side) in [
        ("hist * ignoring(tag_0) group_left floats", true, "hist"),
        ("hist * ignoring(tag_0) group_right floats", false, "floats"),
    ] {
        let plan =
            build_native_fused_plan_with_provider(query, true, native_mixed_kind_provider().await)
                .await;
        let display = plan.display_indent().to_string();
        let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("{query}: {display}"));
        let NativeExpr::Binary { matching, .. } = &fused.tree().root().expr else {
            panic!("expected composed Binary for {query}: {display}");
        };
        if many_to_one {
            assert!(
                matches!(matching.cardinality, Cardinality::ManyToOne(_)),
                "{query}: {display}"
            );
        } else {
            assert!(
                matches!(matching.cardinality, Cardinality::OneToMany(_)),
                "{query}: {display}"
            );
        }
        assert_eq!(2, fused.children().len(), "{query}: {display}");
        // The many side keeps `tag_0` even though the pair ignores it: a grouping result holds one
        // series per series of that side, so the label is not narrowed away.
        assert_eq!(
            expected_native_column_names(query, &["tag_0", "__name__"]),
            sorted_column_names(&plan),
            "{query}: {display}"
        );
        assert!(!display.contains("Join:"), "{query}: {display}");

        let legacy = PromPlanner::stmt_to_plan_with_annotations(
            native_mixed_kind_provider().await,
            &build_eval_stmt(query),
            &build_query_engine_state(),
            None,
            false,
        )
        .await
        .unwrap();
        let legacy_display = legacy.display_indent().to_string();
        let legacy_columns = legacy
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect::<Vec<_>>();
        assert!(
            legacy_columns.iter().any(|name| name == "tag_0"),
            "{query}: the legacy plan reports the many side's label: {legacy_display}"
        );
        assert!(
            legacy_display.contains(&format!("{many_side}.tag_0")),
            "{query}: and it is the many side's: {legacy_display}"
        );
    }

    // The same pair without a grouping modifier is one-to-one: the labels both sides match on are
    // the only ones the result keeps, so `tag_0` is narrowed away here - and only here.
    let plan = build_native_fused_plan_with_provider(
        "hist * ignoring(tag_0) floats",
        true,
        native_mixed_kind_provider().await,
    )
    .await;
    let display = plan.display_indent().to_string();
    let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("{display}"));
    let NativeExpr::Binary { matching, .. } = &fused.tree().root().expr else {
        panic!("expected composed Binary: {display}");
    };
    assert!(
        matches!(matching.cardinality, Cardinality::OneToOne),
        "{display}"
    );
    assert_eq!(
        expected_native_column_names("hist * ignoring(tag_0) floats", &["__name__"]),
        sorted_column_names(&plan),
        "{display}"
    );
    let legacy = PromPlanner::stmt_to_plan_with_annotations(
        native_mixed_kind_provider().await,
        &build_eval_stmt("hist * ignoring(tag_0) floats"),
        &build_query_engine_state(),
        None,
        false,
    )
    .await
    .unwrap();
    let legacy_display = legacy.display_indent().to_string();
    assert!(
        !legacy
            .schema()
            .fields()
            .iter()
            .any(|field| field.name() == "tag_0"),
        "the legacy one-to-one plan narrows the label away too: {legacy_display}"
    );
}

/// A filled step carries the one side's matching labels, `group_right` included.
///
/// The kernel files a fill row at the label set of the series it has: the many side keeps all of
/// its labels, the one side only its matching ones plus the group labels the modifier names
/// (`vector_match::binary_field`, which trades the two fills under `group_right`, whose one side is
/// the left). `hist` carries `job` and `floats` only `host`, so
/// `hist * on(job) group_right fill_right(0) floats` answers a filled step labelled `job` although
/// the many side never carries it: the declared columns must name it. The rows themselves are
/// pinned by `native_promql_composed_grouped_and_multi_selector_operands`, which runs the same
/// match over a real instance - a composed frame cannot be executed over the in-memory scans here.
#[tokio::test]
async fn native_composed_binary_filled_one_side_carries_its_matching_labels() {
    let plan = build_native_fused_plan_with_provider(
        "hist * on(job) group_right fill_right(0) floats",
        true,
        native_disjoint_tag_provider().await,
    )
    .await;
    let display = plan.display_indent().to_string();
    let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("{display}"));
    let NativeExpr::Binary { matching, .. } = &fused.tree().root().expr else {
        panic!("expected composed Binary: {display}");
    };
    // `group_right` puts the one side on the left, and the fill written on the right is the one
    // that answers a missing many-side sample.
    assert!(
        matches!(matching.cardinality, Cardinality::OneToMany(_)),
        "{display}"
    );
    assert!(
        matching.fill.lhs.is_none() && matching.fill.rhs.is_some(),
        "{display}"
    );
    assert!(!display.contains("Join:"), "{display}");
    // The many side's `host` comes with the pairing and the one side's `job` with the filled step.
    assert_eq!(
        expected_native_column_names(
            "hist * on(job) group_right fill_right(0) floats",
            &["host", "job", "__name__"]
        ),
        sorted_column_names(&plan),
        "{display}"
    );
}

/// A grouped `include` label is declared only when a result row can carry it.
///
/// `result_metric` removes an include label from the many side's labels unless the one side has it,
/// so a paired row and a row filed from a one-side series take it from the one series. A row filed
/// from a many-side series takes it from that series' match key, which holds it only when the
/// matching keeps it there. `extra` is on the many side alone and `on(job)` keeps it out of the key,
/// so no row carries it and the declared columns must not name it; `ignoring(host)` leaves it in the
/// key, so a fill synthesizes it from there and it stays.
#[tokio::test]
async fn native_composed_binary_declares_only_include_labels_a_row_can_carry() {
    use datatypes::series::samples::{FieldSpec, Samples, Series, SeriesFields};
    use datatypes::series::time::{EvalGrid, GridRange, GridSpec, TimeAxis};
    use datatypes::series::{Label, SeriesLabels};

    // The grid the operands the kernel is asked to match are laid on.
    let grid = Arc::new(EvalGrid::try_new(GridSpec::try_new(0, 1_000, 4).unwrap()).unwrap());
    let schema = Arc::new(datatypes::series::samples::SeriesSchema {
        fields: vec![FieldSpec {
            name: "field_0".into(),
        }]
        .into(),
        eval_grid: Some(Arc::clone(&grid)),
    });
    // A dense one-field operand of the label set `labels`.
    let operand = |labels: &[(&str, &str)]| {
        let metric = SeriesLabels::try_new(
            None,
            labels
                .iter()
                .map(|(name, value)| Label {
                    name: (*name).into(),
                    value: (*value).into(),
                })
                .collect(),
        )
        .unwrap();
        Series::try_new(
            &schema,
            metric,
            TimeAxis::Grid(GridRange::try_new(Arc::clone(&grid), 0, 4).unwrap()),
            SeriesFields::one(Samples::from_float(Float64Array::from(vec![Some(1.0); 4]))),
        )
        .unwrap()
    };
    let mut filed = 0;
    for (query, left, right, declared, carried) in [
        // `group_left(extra)` makes the left side the many one, and `extra` never reaches a row: the
        // one side does not carry it and `on(job)` keeps it out of the key a fill reads.
        (
            "hist_extra * on(job) group_left(extra) floats_plain",
            &[("job", "a"), ("extra", "e")][..],
            &[("host", "h")][..],
            &["job"][..],
            &[][..],
        ),
        (
            "hist_extra * on(job) group_left(extra) fill_right(0) floats_plain",
            &[("job", "a"), ("extra", "e")][..],
            &[("host", "h")][..],
            &["job"][..],
            &["job"][..],
        ),
        // The matching keeps `extra` in the key, so the fill that files many-side rows synthesizes
        // it from there and the label stays declared.
        (
            "hist_extra * ignoring(host) group_left(extra) fill_right(0) floats_plain",
            &[("job", "a"), ("extra", "e")][..],
            &[("host", "h")][..],
            &["extra", "job"][..],
            &["extra", "job"][..],
        ),
        // Mirrored: `group_right(extra)` makes the right side the many one.
        (
            "floats_plain * on(job) group_right(extra) hist_extra",
            &[("host", "h")][..],
            &[("job", "a"), ("extra", "e")][..],
            &["job"][..],
            &[][..],
        ),
        (
            "floats_plain * on(job) group_right(extra) fill_left(0) hist_extra",
            &[("host", "h")][..],
            &[("job", "a"), ("extra", "e")][..],
            &["job"][..],
            &["job"][..],
        ),
        (
            "floats_plain * ignoring(host) group_right(extra) fill_left(0) hist_extra",
            &[("host", "h")][..],
            &[("job", "a"), ("extra", "e")][..],
            &["extra", "job"][..],
            &["extra", "job"][..],
        ),
    ] {
        let plan =
            build_native_fused_plan_with_provider(query, true, native_include_tag_provider().await)
                .await;
        let display = plan.display_indent().to_string();
        let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("{query}: {display}"));
        let NativeExpr::Binary { matching, .. } = &fused.tree().root().expr else {
            panic!("expected composed Binary for {query}: {display}");
        };
        // The declared columns: the value and time columns plus the labels the walk names. The
        // per-row name column is declared on top of them, which
        // `native_rows_declare_the_name_of_each_row` pins.
        let expression = parser::parse(query).unwrap().to_string();
        let mut columns = sorted_column_names(&plan);
        columns.retain(|column| {
            column != &expression && column != "timestamp" && column != "__name__"
        });
        assert_eq!(
            declared
                .iter()
                .map(|tag| tag.to_string())
                .collect::<Vec<_>>(),
            columns,
            "{query}: {display}"
        );
        // What the kernel files for the same matching: the labels the fused node carries.
        let rows = promql::vector_match::binary_vectors(
            matching,
            &schema,
            &[operand(left)],
            &schema,
            &[operand(right)],
        )
        .unwrap_or_else(|error| panic!("{query}: {error}"));
        let mut collected = rows
            .iter()
            .flat_map(|series| series.metric.tags().iter().map(|tag| tag.name.to_string()))
            .collect::<Vec<_>>();
        collected.sort();
        collected.dedup();
        assert_eq!(
            carried
                .iter()
                .map(|tag| tag.to_string())
                .collect::<Vec<_>>(),
            collected,
            "{query}: {display}"
        );
        // The declared columns hold every label the rows carry.
        for label in &collected {
            assert!(
                columns.contains(label),
                "{query}: `{label}` is carried but not declared: {display}"
            );
        }
        filed += rows.len();
    }
    assert!(filed > 0, "the filled cases file rows to compare");
}

/// Composition decides by what the kernels and the column can answer, not by operand shape.
///
/// An operand with more than one selector, an operand that ranks one and an operand that folds one
/// each compile and evaluate on their own, so the pair composes. A `quantile` is such an operand now
/// that the runtime folds it: the fold runs inside the operand's own frame, over the series the
/// statement's sources answer, and the pair above it matches the two frames.
#[tokio::test]
async fn native_composed_binary_admits_complex_operands() {
    for (query, operand_inputs) in [
        ("hist * on(tag_0) (floats + on(tag_0) floats)", 2),
        ("hist * on(tag_0) topk(1, floats)", 1),
        ("hist * on(tag_0) quantile(0.5, floats)", 1),
        ("hist * on(tag_0) sum by (tag_0) (quantile(0.5, floats))", 1),
    ] {
        let plan =
            build_native_fused_plan_with_provider(query, true, native_mixed_kind_provider().await)
                .await;
        let display = plan.display_indent().to_string();
        let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("{query}: {display}"));
        let NativeExpr::Binary { left, right, .. } = &fused.tree().root().expr else {
            panic!("expected composed Binary for {query}: {display}");
        };
        assert!(
            matches!(left.expr, NativeExpr::Input(_)) && matches!(right.expr, NativeExpr::Input(_)),
            "{query}: {display}"
        );
        assert_eq!(2, fused.children().len(), "{query}: {display}");
        let operand = find_fused_series(&fused.children()[1])
            .unwrap_or_else(|| panic!("missing operand frame: {display}"));
        assert_eq!(
            promql::extension_plan::FusedOutputFormat::SeriesFrame,
            operand.format(),
            "{query}: {display}"
        );
        assert_eq!(operand_inputs, operand.inputs().len(), "{query}: {display}");
        assert!(!display.contains("Join:"), "{query}: {display}");
    }

    // An operand that folds a histogram column runs natively too, even when the pair itself answers
    // nothing: `histogram * histogram` is not an error in Prometheus. The operator is restricted
    // to `+` and `-`, and any other one removes the element and files an info annotation
    // (`vector_match::unsupported_histogram_arithmetic`), which is what the native matcher answers
    // for this pair. So the pair is admitted exactly like the ones above, with one difference the
    // column has to carry: no sample can come out of it, and admission keeps the legacy float
    // layout for that empty answer - "With no possible samples, retain the legacy float layout for
    // an empty result" (`native::plan::binary_output_field_kind`, whose
    // `(Histogram, Mul, Histogram)` case `native/plan/tests.rs` pins). Nothing falls back, so the
    // statement is not compared against the existing plan.
    let fused_query = "hist * on(tag_0) sum by (tag_0) (hist)";
    let plan = build_native_fused_plan_with_provider(
        fused_query,
        true,
        native_mixed_kind_provider().await,
    )
    .await;
    let display = plan.display_indent().to_string();
    let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("{fused_query}: {display}"));
    assert!(
        matches!(fused.tree().root().expr, NativeExpr::Binary { .. }),
        "{fused_query}: the statement root is the pairing: {display}"
    );
    assert!(!display.contains("Join:"), "{fused_query}: {display}");
    // Both operands answer histograms - `hist` is one and `sum` folds one - so a float column here
    // is the empty layout itself rather than a float sample: a pair that answered a histogram would
    // declare the histogram struct instead.
    assert_eq!(
        &ArrowDataType::Float64,
        native_value_field(fused, fused_query).data_type(),
        "{fused_query}: the empty answer keeps the legacy float layout: {display}"
    );

    // A fold above a fold runs natively too: the split declines `sum(sum(hist))`, so the tree is
    // segmented and the outer fold runs once over the inner one's frames.
    let segmented_query = "hist * on(tag_0) sum by (tag_0) (sum(hist))";
    let plan = build_native_fused_plan_with_provider(
        segmented_query,
        true,
        native_mixed_kind_provider().await,
    )
    .await;
    let display = plan.display_indent().to_string();
    let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("{segmented_query}: {display}"));
    assert!(
        matches!(fused.tree().root().expr, NativeExpr::Binary { .. }),
        "{segmented_query}: the statement root is the pairing: {display}"
    );
    assert!(!display.contains("Join:"), "{segmented_query}: {display}");
}

/// A composed binary that meets a shape its kernels refuse is refused with that cause.
///
/// Admission is the composition's own: an operand the native compiler cannot bind, a value that is
/// not a frame, nor a scalar it can bind, or a pair whose output column cannot carry both
/// operands' kinds, declines here with that cause rather than planning the statement another way.
#[tokio::test]
async fn native_composed_binary_declines_with_its_cause() {
    for query in [
        // A scalar that reads data is a tree over a scan, not a value bound on the statement's grid.
        "(hist * on(tag_0) floats) / scalar(sum(floats))",
        "(hist * on(tag_0) floats) * scalar(floats)",
        // A comparison between a histogram and a float is not a refusal: its two sides pair no
        // sample, so the column is the empty float layout and the statement composes.
        // `native_fused_mixed_comparison_answers_the_empty_float_layout` states that shape, and
        // `native_promql_kind_rules_match_legacy` (tests-integration) holds both routes' rows to
        // the same empty answer.
    ] {
        assert_eq!(
            "scalar_operand_has_no_kernel",
            native_decline_reason(query, native_mixed_kind_provider().await).await,
            "`{query}`: the scalar operand reads data rather than answering one value"
        );
    }
}

/// A ranking hands on the samples it ranked, so `topk` over a histogram metric stays a histogram.
///
/// The constant-`k` ranking is a whole-vector node, and the walk that names a statement's output
/// column answered nothing for it - which kept every statement whose sources carry native histograms
/// on the existing plan, since a column the walk cannot name is not a float by default. Naming it
/// admits the statement and keeps the histogram column it read.
///
/// What the answer is worth is checked row for row against the existing plan in
/// `native_promql_kind_rules_match_legacy` (tests-integration), which runs both routes over one
/// fixture: this harness's in-memory scan is not a region scan, so a region-backed native plan
/// cannot execute here.
#[tokio::test]
async fn native_fused_topk_over_a_histogram_keeps_its_histogram_column() {
    let query = "topk(1, hist)";
    let native =
        build_native_fused_plan_with_provider(query, true, native_mixed_kind_provider().await)
            .await;
    let display = native.display_indent().to_string();
    let fused = find_fused_series(&native)
        .unwrap_or_else(|| panic!("`{query}` must run natively: {display}"));
    assert!(
        matches!(
            fused.tree().root().expr,
            NativeExpr::Vector {
                op: BoundVectorOp::TopK { .. },
                ..
            }
        ),
        "`{query}` binds the ranking: {display}"
    );
    // The ranking keeps the kind it read, so the statement declares a histogram column rather than
    // the float layout an answer that can emit no sample keeps.
    assert_eq!(
        &native_histogram_value_type().as_arrow_type(),
        native_value_field(fused, query).data_type(),
        "`{query}` keeps its histogram column: {display}"
    );

    let legacy =
        build_native_fused_plan_with_provider(query, false, native_mixed_kind_provider().await)
            .await;
    assert!(
        find_fused_series(&legacy).is_none(),
        "the existing plan answers `{query}`: {legacy}"
    );
}

/// A comparison over two kinds answers no sample, so its one column is a float.
///
/// `hist > on(tag_0) floats` pairs a native histogram with a float at every point, and the kernel
/// reports such a pair as unsupported and skips it without keeping the left element
/// (`vector_match::elem_binop`). The answer is therefore empty rather than mixed, and the column the
/// statement declares is the empty float layout - which is what admits the statement to this route
/// instead of leaving it on the existing plan.
///
/// Both routes' answers are compared row for row in `native_promql_kind_rules_match_legacy`
/// (tests-integration), for the reason the ranking test above states.
#[tokio::test]
async fn native_fused_mixed_comparison_answers_the_empty_float_layout() {
    for query in [
        // Two operands of their own, which the composition binds as two frames.
        "hist > on(tag_0) floats",
        // The same pair with the left side computed by a composed binary: the comparison is what a
        // statement stops at, so the nested shape must be admitted through the same rule.
        "(hist * on(tag_0) floats) > on(tag_0) floats",
    ] {
        let native =
            build_native_fused_plan_with_provider(query, true, native_mixed_kind_provider().await)
                .await;
        let display = native.display_indent().to_string();
        let fused = find_fused_series(&native)
            .unwrap_or_else(|| panic!("`{query}` must run natively: {display}"));
        assert_eq!(
            &ArrowDataType::Float64,
            native_value_field(fused, query).data_type(),
            "`{query}` declares the empty float layout: {display}"
        );
        assert!(!display.contains("Join:"), "{query}: {display}");

        let legacy =
            build_native_fused_plan_with_provider(query, false, native_mixed_kind_provider().await)
                .await;
        assert!(
            find_fused_series(&legacy).is_none(),
            "the existing plan answers `{query}`: {legacy}"
        );
    }
}

/// Whole-native fill preserves histogram row schemas; empty-only arithmetic stays a float.
#[tokio::test]
async fn native_histogram_binary_fill_declares_possible_payload_kind() {
    for (query, histogram_output) in [
        (
            "hist{tag_0=\"a\"} * on(tag_0) fill(1) hist{tag_0=\"b\"}",
            true,
        ),
        (
            "hist{tag_0=\"a\"} * on(tag_0) fill_left(1) hist{tag_0=\"b\"}",
            true,
        ),
        (
            "hist{tag_0=\"a\"} * on(tag_0) fill_right(1) hist{tag_0=\"b\"}",
            true,
        ),
        (
            "hist{tag_0=\"a\"} / on(tag_0) fill_right(2) hist{tag_0=\"b\"}",
            true,
        ),
        (
            "hist{tag_0=\"a\"} / on(tag_0) fill_left(2) hist{tag_0=\"b\"}",
            false,
        ),
        ("hist{tag_0=\"a\"} * on(tag_0) hist{tag_0=\"b\"}", false),
    ] {
        let plan =
            build_native_fused_plan_with_provider(query, true, native_mixed_kind_provider().await)
                .await;
        let display = plan.display_indent().to_string();
        let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("{query}: {display}"));
        let NativeExpr::Binary { matching, .. } = &fused.tree().root().expr else {
            panic!("expected native Binary for {query}: {display}");
        };
        assert!(!display.contains("Join:"), "{display}");
        let expression = parser::parse(query).unwrap().to_string();
        let field = plan
            .schema()
            .fields()
            .iter()
            .find(|field| field.name() == &expression)
            .unwrap_or_else(|| panic!("`{query}` names its value after the statement: {display}"));
        let expected = if histogram_output {
            native_histogram_value_type().as_arrow_type()
        } else {
            ArrowDataType::Float64
        };
        assert_eq!(field.data_type(), &expected, "{query}: {display}");
        if query.contains("fill(") {
            assert!(
                matching.fill.lhs.is_some() && matching.fill.rhs.is_some(),
                "{display}"
            );
        }
    }
}

/// A same-grid wrapper composes a mixed-kind binary by compiling over its evaluated frame.
///
/// `histogram_count(hist)` answers a float, so the wrapper only reads one kind from its operand;
/// the two raw selectors still plan as separate frames below it. The anchors in the second
/// statement stay inside those operand frames rather than moving onto the wrapper.
#[tokio::test]
async fn native_fused_binary_inside_legacy_math_preserves_anchors() {
    for query in [
        "ceil(clamp(histogram_count(hist), 1, 2) + on(tag_0) floats)",
        "ceil((clamp(histogram_count(hist @ end() offset 1m), 1, 2) + on(tag_0) floats @ start()))",
    ] {
        let plan =
            build_native_fused_plan_with_provider(query, true, native_mixed_kind_provider().await)
                .await;
        let display = plan.display_indent().to_string();
        assert!(!display.contains("Join:"), "{query}: {display}");
        let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("{query}: {display}"));
        assert_eq!(
            &ArrowDataType::Float64,
            native_value_field(fused, &format!("{query}: {display}")).data_type(),
            "`{query}` names a float answer: {display}"
        );
        let NativeExpr::Map { input, .. } = &fused.tree().root().expr else {
            panic!("expected a math map over the vector match: {display}")
        };
        assert!(matches!(input.expr, NativeExpr::Binary { .. }), "{display}");
        assert_eq!(2, fused.children().len(), "{query}: {display}");
        let expected_value = parser::parse(query).unwrap().to_string();
        let mut expected = vec![
            expected_value,
            "tag_0".to_string(),
            "timestamp".to_string(),
            "__name__".to_string(),
        ];
        expected.sort();
        assert_eq!(expected, sorted_column_names(&plan), "{query}: {display}");
        if query.contains("@ end()") {
            let left_tree = find_fused_series(&fused.children()[0])
                .unwrap()
                .tree()
                .to_string();
            let right_tree = find_fused_series(&fused.children()[1])
                .unwrap()
                .tree()
                .to_string();
            assert!(
                left_tree.contains("@ 100000000ms") && left_tree.contains("offset 60000"),
                "{query}: {left_tree}"
            );
            assert!(right_tree.contains("@ 0ms"), "{query}: {right_tree}");
        }
    }
}

#[tokio::test]
async fn native_mixed_math_preserves_broadcast_order() {
    for query in [
        "ceil((histogram_count(hist) + on(tag_0) floats) * 1)",
        "sqrt(abs((histogram_count(hist) + on(tag_0) floats) - 8))",
        "sqrt(4 * (histogram_count(hist) + on(tag_0) floats))",
    ] {
        let plan =
            build_native_fused_plan_with_provider(query, true, native_mixed_kind_provider().await)
                .await;
        assert_eq!(2, table_scans(&plan).len(), "{query}: {plan}");
        assert_eq!(
            expected_native_column_names(query, &["tag_0", "__name__"]),
            sorted_column_names(&plan),
            "{query}: {plan}"
        );
    }
}

/// A wrapper over a mixed-kind shape whose type or grid cannot compose keeps its named refusal.
#[tokio::test]
async fn native_fused_unsupported_wrapped_mixed_shape_is_declined() {
    for (query, reason) in [
        // Set operators have no composed kernel, whatever wrapper holds them.
        ("sum(hist or floats)", "selectors_disagree_on_field_kind"),
        ("ceil(hist or floats)", "selectors_disagree_on_field_kind"),
        // A parameter that reads data is a second source rather than a same-grid wrapper.
        (
            "clamp(histogram_count(hist) + on(tag_0) floats, scalar(floats), 2)",
            "selectors_disagree_on_field_kind",
        ),
        // A subquery changes the grid, so the wrapper is not compiled over the evaluated frame.
        (
            "ceil(rate((hist * on(tag_0) floats)[5m:]))",
            "selectors_disagree_on_field_kind",
        ),
        ("ceil(hist * on(tag_0) floats)", "math_requires_float_match"),
        // The composed pair itself has no single output kind for these fills.
        (
            "ceil(hist * on(tag_0) fill(0) floats)",
            "no_output_kind_for_the_pair",
        ),
    ] {
        assert_eq!(
            reason,
            native_decline_reason(query, native_mixed_kind_provider().await).await,
            "{query}"
        );
    }
}

/// A typed empty selector still composes as the float answer `histogram_count` gives it.
#[tokio::test]
async fn native_fused_wrapped_mixed_binary_keeps_an_empty_input() {
    let query = r#"ceil(clamp(histogram_count(hist{absent=~".+"}), 1, 2) + on(tag_0) floats)"#;
    let plan =
        build_native_fused_plan_with_provider(query, true, native_mixed_kind_provider().await)
            .await;
    let display = plan.display_indent().to_string();
    let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("{query}: {display}"));
    assert!(
        matches!(fused.tree().root().expr, NativeExpr::Map { .. }),
        "{query}: {display}"
    );
    assert_eq!(
        &ArrowDataType::Float64,
        native_value_field(fused, &format!("{query}: {display}")).data_type(),
        "{query}: {display}"
    );
    assert!(
        contains_typed_empty_input(&plan),
        "`{query}` must keep the typed empty selector: {display}"
    );
    assert!(!display.contains("Join:"), "{query}: {display}");
}

/// A window over an evaluated input enters the native route, and only when it is asked for.
///
/// This test used to assert the opposite: a subquery evaluates its own body on a grid of its own,
/// which the route did not offer, so the statement kept the existing plan. The route compiles a
/// subquery now, and the window's per-series prefix - the `rate` over the raw scan - is the segment
/// it is cut as, so the statement is planned natively. What the answer is worth is checked row for
/// row against the existing plan in `native_promql_subqueries_match_legacy` (tests-integration),
/// which runs both routes over the same fixture.
#[tokio::test]
async fn native_fused_subquery_window_enters_the_native_route() {
    for query in ["sum_over_time(rate(some_metric[5m])[1h:])"] {
        let plan = build_native_fused_plan(query, true).await;
        let display = plan.display_indent().to_string();
        assert!(
            display.contains("FusedSeries"),
            "`{query}` must enter the native route: {display}"
        );
    }
}

/// A matrix root publishes its value under the whole statement, not under the subquery's body.
///
/// A subquery root is compiled by compiling its inner expression on the child grid, so the tree's
/// own field is named after that body. What the reader sees is the statement's layout, so the value
/// column keeps the full expression - `sum(some_metric)[5m:1m]`, not `sum(some_metric)` - and the
/// node's PromQL text, which is how a downstream stage reads those names back, is the same text.
#[tokio::test]
async fn native_matrix_root_names_its_value_after_the_statement() {
    for query in [
        "sum(some_metric)[5m:1m]",
        "sum by (tag_0) (rate(some_metric[2m]))[5m:1m]",
        "some_metric[5m]",
        "(some_metric[5m] offset 1m)",
    ] {
        let table_provider = build_test_table_provider_with_options(
            &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
            1,
            1,
            vec![],
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
            ConcreteDataType::float64_datatype(),
            NATIVE_ENGINE,
        )
        .await;
        let plan = PromPlanner::stmt_to_plan_with_annotations(
            table_provider,
            &operator_eval_stmt(query),
            &build_query_engine_state(),
            None,
            true,
        )
        .await
        .unwrap();
        let display = plan.display_indent().to_string();
        let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("`{query}`: {display}"));
        let expression = parser::parse(query).unwrap().to_string();
        assert_eq!(expression, fused.promql(), "`{query}`: {display}");
        assert!(
            fused
                .schema()
                .fields()
                .iter()
                .any(|field| field.name() == &expression),
            "`{query}` publishes its value as the statement, not as the body: {}\n{display}",
            fused.schema()
        );
    }
}

#[tokio::test]
async fn native_histogram_count_drops_float_input() {
    let query = "histogram_count(some_metric)";
    let plan = build_native_fused_plan(query, true).await;
    let fused = find_fused_series(&plan).expect("histogram_count uses the native route");
    assert!(format!("{:?}", fused.tree()).contains("Count"));
    // The in-memory table scan is not a RegionScanExec or an explicit raw-frame source, so this
    // unit harness cannot execute a region-backed native plan. Native histogram kernels test that
    // a float input is dropped; this test pins the compiled operation and route.
}

#[tokio::test]
async fn native_ceil_maps_raw_float_input() {
    let query = "ceil(some_metric)";
    let plan = build_native_fused_plan(query, true).await;
    let fused = find_fused_series(&plan).expect("ceil uses the native route");
    let tree = fused.tree().to_string();
    assert!(tree.contains("Map: ceil"), "{tree}");
    assert!(tree.contains("Input: raw samples source=0"), "{tree}");
    let mut names = plan
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect::<Vec<_>>();
    names.sort();
    assert_eq!(
        vec!["__name__", "ceil(some_metric)", "tag_0", "timestamp"],
        names
    );
}

/// Two scalar filters on the same grouped aggregation of a bare selector read it once.
#[tokio::test]
async fn native_fused_same_aggregate_scalar_filters_scan_once() {
    let provider = || native_tables_provider(&[("metric", &["host", "job"], "timestamp", "value")]);
    for op in ["sum", "avg", "min", "max", "count"] {
        let aggregate = format!(r#"{op} by (host, job) (metric{{host=~".+",job="api"}})"#);
        for query in [
            format!("{aggregate} == 5 and {aggregate} == 3000"),
            format!("{aggregate} >= 5 and {aggregate} <= 30"),
            format!("{aggregate} == 5 and {aggregate} == 5"),
            format!("5 == {aggregate} and 3000 == {aggregate}"),
        ] {
            let plan = build_native_fused_plan_with_provider(&query, true, provider()).await;
            assert_eq!(1, table_scans(&plan).len(), "{query}: {plan}");
            assert_eq!(
                expected_native_column_names(&query, &["host", "job", "__name__"]),
                sorted_column_names(&plan),
                "{query}: {plan}"
            );
            let expression = parser::parse(&query).unwrap().to_string();
            assert!(
                plan.schema().fields().iter().any(|field| {
                    field.name().as_str() == expression
                        && field.data_type() == &ArrowDataType::Float64
                }),
                "{query}: the value column stays Float64: {plan}"
            );
            assert!(find_final_split(&plan).is_some(), "{query}: {plan}");
        }
    }
}

/// A guarded division folds the repeated denominator into one filter, keeping two scans.
#[tokio::test]
async fn native_fused_guarded_division_scan_twice() {
    let provider = || native_tables_provider(&[("metric", &["host", "job"], "timestamp", "value")]);
    let mut queries = Vec::new();
    for op in ["sum", "avg", "min", "max", "count"] {
        let aggregate = format!(r#"{op} by (host, job) (metric)"#);
        queries.push(format!("{aggregate} / {aggregate} > 5 and {aggregate} > 0"));
    }
    queries.extend([
        "sum by (host, job) (rate(metric[5m])) / sum by (host, job) (rate(metric[5m])) > 5 and sum by (host, job) (rate(metric[5m])) > 0".to_string(),
        "sum by (host, job) (metric) / sum by (host, job) (metric offset 1m) > 5 and sum by (host, job) (metric offset 1m) > 0".to_string(),
        "sum by (host, job) (rate(metric[5m])) / avg by (host, job) (metric) > 5 and avg by (host, job) (metric) > 0".to_string(),
    ]);
    for query in queries {
        let plan = build_native_fused_plan_with_provider(&query, true, provider()).await;
        assert_eq!(2, table_scans(&plan).len(), "{query}: {plan}");
        assert_eq!(
            expected_native_column_names(&query, &["host", "job", "__name__"]),
            sorted_column_names(&plan),
            "{query}: {plan}"
        );
        let expression = parser::parse(&query).unwrap().to_string();
        assert!(
            plan.schema().fields().iter().any(|field| {
                field.name().as_str() == expression && field.data_type() == &ArrowDataType::Float64
            }),
            "{query}: the value column stays Float64: {plan}"
        );
    }
}

/// The dist planner keeps one scan and moves the `Partial` to the regions under the frontend Final.
#[tokio::test]
async fn native_fused_same_aggregate_scalar_filters_distributed_stages() {
    for op in ["sum", "avg", "min", "max", "count"] {
        let aggregate = format!(r#"{op} by (job) (some_metric{{host=~".+",job="api"}})"#);
        let query = format!("{aggregate} >= 5 and {aggregate} <= 30");
        let provider = count_projection_metric_provider(&["host", "job"], true).await;
        let state = build_dist_proven_state(COUNT_PROJECTION_PHYSICAL_TABLE_ID).await;
        let plan = analyzed_dist_plan(&query, provider, state).await;
        let display = plan.display_indent().to_string();
        let final_node = find_final_split(&plan).unwrap_or_else(|| panic!("{query}: {display}"));
        assert!(
            final_node.tree().root().any(&|node| matches!(
                &node.expr,
                NativeExpr::Aggregate { op, .. } if op.stage == AggregateStage::Final
            )),
            "{query}: the Final stays on the frontend: {display}"
        );
        let [child] = final_node.children() else {
            panic!("{query}: one Final input: {display}");
        };
        let LogicalPlan::Extension(extension) = child else {
            panic!("{query}: the Final reads a merge scan: {display}");
        };
        let merge_scan = extension
            .node
            .as_any()
            .downcast_ref::<MergeScanLogicalPlan>()
            .unwrap_or_else(|| panic!("{query}: the Final reads a merge scan: {display}"));
        let partial = find_fused_series(merge_scan.input())
            .unwrap_or_else(|| panic!("{query}: the region runs a Partial: {display}"));
        assert!(
            matches!(&partial.tree().root().expr, NativeExpr::Aggregate { op, .. }
                if op.stage == AggregateStage::Partial),
            "{query}: the region runs the Partial stage: {display}"
        );
        let mut regions = Vec::new();
        merge_scan_remote_inputs(&plan, &mut regions);
        assert_eq!(1, regions.len(), "{query}: {display}");
        assert_eq!(
            1,
            table_scans(regions[0]).len(),
            "{query}: one scan: {display}"
        );
    }
}

/// Shapes the chain cannot prove stay on their original plan.
#[tokio::test]
async fn native_fused_same_aggregate_scalar_filters_keeps_other_shapes() {
    let provider = || native_tables_provider(&[("metric", &["host", "job"], "timestamp", "value")]);
    let aggregate = r#"sum by (host, job) (metric)"#;
    for query in [
        format!("{aggregate} == bool 5 and {aggregate} == bool 3000"),
        format!("{aggregate} == 5 and on() {aggregate} == 3000"),
        format!("{aggregate} == 5 and ignoring() {aggregate} == 3000"),
        format!("{aggregate} == 5 and avg by (host, job) (metric) == 5"),
        "sum by (__name__, host, job) (metric) == 5 and sum by (__name__, host, job) (metric) == 5"
            .to_string(),
        format!("{aggregate} == 5 and sum by (host, job) (metric offset 1m) == 5"),
        "sum(metric / 0) > 0 and sum(metric / -0) > 0".to_string(),
        "stdvar by (host, job) (metric) == 5 and stdvar by (host, job) (metric) == 5".to_string(),
    ] {
        let plan = build_native_fused_plan_with_provider(&query, true, provider()).await;
        assert_eq!(2, table_scans(&plan).len(), "{query}: {plan}");
    }
    let query = "sum(hist) > 0 and sum(hist) < 10";
    let plan =
        build_native_fused_plan_with_provider(query, true, native_mixed_kind_provider().await)
            .await;
    assert_eq!(2, table_scans(&plan).len(), "{query}: {plan}");
    // A bare sum over a multi-field selector keeps the set operator's refusal.
    assert_eq!(
        "no_kernel_for_the_operator_pair",
        native_decline_reason(
            "sum(metric) > 0 and sum(metric) < 10",
            native_two_value_field_provider(),
        )
        .await
    );
}

/// Guarded division shapes that cannot prove the guard or its inputs stay on three scans.
#[tokio::test]
async fn native_fused_guarded_division_keeps_other_shapes() {
    let provider = || native_tables_provider(&[("metric", &["host", "job"], "timestamp", "value")]);
    let aggregate = r#"sum by (host, job) (metric)"#;
    for query in [
        // `and` keeps the left guard's value, so the reversed order is not the guarded division.
        format!("{aggregate} > 0 and {aggregate} / {aggregate} > 5"),
        format!("{aggregate} / {aggregate} > bool 5 and {aggregate} > 0"),
        format!("{aggregate} / {aggregate} > 5 and {aggregate} > bool 0"),
        format!("{aggregate} / {aggregate} > 5 and on() {aggregate} > 0"),
        format!("{aggregate} / on() {aggregate} > 5 and {aggregate} > 0"),
        format!("sum by (host, job) (metric / 0) / {aggregate} > 5 and {aggregate} > 0"),
        format!("{aggregate} / sum(metric / 0) > 5 and sum(metric / -0) > 0"),
        "metric / metric > 5 and metric > 0".to_string(),
        "sum without (host) (metric) / sum without (host) (metric) > 5 and sum without (host) (metric) > 0".to_string(),
        "sum by (host, job) (rate(metric[5m])) / sum by (host, job) (rate(metric[5m] offset 1m)) > 5 and sum by (host, job) (rate(metric[5m])) > 0".to_string(),
    ] {
        let plan = build_native_fused_plan_with_provider(&query, true, provider()).await;
        assert_eq!(3, table_scans(&plan).len(), "{query}: {plan}");
    }
    // Metadata labels leave arithmetic's output but not the set match key: keep their plan.
    let metadata_provider = || {
        native_tables_provider(&[(
            "metric",
            &["host", "job", "__unit__", "__type__"],
            "timestamp",
            "value",
        )])
    };
    for label in ["__name__", "__unit__", "__type__"] {
        let aggregate = format!(r#"sum by ({label}, host, job) (metric)"#);
        let query = format!("{aggregate} / {aggregate} > 5 and {aggregate} > 0");
        let plan = build_native_fused_plan_with_provider(&query, true, metadata_provider()).await;
        assert_eq!(3, table_scans(&plan).len(), "{query}: {plan}");
    }
    let query = "count(hist) / count(hist) > 5 and count(hist) > 0";
    let plan =
        build_native_fused_plan_with_provider(query, true, native_mixed_kind_provider().await)
            .await;
    assert_eq!(3, table_scans(&plan).len(), "{query}: {plan}");
}

/// Independent selector occurrences remain distinct scans in the native tree.
#[tokio::test]
async fn native_fused_binary_keeps_independent_scan_occurrences() {
    for query in [
        "some_metric + some_metric",
        "some_metric{tag_0=\"a\"} + on(tag_0) some_metric{tag_0=\"b\"}",
        "rate(some_metric[5m]) + on(tag_0) rate(some_metric[10m] offset 2m)",
        "some_metric != some_metric",
        "some_metric < on(tag_0) some_metric",
        "some_metric >= bool on(tag_0) some_metric",
        "some_metric + on() some_metric",
        "some_metric - ignoring(tag_0) some_metric",
        "some_metric * on(tag_0) group_left some_metric",
        "some_metric * on(tag_0) group_right some_metric",
    ] {
        let plan = build_native_fused_plan(query, true).await;
        let fused = find_fused_series(&plan).expect("the plan holds a native node");
        assert_eq!(2, fused.inputs().len(), "{query}");
        if query.contains("on()") || query.contains("ignoring(tag_0)") {
            assert_eq!(
                expected_native_column_names(query, &["__name__"]),
                sorted_column_names(&plan)
            );
        } else if query.contains("group_left") || query.contains("group_right") {
            assert_eq!(
                expected_native_column_names(query, &["tag_0", "__name__"]),
                sorted_column_names(&plan)
            );
        }
        let scans = fused
            .inputs()
            .iter()
            .map(|input| match input {
                LogicalPlan::TableScan(scan) => scan,
                other => panic!("expected direct scan, got {other}"),
            })
            .collect::<Vec<_>>();
        assert_eq!(scans[0].table_name, scans[1].table_name, "{query}");
        let source_indices = fused
            .tree()
            .root()
            .inputs()
            .iter()
            .map(|input| input.source_index)
            .collect::<Vec<_>>();
        assert_eq!(vec![0, 1], source_indices, "{query}");
        assert!(matches!(
            fused.tree().root().expr,
            NativeExpr::Binary { .. }
        ));
        let filters = scans
            .iter()
            .map(|scan| {
                scan.filters
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        match query {
            "some_metric{tag_0=\"a\"} + on(tag_0) some_metric{tag_0=\"b\"}" => {
                assert!(filters[0].iter().any(|filter| filter.contains("a")));
                assert!(filters[1].iter().any(|filter| filter.contains("b")));
            }
            "rate(some_metric[5m]) + on(tag_0) rate(some_metric[10m] offset 2m)" => {
                assert!(
                    filters[0].iter().any(|filter| filter.contains("-300000")),
                    "{:?}",
                    filters[0]
                );
                assert!(
                    filters[1].iter().any(|filter| filter.contains("-720000")),
                    "{:?}",
                    filters[1]
                );
                assert!(
                    filters[0].iter().any(|filter| filter.contains("100000000")),
                    "{:?}",
                    filters[0]
                );
                assert!(
                    filters[1].iter().any(|filter| filter.contains("99880000")),
                    "{:?}",
                    filters[1]
                );
            }
            _ => {}
        }
    }
}

/// Two tables, `some_metric` and `other_metric`, each with one tag `tag_0` and one field `field_0`.
async fn native_two_table_provider(partition_key_indices: Vec<usize>) -> DfTableSourceProvider {
    build_test_table_provider_with_options(
        &[
            (DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string()),
            (DEFAULT_SCHEMA_NAME.to_string(), "other_metric".to_string()),
        ],
        1,
        1,
        partition_key_indices,
        ConcreteDataType::timestamp_millisecond_datatype(),
        false,
        ConcreteDataType::float64_datatype(),
        NATIVE_ENGINE,
    )
    .await
}

/// A pair over two tables reads each table through its own raw source, bound to that table's
/// metric, and the node itself binds no scan: it runs above both tables' regions.
#[tokio::test]
async fn native_fused_cross_table_pair_reads_each_table_through_its_own_source() {
    for query in [
        "some_metric / other_metric",
        "rate(some_metric[5m]) / on(tag_0) rate(other_metric[5m])",
        "100 * (1 - some_metric{tag_0=\"a\"} / other_metric)",
        "some_metric unless on(tag_0) other_metric",
        "some_metric or other_metric",
        "some_metric > on(tag_0) other_metric",
        "some_metric == bool other_metric",
        "(some_metric <= on(tag_0) other_metric) * 100",
        "some_metric + on() other_metric",
        "some_metric - ignoring(tag_0) other_metric",
        "some_metric * on(tag_0) group_left other_metric",
        "some_metric * on(tag_0) group_right other_metric",
    ] {
        let plan = build_native_fused_plan_with_provider(
            query,
            true,
            native_two_table_provider(vec![]).await,
        )
        .await;
        let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("{query}: {plan}"));
        assert_eq!(None, fused.binding().metric_name, "{query}");
        fn source_bindings(
            query: &str,
            input: &LogicalPlan,
            output: &mut Vec<(String, String, Vec<String>, Vec<String>)>,
        ) {
            if let LogicalPlan::Extension(Extension { node }) = input {
                if let Some(source) = node.as_any().downcast_ref::<RawSeriesSource>() {
                    let [LogicalPlan::TableScan(scan)] =
                        UserDefinedLogicalNodeCore::inputs(source)[..]
                    else {
                        panic!("{query}: the raw source reads its table scan directly");
                    };
                    output.push((
                        source.metric_name().to_string(),
                        scan.table_name.table().to_string(),
                        source.tags().to_vec(),
                        source.fields().to_vec(),
                    ));
                } else if let Some(fused) = node.as_any().downcast_ref::<FusedSeries>()
                    && let [LogicalPlan::TableScan(scan)] = fused.inputs()[..]
                    && let Some(metric_name) = &fused.binding().metric_name
                {
                    output.push((
                        metric_name.to_string(),
                        scan.table_name.table().to_string(),
                        fused.binding().tags.clone(),
                        scan.projected_schema
                            .fields()
                            .iter()
                            .filter(|field| {
                                field.name() != "timestamp"
                                    && !fused.binding().tags.contains(field.name())
                            })
                            .map(|field| field.name().clone())
                            .collect(),
                    ));
                }
                for child in node.inputs() {
                    source_bindings(query, child, output);
                }
            }
        }
        let mut sources = Vec::new();
        for input in fused.inputs() {
            source_bindings(query, input, &mut sources);
        }
        assert_eq!(
            vec![
                (
                    "some_metric".to_string(),
                    "some_metric".to_string(),
                    vec!["tag_0".to_string()],
                    vec!["field_0".to_string()]
                ),
                (
                    "other_metric".to_string(),
                    "other_metric".to_string(),
                    vec!["tag_0".to_string()],
                    vec!["field_0".to_string()]
                ),
            ],
            sources,
            "{query}"
        );
        // `or` reports the series of both sides, so its rows say each one's own name. Every rows
        // layout declares the name column - the same column the walk's tags name when it holds one
        // - so a match that keeps only `on()`'s or `ignoring()`'s labels still declares it.
        let tags: &[&str] = if query.contains(" or ") {
            &["__name__", "tag_0"]
        } else if query.contains("on()") || query.contains("ignoring(tag_0)") {
            &["__name__"]
        } else {
            &["tag_0", "__name__"]
        };
        assert_eq!(
            expected_native_column_names(query, tags),
            sorted_column_names(&plan),
            "{query}"
        );
    }
}

/// Whether `plan` holds a native node over more than one input; single-input native operands under
/// a legacy join do not count as a native multi-input execution.
fn has_pair_node(plan: &LogicalPlan) -> bool {
    if let LogicalPlan::Extension(Extension { node }) = plan
        && let Some(fused) = node.as_any().downcast_ref::<FusedSeries>()
        && fused.inputs().len() > 1
    {
        return true;
    }
    plan.inputs().into_iter().any(has_pair_node)
}

/// Computed operands with a dropped matching label are cut before matching, so the parent can
/// repartition their evaluated frames by the remaining labels.
#[tokio::test]
async fn native_fused_cuts_computed_matching_key_operands_once() {
    for query in [
        "(some_metric * 2) + on(__name__, tag_0) (some_metric * 2)",
        "timestamp(some_metric) + on(__name__, tag_0) timestamp(some_metric)",
    ] {
        let plan = build_native_fused_plan(query, true).await;
        let parent = find_fused_series(&plan).unwrap_or_else(|| panic!("{query}: {plan}"));
        assert_eq!(2, parent.inputs().len(), "{query}: {plan}");
        assert!(
            matches!(
                input_locality(parent.tree().root()),
                InputLocality::MatchingLocal(MatchingLabels::On(labels))
                    if labels.iter().map(AsRef::as_ref).collect::<Vec<_>>() == ["__name__", "tag_0"]
            ),
            "{query}: {plan}"
        );
        let NativeExpr::Binary { left, right, .. } = &parent.tree().root().expr else {
            panic!("{query}: expected parent binary: {plan}");
        };
        let (NativeExpr::Input(left), NativeExpr::Input(right)) = (&left.expr, &right.expr) else {
            panic!("{query}: parent operands are not input boundaries: {plan}");
        };
        assert_eq!((0, 1), (left.source_index, right.source_index), "{query}");
        for input in parent.inputs() {
            let prefix = find_fused_series(input)
                .unwrap_or_else(|| panic!("{query}: expected a cut prefix in {input}"));
            assert!(
                matches!(
                    prefix.tree().root().output.samples(),
                    Some(schema) if schema.eval_grid.is_some()
                ),
                "{query}: cut prefix must produce evaluated frames: {input}"
            );
            assert!(
                matches!(
                    input_locality(prefix.tree().root()),
                    InputLocality::PartitionLocal | InputLocality::MatchingLocal(_)
                ),
                "{query}: prefix must remain parallel-local: {input}"
            );
        }
    }
}

/// A nested three-source match segments its inner pair, then partitions the outer match.
#[tokio::test]
async fn native_fused_nested_match_segments_inner_pair_and_partitions_outer_match() {
    for query in [
        "some_metric + other_metric + some_metric",
        "(some_metric + on(tag_0) other_metric) / on(job) some_metric",
        "((some_metric + on(tag_0) other_metric) / on(job) some_metric) * on(tag_0) other_metric",
        "(some_metric + on(tag_0) other_metric) / on(job) (some_metric * on(tag_0) other_metric)",
    ] {
        let provider = native_two_table_provider(vec![]).await;
        let plan = build_native_fused_plan_with_provider(query, true, provider).await;
        assert!(has_pair_node(&plan), "{query}: {plan}");
        let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("{query}: {plan}"));
        assert!(matches!(
            input_locality(fused.tree().root()),
            InputLocality::MatchingLocal(_)
        ));
        let mut matching_policies = Vec::new();
        fn collect_matching_policies(plan: &LogicalPlan, policies: &mut Vec<MatchingLabels>) {
            if let Some(fused) = find_fused_series(plan) {
                if let InputLocality::MatchingLocal(policy) = input_locality(fused.tree().root()) {
                    policies.push(policy);
                }
                for child in fused.inputs() {
                    collect_matching_policies(child, policies);
                }
            }
        }
        for child in fused.inputs() {
            collect_matching_policies(child, &mut matching_policies);
        }
        assert!(
            !matching_policies.is_empty(),
            "query={query}: no nested matching-local segment: {plan}"
        );
    }
}

/// A three-occurrence same-table expression retains native planning with the existing input shape.
#[tokio::test]
async fn native_fused_same_table_nested_match_keeps_prior_admission() {
    let plan = build_native_fused_plan("some_metric + some_metric + some_metric", true).await;
    let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("{plan}"));
    fn scan_count(plan: &LogicalPlan) -> usize {
        usize::from(matches!(plan, LogicalPlan::TableScan(_)))
            + plan.inputs().into_iter().map(scan_count).sum::<usize>()
    }
    assert_eq!(
        3,
        scan_count(&plan),
        "all three selector occurrences remain: {plan}"
    );
    assert!(
        matches!(
            input_locality(fused.tree().root()),
            InputLocality::MatchingLocal(_)
        ),
        "native same-table expression must retain matching locality: {plan}"
    );
}

/// Partitioned operands are independently transported by raw sources: the pair is one native
/// binary whose two inputs each name the metric they read. Repeated selectors of one partitioned
/// table read that table once per occurrence too, so no region is handed a node over bare scans.
#[tokio::test]
async fn native_fused_partitioned_pair_requires_per_selector_raw_sources() {
    let plan = build_native_fused_plan_with_provider(
        "some_metric / other_metric",
        true,
        native_two_table_provider(vec![0]).await,
    )
    .await;
    let fused = find_fused_series(&plan).expect("cross-table pair is native");
    assert_eq!(fused.inputs().len(), 2, "{plan}");
    for input in fused.inputs() {
        assert!(
            matches!(input, LogicalPlan::Extension(extension)
            if extension.node.as_any().is::<RawSeriesSource>()),
            "{plan}"
        );
    }
    // Repeated selectors of one partitioned table are admitted the same way: each occurrence reads
    // that table through its own raw source, so the match runs above the regions rather than
    // inside one of them.
    let repeated = build_native_fused_plan_with_provider(
        "some_metric / some_metric",
        true,
        native_two_table_provider(vec![0]).await,
    )
    .await;
    let repeated_fused =
        find_fused_series(&repeated).unwrap_or_else(|| panic!("repeated selectors: {repeated}"));
    assert_eq!(2, repeated_fused.inputs().len(), "{repeated}");
    for input in repeated_fused.inputs() {
        assert!(
            matches!(input, LogicalPlan::Extension(extension)
            if extension.node.as_any().is::<RawSeriesSource>()),
            "each occurrence reads its own source: {repeated}"
        );
    }
}

/// `some_metric` as [`native_two_table_provider`] builds it, and `other_metric` whose tags are
/// `tag_0` and `field_0`: the second is the name of `some_metric`'s value field.
async fn native_colliding_tag_provider() -> DfTableSourceProvider {
    native_tables_provider(&[
        ("some_metric", &["tag_0"], "timestamp", "field_0"),
        ("other_metric", &["tag_0", "field_0"], "ts", "value"),
    ])
}

/// Single-region tables of `(name, tags, time index, field)`.
fn native_tables_provider(tables: &[(&str, &[&str], &str, &str)]) -> DfTableSourceProvider {
    native_tables_provider_with_tag_types(tables, |_, _| ConcreteDataType::string_datatype())
}

fn native_tables_provider_with_tag_types(
    tables: &[(&str, &[&str], &str, &str)],
    tag_type: impl Fn(&str, &str) -> ConcreteDataType,
) -> DfTableSourceProvider {
    let catalog_list = MemoryCatalogManager::with_default_setup();
    for (table_id, &(name, tags, time_index, field)) in (1024..).zip(tables) {
        let mut columns = tags
            .iter()
            .map(|tag| ColumnSchema::new(tag.to_string(), tag_type(name, tag), false))
            .collect::<Vec<_>>();
        columns.push(
            ColumnSchema::new(
                time_index.to_string(),
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true),
        );
        columns.push(ColumnSchema::new(
            field.to_string(),
            ConcreteDataType::float64_datatype(),
            true,
        ));
        let table_meta = TableMetaBuilder::empty()
            .schema(Arc::new(Schema::new(columns)))
            .engine(NATIVE_ENGINE.to_string())
            .primary_key_indices((0..tags.len()).collect())
            .value_indices(vec![tags.len() + 1])
            .next_column_id(1024)
            .build()
            .unwrap();
        let table_info = TableInfoBuilder::default()
            .name(name)
            .meta(table_meta)
            .build()
            .unwrap();
        assert!(
            catalog_list
                .register_table_sync(RegisterTableRequest {
                    catalog: DEFAULT_CATALOG_NAME.to_string(),
                    schema: DEFAULT_SCHEMA_NAME.to_string(),
                    table_name: name.to_string(),
                    table_id,
                    table: EmptyTable::from_table_info(&table_info),
                })
                .is_ok()
        );
    }
    DfTableSourceProvider::new(
        catalog_list,
        false,
        QueryContext::arc(),
        DummyDecoder::arc(),
        false,
    )
}

/// `metric` with a `host` tag and two `Float64` fields, `value` and `amount`.
fn native_two_value_field_provider() -> DfTableSourceProvider {
    let columns = vec![
        ColumnSchema::new(
            "host".to_string(),
            ConcreteDataType::string_datatype(),
            false,
        ),
        ColumnSchema::new(
            "timestamp".to_string(),
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
        )
        .with_time_index(true),
        ColumnSchema::new(
            "value".to_string(),
            ConcreteDataType::float64_datatype(),
            true,
        ),
        ColumnSchema::new(
            "amount".to_string(),
            ConcreteDataType::float64_datatype(),
            true,
        ),
    ];
    let catalog_list = MemoryCatalogManager::with_default_setup();
    let table_meta = TableMetaBuilder::empty()
        .schema(Arc::new(Schema::new(columns)))
        .engine(NATIVE_ENGINE.to_string())
        .primary_key_indices(vec![0])
        .value_indices(vec![2, 3])
        .next_column_id(1024)
        .build()
        .unwrap();
    let table_info = TableInfoBuilder::default()
        .name("metric")
        .meta(table_meta)
        .build()
        .unwrap();
    assert!(
        catalog_list
            .register_table_sync(RegisterTableRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: "metric".to_string(),
                table_id: 1024,
                table: EmptyTable::from_table_info(&table_info),
            })
            .is_ok()
    );
    DfTableSourceProvider::new(
        catalog_list,
        false,
        QueryContext::arc(),
        DummyDecoder::arc(),
        false,
    )
}

/// An `or` whose right table has a tag named like the left side's value field.
///
/// The union reports one column per name, so the old raw field name collided with the right side's
/// tag and the existing plan refuses that union. The native route names its value column after the
/// expression, so the collision is gone: `field_0` stays a tag beside the expression's value. The
/// existing plan keeps refusing the same shape, unchanged.
#[tokio::test]
async fn native_fused_cross_table_union_with_a_colliding_column_stays_native() {
    let eval_stmt = build_eval_stmt("some_metric or other_metric");
    let error = PromPlanner::stmt_to_plan_with_annotations(
        native_colliding_tag_provider().await,
        &eval_stmt,
        &build_query_engine_state(),
        None,
        false,
    )
    .await
    .expect_err("the existing plan refuses a non-string union label");
    assert!(
        error.to_string().contains("field_0"),
        "the existing plan reports the colliding column: {error}"
    );

    let plan = build_native_fused_plan_with_provider(
        "some_metric or other_metric",
        true,
        native_colliding_tag_provider().await,
    )
    .await;
    let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("{plan}"));
    assert_eq!(
        expected_native_column_names(
            "some_metric or other_metric",
            &["tag_0", "field_0", "__name__"]
        ),
        sorted_column_names(&plan),
        "{plan}"
    );
    let field = native_value_field(fused, "some_metric or other_metric");
    assert_eq!(&ArrowDataType::Float64, field.data_type(), "{plan}");
    assert_eq!(
        vec![ArrowDataType::Utf8; 2],
        fused
            .schema()
            .fields()
            .iter()
            .filter(|field| matches!(field.name().as_str(), "tag_0" | "field_0"))
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>(),
        "{plan}"
    );

    let plan = build_native_fused_plan_with_provider(
        "some_metric / on(tag_0) other_metric",
        true,
        native_colliding_tag_provider().await,
    )
    .await;
    assert!(find_fused_series(&plan).is_some(), "{plan}");
}

/// A value is named after the expression, so a bare selector whose metric shares the time index's or
/// a tag's name is refused, naming the collision the row layout cannot state.
#[tokio::test]
async fn native_fused_declines_expression_names_that_collide_with_time_or_tag() {
    for (table, tags, time, field, query) in [
        ("ts", Vec::<&str>::new(), "ts", "val", "ts"),
        ("host", vec!["host"], "timestamp", "val", "host"),
    ] {
        let provider = native_tables_provider(&[(table, &tags, time, field)]);
        assert_eq!(
            "output_column_names_collide",
            native_decline_reason(query, provider).await,
            "`{query}`"
        );
        assert_eq!(
            Some("output_column_names_collide"),
            take_reported_decline(),
            "`{query}`"
        );
    }

    // A wrapper gives the value a different expression name, so the same table remains native.
    let provider = native_tables_provider(&[("ts", &[], "ts", "val")]);
    let plan = build_native_fused_plan_with_provider("ts + 1", true, provider).await;
    assert!(find_fused_series(&plan).is_some(), "{plan}");
}

/// `up` and the info table `target_info`, whose data labels are `version` and `zone`.
fn native_info_provider() -> DfTableSourceProvider {
    native_tables_provider(&[
        ("up", &["instance", "job"], "ts", "val"),
        (
            "target_info",
            &["instance", "job", "version", "zone"],
            "greptime_timestamp",
            "greptime_value",
        ),
    ])
}

/// `info` reads its info table through a raw source of its own, after the base, and reports the
/// data labels it can copy: every label of the info table, or only the ones the selector names.
#[tokio::test]
async fn native_fused_info_reads_the_info_table_after_the_base() {
    for (query, tags) in [
        (
            "info(up)",
            vec!["instance", "job", "version", "zone", "__name__"],
        ),
        (
            "info(rate(up[5m]), {version=~\"v.+\"})",
            vec!["instance", "job", "version", "__name__"],
        ),
    ] {
        let mut columns = vec![parser::parse(query).unwrap().to_string(), "ts".to_string()];
        columns.extend(tags.iter().map(|tag| (*tag).to_string()));
        columns.sort();
        let plan = build_native_fused_plan_with_provider(query, true, native_info_provider()).await;
        let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("{query}: {plan}"));
        assert!(
            matches!(fused.tree().root().expr, NativeExpr::Info { .. }),
            "{query}"
        );
        let tables = fused
            .inputs()
            .iter()
            .map(|input| {
                let LogicalPlan::Extension(Extension { node }) = input else {
                    panic!("{query}: expected a raw source, got {input}");
                };
                let source = node
                    .as_any()
                    .downcast_ref::<RawSeriesSource>()
                    .unwrap_or_else(|| panic!("{query}: expected a raw source, got {input}"));
                source.metric_name().to_string()
            })
            .collect::<Vec<_>>();
        assert_eq!(vec!["up", "target_info"], tables, "{query}");
        assert_eq!(columns, sorted_column_names(&plan), "{query}");
    }
}

/// `info` over the info table itself reads both scans of that one table under the node, which
/// stays in the region: `rate` drops the base's name, so its series are enriched rather than
/// passed through as info series.
#[tokio::test]
async fn native_fused_info_over_its_own_table_reads_two_scans_in_the_region() {
    let query = "info(rate(target_info[5m]))";
    let plan = build_native_fused_plan_with_provider(query, true, native_info_provider()).await;
    let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("{plan}"));
    assert!(matches!(fused.tree().root().expr, NativeExpr::Info { .. }));
    let tables = fused
        .inputs()
        .iter()
        .map(|input| match input {
            LogicalPlan::TableScan(scan) => scan.table_name.table().to_string(),
            other => panic!("expected a direct scan, got {other}"),
        })
        .collect::<Vec<_>>();
    assert_eq!(vec!["target_info", "target_info"], tables);
    assert_eq!(Some("target_info"), fused.binding().metric_name.as_deref());
    assert!(matches!(
        crate::dist_plan::Categorizer::check_extension_plan(
            fused as &dyn datafusion::logical_expr::UserDefinedLogicalNode,
            &Default::default(),
        ),
        crate::dist_plan::Commutativity::Commutative
    ));
    assert_eq!(
        {
            // The value is named after the expression, and the rows layout declares the per-row
            // name column on top of the labels the info node reports.
            let mut names = vec![
                "greptime_timestamp".to_string(),
                parser::parse(query).unwrap().to_string(),
                "instance".to_string(),
                "job".to_string(),
                "version".to_string(),
                "zone".to_string(),
                "__name__".to_string(),
            ];
            names.sort();
            names
        },
        sorted_column_names(&plan)
    );
}

/// A compiled native function (including `ceil`) and a pointwise operation around a pair
/// remain native, on one table with both scans under the node.
#[tokio::test]
async fn native_fused_pointwise_wrapper_around_a_pair_is_admitted() {
    for query in [
        "100 * (1 - some_metric / some_metric)",
        "1 - some_metric / some_metric",
        "(some_metric / some_metric) * 100",
        "abs(some_metric - on(tag_0) some_metric)",
    ] {
        let plan = build_native_fused_plan(query, true).await;
        let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("{query}: {plan}"));
        assert!(
            fused
                .inputs()
                .iter()
                .all(|input| matches!(input, LogicalPlan::TableScan(_))),
            "{query}"
        );
        assert_eq!(2, fused.inputs().len(), "{query}");
    }

    // A filtering comparison keeps the metric name, so it hands its series over under a label set
    // that still tells them apart; the arithmetic broadcast above it drops that name, and the drop
    // is only injective when the name it removes is one value over every series below it. The label
    // walk cannot prove that across a match - a match reports its operands' labels, not one
    // metric's - so the broadcast is collected, and the collection turns the statement into a
    // canonical boundary over one segment that reads each occurrence through its own source.
    let query = "(some_metric > some_metric) * 100";
    let plan = build_native_fused_plan(query, true).await;
    let consumer = find_fused_series(&plan).unwrap_or_else(|| panic!("{query}: {plan}"));
    assert!(
        matches!(consumer.tree().root().expr, NativeExpr::Input(_)),
        "{query}: the consumer reads the collected boundary: {plan}"
    );
    let [child] = consumer.children() else {
        panic!("{query}: the boundary has one producer: {plan}");
    };
    let producer = find_fused_series(child).unwrap_or_else(|| panic!("{query}: {plan}"));
    assert!(producer.is_canonical_producer(), "{query}: {plan}");
    assert!(
        matches!(producer.tree().root().expr, NativeExpr::Merge { .. }),
        "{query} collects the broadcast's name drop: {:?}",
        producer.tree().root().expr
    );
    // The merge collects what the two occurrences produced, so the work below the boundary is one
    // segment reading each occurrence through its own source.
    let [segment] = producer.children() else {
        panic!("{query}: the producer reads one segment: {plan}");
    };
    let segment = find_fused_series(segment).unwrap_or_else(|| panic!("{query}: {plan}"));
    assert_eq!(2, segment.inputs().len(), "{query}: {plan}");
    for input in segment.inputs() {
        assert!(
            matches!(input, LogicalPlan::Extension(extension)
                if extension.node.as_any().is::<RawSeriesSource>()),
            "{query}: each occurrence reads its own source: {plan}"
        );
    }

    let query = "ceil(some_metric)";
    let plan = build_native_fused_plan(query, true).await;
    assert!(find_fused_series(&plan).is_some(), "{query}: {plan}");
}

/// A tree of more than two selectors binds one input per occurrence: under the node directly when
/// they all read one table, through a raw source each when any reads another table.
#[tokio::test]
async fn native_fused_three_selector_trees_bind_every_occurrence() {
    for (query, tables) in [
        (
            "some_metric + some_metric + some_metric",
            ["some_metric", "some_metric", "some_metric"],
        ),
        (
            "(some_metric - some_metric) / on(tag_0) some_metric",
            ["some_metric", "some_metric", "some_metric"],
        ),
        (
            "some_metric / other_metric * some_metric",
            ["some_metric", "other_metric", "some_metric"],
        ),
        (
            "100 * (some_metric - some_metric) / on(tag_0) other_metric",
            ["some_metric", "some_metric", "other_metric"],
        ),
    ] {
        let plan = build_native_fused_plan_with_provider(
            query,
            true,
            native_two_table_provider(vec![]).await,
        )
        .await;
        let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("{query}: {plan}"));
        let cross_table = tables.iter().any(|table| *table != tables[0]);
        fn visit(node: &NativeNode, fused: &FusedSeries, output: &mut Vec<String>) {
            let mut child = |node: &NativeNode| visit(node, fused, output);
            match &node.expr {
                NativeExpr::Input(input) => {
                    let inputs = fused.inputs();
                    let plan = inputs.get(input.source_index).unwrap_or_else(|| {
                        panic!(
                            "source index {} is out of bounds: {fused:?}",
                            input.source_index
                        )
                    });
                    match plan {
                        LogicalPlan::TableScan(scan) => {
                            let table = scan.table_name.table();
                            assert_eq!(
                                Some(table),
                                fused.binding().metric_name.as_deref(),
                                "{plan}"
                            );
                            output.push(table.to_string());
                        }
                        LogicalPlan::Extension(Extension { node }) => {
                            if let Some(source) = node.as_any().downcast_ref::<RawSeriesSource>() {
                                let [LogicalPlan::TableScan(scan)] =
                                    UserDefinedLogicalNodeCore::inputs(source)[..]
                                else {
                                    panic!("raw source must have one table scan: {source:?}");
                                };
                                let table = scan.table_name.table();
                                assert_eq!(source.metric_name(), table, "{source:?}");
                                output.push(source.metric_name().to_string());
                            } else if let Some(nested) = node.as_any().downcast_ref::<FusedSeries>()
                            {
                                visit(nested.tree().root(), nested, output);
                            } else {
                                panic!("unsupported native input: {plan}");
                            }
                        }
                        other => panic!("unsupported native input: {other}"),
                    }
                }
                NativeExpr::Instant { input, .. }
                | NativeExpr::Window { input, .. }
                | NativeExpr::Merge { input }
                | NativeExpr::Map { input, .. }
                | NativeExpr::Timestamp { input }
                | NativeExpr::Vector { input, .. }
                | NativeExpr::Aggregate { input, .. }
                | NativeExpr::ScalarOf { input }
                | NativeExpr::VectorOf { input } => child(input),
                NativeExpr::ParameterizedMap {
                    input, parameters, ..
                }
                | NativeExpr::ParameterizedHistogram {
                    input, parameters, ..
                } => {
                    child(input);
                    for parameter in parameters.iter() {
                        child(parameter);
                    }
                }
                NativeExpr::ParameterizedTopK {
                    input, parameter, ..
                }
                | NativeExpr::ParameterizedAggregate {
                    input, parameter, ..
                }
                | NativeExpr::ParameterizedWindow {
                    input, parameter, ..
                } => {
                    child(input);
                    child(parameter);
                }
                NativeExpr::Binary { left, right, .. } | NativeExpr::Set { left, right, .. } => {
                    child(left);
                    child(right);
                }
                NativeExpr::Info { base, info, .. } => {
                    child(base);
                    child(info);
                }
                NativeExpr::Scalar(_) | NativeExpr::EvalTime { .. } => {}
            }
        }
        let mut read_tables = Vec::new();
        visit(fused.tree().root(), fused, &mut read_tables);
        assert_eq!(read_tables, tables, "{query}");
        assert_eq!(
            cross_table,
            fused.binding().metric_name.is_none(),
            "{query}"
        );
        // All four trees take the segmented route, including same-table selectors. The boundary
        // publishes the expression name directly rather than adding a naming projection.
        assert!(
            matches!(plan, LogicalPlan::Extension(_)),
            "{query}: expected the segmented native boundary: {plan}"
        );
        assert!(
            fused.inputs().iter().any(|input| matches!(
                input,
                LogicalPlan::Extension(Extension { node })
                    if node.as_any().downcast_ref::<FusedSeries>().is_some()
            )),
            "{query}: expected a segmented producer: {plan}"
        );
        assert_eq!(
            expected_native_column_names(query, &["tag_0", "__name__"]),
            sorted_column_names(&plan),
            "{query}: the segmented boundary uses the expression name"
        );
    }
}

/// More than two same-table selectors on a partitioned table each read that table through their own
/// source, so the match runs above the regions. No region is handed a node over the bare scans, which
/// is the shape it refuses.
#[tokio::test]
async fn native_fused_same_table_three_selectors_on_partitioned_table_bind_their_sources() {
    let plan = build_native_fused_plan_with_provider(
        "some_metric + some_metric + some_metric",
        true,
        native_two_table_provider(vec![0]).await,
    )
    .await;
    let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("{plan}"));
    assert!(fused.inputs().len() > 1, "{plan}");
    assert_eq!(
        vec![
            "some_metric".to_string(),
            "some_metric".to_string(),
            "some_metric".to_string()
        ],
        fused_input_metrics(&plan),
        "each selector occurrence reads its own source: {plan}"
    );
}

/// Find the final half of a split aggregate.
fn find_final_split(plan: &LogicalPlan) -> Option<&FusedSeries> {
    if let LogicalPlan::Extension(Extension { node }) = plan
        && let Some(fused) = node.as_any().downcast_ref::<FusedSeries>()
        && fused.reads_aggregate_state()
    {
        return Some(fused);
    }

    plan.inputs().into_iter().find_map(find_final_split)
}

/// The state-exporting producer directly below a final split node.
fn partial_below(final_node: &FusedSeries) -> Option<&FusedSeries> {
    let [LogicalPlan::Extension(Extension { node })] = final_node.children() else {
        return None;
    };
    node.as_any().downcast_ref::<FusedSeries>()
}

/// The column names of a plan, sorted for tests that do not depend on physical column order.
fn sorted_column_names(plan: &LogicalPlan) -> Vec<String> {
    let mut names = plan
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect::<Vec<_>>();
    names.sort();
    names
}

fn expected_native_column_names(query: &str, tags: &[&str]) -> Vec<String> {
    let mut names = vec![
        parser::parse(query).unwrap().to_string(),
        "timestamp".to_string(),
    ];
    names.extend(tags.iter().map(|tag| (*tag).to_string()));
    names.sort();
    names
}

/// Render a split exactly as EXPLAIN displays the frontend and remote region plans.
#[tokio::test]
async fn native_split_explain_renders_each_tree_including_remote_input() {
    let query = "100 - avg by (tag_0) (irate(some_metric[1m])) * 100";
    let plan = build_native_fused_plan(query, true).await;
    let final_node = find_final_split(&plan).expect("split final");
    let [partial] = final_node.children() else {
        panic!("split partial");
    };
    let remote =
        crate::dist_plan::MergeScanLogicalPlan::new(partial.clone(), false).into_logical_plan();
    let final_node = final_node
        .with_exprs_and_inputs(vec![], vec![remote])
        .unwrap();
    let logical = LogicalPlan::Extension(Extension {
        node: Arc::new(final_node),
    });
    let text = logical.display_indent().to_string();
    let verbose = logical.display_indent_schema().to_string();
    let (final_text, remote_text) = text
        .split_once("MergeScan [is_placeholder=false, remote_input=[")
        .expect("the partial is inside a merge scan");
    assert!(
        final_text.starts_with("FusedSeries\nnative_tree=[\nBinary:"),
        "{text}"
    );
    assert!(
        final_text.contains("Aggregate: avg by [tag_0] final"),
        "{text}"
    );
    assert!(
        remote_text.contains(
            "FusedSeries: (output: series_frame)\nnative_tree=[\nAggregate: avg by [tag_0] partial"
        ),
        "{text}"
    );
    assert!(remote_text.contains("Window: irate [60000ms]"), "{text}");
    assert!(
        remote_text.contains("Input: raw samples source=0"),
        "{text}"
    );
    assert_ne!(final_text, remote_text);
    assert!(!text.contains("metrics="), "{text}");
    assert!(!verbose.contains("metrics="), "{verbose}");
}

/// An aggregate is split: the merge stays on the frontend and the per-series prefix runs in the
/// producer. Grouping labels, values and timestamps retain their existing schema roles.
#[tokio::test]
async fn native_fused_aggregate_splits_into_a_final_over_a_partial_producer() {
    for query in [
        "sum(some_metric)",
        "avg(some_metric)",
        "count(some_metric)",
        "min(some_metric)",
        "max(some_metric)",
        "group(some_metric)",
        "stddev(some_metric)",
        "stdvar(some_metric)",
        "sum by (tag_0) (rate(some_metric[5m]))",
        "sum without (tag_0) (some_metric)",
        // The output columns are the whole tree's, not the Final half's state input's: `dst` is
        // created by the prefix rewrite, so a grouping that keeps or names it publishes it.
        r#"sum without (tag_0) (label_replace(some_metric, "dst", "$1", "tag_0", "(.*)"))"#,
        r#"sum by (dst) (label_replace(some_metric, "dst", "$1", "tag_0", "(.*)"))"#,
        "sum(rate(some_metric[5m]))",
        "ceil(sum(some_metric))",
        // A literal scalar on either side of the fold. Below the aggregate it is part of the prefix,
        // which is the half that computes the values the state folds; above it the merge rebuilds
        // the operation over the merged values, in the order the query wrote the operands. A
        // negation is the same broadcast with `-1` where the minus was.
        "sum(8 * rate(some_metric[5m]))",
        "max(10 - rate(some_metric[5m]))",
        "100 - avg(rate(some_metric[5m]))",
        "sum(some_metric) * 2",
        "100 / sum(some_metric)",
        "-sum(some_metric)",
        // A map between the two: the constant is broadcast over a map above the fold, so the prefix
        // stays the selection and the suffix is `abs` over the merged value, then the multiply.
        "abs(sum(some_metric)) * 2",
        // A histogram whose parameter is a per-point constant is carried like the literal form: the
        // argument reads no series, so it means the same above the merged values and stays native.
        "histogram_quantile(time() / 150, sum by (le) (rate(some_metric[5m])))",
        "histogram_fraction(time() / 150, time() / 75 + 0.5, sum by (le) (rate(some_metric[5m])))",
    ] {
        let plan = build_native_fused_plan(query, true).await;
        let display = plan.display_indent().to_string();
        assert!(find_final_split(&plan).is_some(), "`{query}`: {display}");
        assert!(display.contains("TableScan: some_metric"), "{display}");

        let final_node = find_final_split(&plan).expect("the statement plans to a final split");
        let final_display = final_node.tree().to_string();
        assert_eq!(
            1,
            final_display.matches(" final").count(),
            "`{query}`: the merge must be a Final aggregate: {final_display}"
        );
        // A per-point parameter keeps the function native: the node the compiler bound for it sits
        // above the Final aggregate rather than the literal `Histogram` op the constant form binds.
        match query {
            "histogram_quantile(time() / 150, sum by (le) (rate(some_metric[5m])))" => assert!(
                final_display.contains("ParameterizedHistogram: histogram_quantile"),
                "`{query}`: the split must carry the per-point parameter: {final_display}"
            ),
            "histogram_fraction(time() / 150, time() / 75 + 0.5, sum by (le) (rate(some_metric[5m])))" =>
            {
                assert!(
                    final_display.contains("ParameterizedHistogram: histogram_fraction"),
                    "`{query}`: the split must carry the per-point parameters: {final_display}"
                )
            }
            _ => {}
        }
        let partial = partial_below(final_node).expect("the final node reads a partial producer");
        // The physical final must accept the producer's state and classify its own output fields.
        let input = Arc::new(datafusion::physical_plan::empty::EmptyExec::new(
            Arc::clone(partial.schema().inner()),
        ));
        final_node
            .to_execution_plan(vec![(
                input,
                store_api::region_engine::RawLabelSource::Explicit,
                SeriesOrdering::Contiguous,
            )])
            .unwrap_or_else(|error| panic!("`{query}`: invalid final physical plan: {error}"));
        let partial_display = partial.tree().to_string();
        let NativeExpr::Aggregate { input, op } = &partial.tree().root().expr else {
            panic!("`{query}`: partial root is not an aggregate: {partial_display}");
        };
        assert_eq!(AggregateStage::Partial, op.stage, "`{query}`");
        assert!(
            super::native::pointwise_operand(input),
            "`{query}`: the producer prefix must be per-series: {partial_display}"
        );
        // The cut is the only aggregate in the producer: everything below it is the per-series
        // prefix, which folds nothing. A second stage marker would mean the split left an aggregate
        // in the half that runs per partition.
        assert_eq!(
            1,
            partial_display.matches(" partial").count(),
            "`{query}`: {partial_display}"
        );
        assert!(
            !partial_display.contains(" complete") && !partial_display.contains(" final"),
            "`{query}`: {partial_display}"
        );
        // The tree retains field identity while the boundary names its value after the expression.
        let NativeType::Samples(schema) = &final_node.tree().root().output else {
            panic!("`{query}`: final root does not produce samples");
        };
        assert_eq!("field_0", schema.fields[0].name.as_ref());
        assert_eq!(
            plan.schema(),
            final_node.schema(),
            "`{query}` native output schema"
        );
        let tags: &[&str] = match query {
            "sum by (tag_0) (rate(some_metric[5m]))" => &["tag_0", "__name__"],
            r#"sum without (tag_0) (label_replace(some_metric, "dst", "$1", "tag_0", "(.*)"))"#
            | r#"sum by (dst) (label_replace(some_metric, "dst", "$1", "tag_0", "(.*)"))"# => {
                &["dst", "__name__"]
            }
            _ => &["__name__"],
        };
        assert_eq!(
            expected_native_column_names(query, tags),
            sorted_column_names(&plan),
            "exact native output columns for `{query}`"
        );
    }
}

/// A whole-vector node over a bare scan is native, whichever form writes it: it reads every series of
/// its source, so it is classified `SinglePartition` and never cut per series.
///
/// This is the regression for a `same_source` arm that passed the node through when its parameter was
/// a per-point constant: that claimed the tree keeps its source's matching key, so the planner asked
/// for `PartitionLocal`, refused its own `reads_across_series` answer and fell back to the previous
/// planner for the per-point form only — while a tree inside `multi_input` would instead have ranked
/// per partition and answered the union.
#[tokio::test]
async fn native_fused_whole_vector_nodes_over_a_bare_scan_stay_native() {
    for query in [
        // The literal ranking, which never had a `same_source` arm to go wrong.
        "topk(3, some_metric)",
        // The per-point ranking and the scalar, whose parameters are per-point constants. `time()`
        // is the bare constant a parameter-shaped `same_source` guard passes through; an arithmetic
        // expression over it never matched that guard, so both forms are pinned here.
        "topk(time() / 60 + 1, some_metric)",
        "topk(time(), some_metric)",
        "scalar(some_metric)",
    ] {
        let plan = build_native_fused_plan(query, true).await;
        assert!(
            find_fused_series(&plan).is_some(),
            "`{query}` reads whole series at a point, so it must stay native: {plan}"
        );
    }
}

/// Without a dist planner to place an isolated candidate on a region boundary, a `topk` or
/// `bottomk` over a bare float metric keeps a single frontend ranking instead of a standalone
/// candidate followed by its final ranking in the same execution.
#[tokio::test]
async fn native_fused_ranking_over_a_bare_float_metric_keeps_one_ranking_without_the_dist_planner()
{
    for query in [
        "topk(3, some_metric)",
        "bottomk(2, some_metric)",
        "topk by (tag_0) (3, some_metric)",
        "topk without (tag_0) (3, some_metric)",
        "topk(1.5, some_metric)",
        "topk(0.5, some_metric)",
    ] {
        let plan = build_native_fused_plan(query, true).await;
        let display = plan.display_indent().to_string();
        let frontend = find_fused_series(&plan)
            .unwrap_or_else(|| panic!("`{query}` must keep its frontend ranking: {display}"));
        let NativeExpr::Vector {
            input,
            op: BoundVectorOp::TopK { .. },
        } = &frontend.tree().root().expr
        else {
            panic!("`{query}` must rank on the frontend: {display}");
        };
        assert!(
            matches!(&input.expr, NativeExpr::Input(bound) if bound.source_index == 0),
            "`{query}` must rank one frame: {display}"
        );
        let [LogicalPlan::Extension(Extension { node })] = frontend.children() else {
            panic!("`{query}` must have one prefix segment: {display}");
        };
        let prefix = node
            .as_any()
            .downcast_ref::<FusedSeries>()
            .unwrap_or_else(|| panic!("`{query}` must fuse its selector prefix: {display}"));
        assert!(
            matches!(&prefix.tree().root().expr, NativeExpr::Instant { .. }),
            "`{query}` must only evaluate its selector in the prefix: {display}"
        );
        assert!(
            !promql::native::plan::isolated_candidate_ranking(prefix.tree().root()),
            "`{query}` must not run a standalone candidate: {}",
            prefix.tree()
        );
    }
}

/// Whether a per-point fold sits anywhere in `plan`, including inside a native tree.
fn holds_parameterized_window(plan: &LogicalPlan) -> bool {
    let own = match plan {
        LogicalPlan::Extension(Extension { node }) => node
            .as_any()
            .downcast_ref::<FusedSeries>()
            .is_some_and(|fused| {
                fused
                    .tree()
                    .root()
                    .any(&|node| matches!(node.expr, NativeExpr::ParameterizedWindow { .. }))
            }),
        _ => false,
    };
    own || plan.inputs().into_iter().any(holds_parameterized_window)
}

/// The plans a `MergeScan` sends to a region, in the order the plan holds them.
fn merge_scan_remote_inputs<'a>(plan: &'a LogicalPlan, inputs: &mut Vec<&'a LogicalPlan>) {
    if let LogicalPlan::Extension(Extension { node }) = plan
        && let Some(merge_scan) = node
            .as_any()
            .downcast_ref::<crate::dist_plan::MergeScanLogicalPlan>()
    {
        inputs.push(merge_scan.input());
    }
    for input in plan.inputs() {
        merge_scan_remote_inputs(input, inputs);
    }
}

/// A per-point fold stays on the frontend above the merge scans: keeping a dynamic φ out of the
/// regions is placement policy, not a whole-vector dependency, since a `time()` φ reads no series.
#[tokio::test]
async fn native_fused_parameterized_window_stays_above_the_merge_scan() {
    let state = build_dist_query_engine_state();
    let analyze = |plan: LogicalPlan| {
        datafusion_optimizer::analyzer::AnalyzerRule::analyze(
            &crate::dist_plan::DistPlannerAnalyzer::default(),
            plan,
            &datafusion_common::config::ConfigOptions::default(),
        )
        .unwrap()
    };
    for query in [
        "quantile_over_time(time() / 120, some_metric[2m1s] @ 120)",
        "abs(quantile_over_time(time() / 120, some_metric[2m1s] @ 120))",
        "topk(1, quantile_over_time(time() / 120, some_metric[2m1s] @ 120))",
        "quantile_over_time(scalar(some_metric), some_metric[2m1s] @ 120)",
    ] {
        let plan = PromPlanner::stmt_to_plan_with_annotations(
            build_native_fused_table_provider().await,
            &build_eval_stmt(query),
            &state,
            None,
            true,
        )
        .await
        .unwrap_or_else(|error| panic!("`{query}` plans natively: {error}"));
        let analyzed = analyze(plan);
        assert!(
            holds_parameterized_window(&analyzed),
            "`{query}` keeps the per-point fold above the merge scan: {}",
            analyzed.display_indent()
        );
        let mut inputs = Vec::new();
        merge_scan_remote_inputs(&analyzed, &mut inputs);
        assert!(
            !inputs.is_empty(),
            "`{query}` reads a region: {}",
            analyzed.display_indent()
        );
        for input in inputs {
            assert!(
                !holds_parameterized_window(input),
                "`{query}` must not hand the fold to a region: {}",
                input.display_indent()
            );
        }
    }
}

/// A ranking above the split reads the merged vector as a whole - `topk(k, A ∪ B)` is
/// `topk(k, topk(k, A) ∪ topk(k, B))`, and `bottomk`, any grouping and a fractional or sub-unit `k`
/// compose the same way - so it is carried above the `Final` in every form of `k`.
#[tokio::test]
async fn native_fused_topk_above_aggregate_splits_in_every_form() {
    for (query, per_point) in [
        ("topk(3, sum(some_metric))", false),
        ("bottomk(2, avg(some_metric))", false),
        ("topk(time() / 1000, sum(some_metric))", true),
    ] {
        let plan = build_native_fused_plan(query, true).await;
        let display = plan.display_indent().to_string();
        let final_node = find_final_split(&plan)
            .unwrap_or_else(|| panic!("`{query}` must split into Partial and Final: {display}"));
        let ranking_reads_final = match &final_node.tree().root().expr {
            NativeExpr::Vector {
                input,
                op: BoundVectorOp::TopK { top, group, .. },
            } if !per_point => {
                assert_eq!(
                    query.starts_with("bottomk"),
                    !*top,
                    "`{query}`: the ranking keeps the direction the query wrote: {display}"
                );
                assert!(
                    matches!(group, Grouping::By(labels) if labels.is_empty()),
                    "`{query}`: the ranking keeps the grouping the query wrote: {display}"
                );
                matches!(
                    &input.expr,
                    NativeExpr::Aggregate { op, .. } if op.stage == AggregateStage::Final
                )
            }
            NativeExpr::ParameterizedTopK { input, .. } if per_point => matches!(
                &input.expr,
                NativeExpr::Aggregate { op, .. } if op.stage == AggregateStage::Final
            ),
            root => {
                panic!("`{query}`: the ranking must run above the Final, got {root:?}: {display}")
            }
        };
        assert!(
            ranking_reads_final,
            "`{query}`: the ranking must read the Final fold: {display}"
        );
        let partial = partial_below(final_node)
            .unwrap_or_else(|| panic!("`{query}`: Final must read a Partial producer: {display}"));
        assert!(
            matches!(&partial.tree().root().expr, NativeExpr::Aggregate { op, .. } if op.stage == AggregateStage::Partial),
            "`{query}`: the producer must export Partial state: {display}"
        );
        assert!(
            !partial.tree().root().inputs().is_empty()
                && partial.tree().root().inputs().iter().all(|input| input
                    .output
                    .samples()
                    .is_some_and(|schema| schema.eval_grid.is_none())),
            "`{query}`: the producer must read the raw series: {display}"
        );
    }
}

/// A whole-vector operator standing on an evaluated aggregate is the shape it is over a bare scan:
/// it reads the whole vector at a point, so it runs in the one node above the cut and the fold
/// below it is that node's own input rather than a split boundary.
///
/// `topk`/`bottomk` are the exception: they compose over the merged groups
/// (`native_fused_topk_above_aggregate_splits_in_every_form`), the operators here do not.
#[tokio::test]
async fn native_fused_whole_vector_operators_over_an_aggregate_stay_native() {
    for query in [
        // The two rankings the existing planner cannot answer at all are admitted here too: the
        // shape is the operator, not the ranking it computes.
        "limitk(2, sum(some_metric))",
        "limit_ratio(0.5, sum(some_metric))",
        "sort(sum by (tag_0) (some_metric))",
        "topk(1, some_metric)",
    ] {
        let plan = build_native_fused_plan(query, true).await;
        let display = plan.display_indent_schema().to_string();
        assert!(
            find_fused_series(&plan).is_some(),
            "`{query}` ranks the whole vector, so it must stay native: {display}"
        );
        assert!(
            find_final_split(&plan).is_none(),
            "`{query}` needs a whole-vector boundary, so it must not split: {display}"
        );
    }
}

/// A data-free vector or a scalar operand stays in the gathered parent while the data-bearing prefix
/// is cut into its own segment.
#[tokio::test]
async fn native_fused_data_free_operand_does_not_block_segmentation() {
    // `(query, the data-free operand is a vector rather than a scalar)`.
    let cases = [
        ("sum(topk(1, some_metric)) + vector(1)", true),
        ("sum(topk(1, some_metric)) + 1", false),
        ("avg(topk(1, some_metric)) * 2", false),
    ];
    for (query, vector_of) in cases {
        let native = build_native_fused_plan(query, true).await;
        let LogicalPlan::Extension(Extension { node }) = &native else {
            panic!("{query}: expected a native parent rather than a legacy root: {native}");
        };
        let parent = node
            .as_any()
            .downcast_ref::<FusedSeries>()
            .unwrap_or_else(|| panic!("{query}: expected a fused root: {native}"));
        let NativeExpr::Binary { left, right, .. } = &parent.tree().root().expr else {
            panic!("{query}: expected the whole binary expression in the parent: {native}");
        };
        assert!(
            if vector_of {
                matches!(right.expr, NativeExpr::VectorOf { .. })
            } else {
                matches!(right.expr, NativeExpr::Scalar(_))
            },
            "{query}: the data-free operand must stay in the parent: {native}"
        );
        let NativeExpr::Aggregate { input, .. } = &left.expr else {
            panic!("{query}: expected the aggregate in the parent: {native}");
        };
        let NativeExpr::Vector { input, .. } = &input.expr else {
            panic!("{query}: expected topk in the parent: {native}");
        };
        assert!(
            matches!(&input.expr, NativeExpr::Input(input) if input.source_index == 0),
            "{query}: the data-bearing prefix must be replaced by a segment input: {native}"
        );
        let [LogicalPlan::Extension(Extension { node })] = parent.children() else {
            panic!("{query}: expected one prefix segment: {native}");
        };
        let prefix = node
            .as_any()
            .downcast_ref::<FusedSeries>()
            .unwrap_or_else(|| panic!("{query}: expected a fused prefix segment: {native}"));
        assert!(
            matches!(&prefix.tree().root().expr, NativeExpr::Instant { .. }),
            "{query}: the prefix must evaluate the selector in its own segment: {native}"
        );
        let legacy = build_native_fused_plan(query, false).await;
        assert!(find_fused_series(&legacy).is_none(), "{legacy}");
    }
}

/// Source-free statements still plan as one native node without needing a segment.
#[tokio::test]
async fn native_fused_data_free_aggregate_stays_single_node() {
    let query = "sum(vector(1))";
    let plan = build_native_fused_plan(query, true).await;
    let LogicalPlan::Extension(Extension { node }) = &plan else {
        panic!("expected a native root: {plan}");
    };
    let fused = node
        .as_any()
        .downcast_ref::<FusedSeries>()
        .unwrap_or_else(|| panic!("expected a fused root: {plan}"));
    let NativeExpr::Aggregate { input, .. } = &fused.tree().root().expr else {
        panic!("expected the aggregate in the native root: {plan}");
    };
    assert!(matches!(&input.expr, NativeExpr::VectorOf { .. }), "{plan}");
    assert!(fused.children().is_empty(), "{plan}");
}

/// The split boundary publishes expression names without an aliasing plan.
#[tokio::test]
async fn native_split_boundary_uses_native_tree_column_names() {
    let query = "sum by (tag_0) (abs(some_metric))";
    let plan = build_native_fused_plan(query, true).await;
    let LogicalPlan::Extension(Extension { node }) = &plan else {
        panic!("the Final node must be the output boundary, without a naming projection: {plan}");
    };
    let final_node = node.as_any().downcast_ref::<FusedSeries>().unwrap();
    assert!(final_node.reads_aggregate_state(), "{plan}");
    let NativeType::Samples(root) = &final_node.tree().root().output else {
        panic!("the Final tree must publish samples: {plan}");
    };
    let field_names = root
        .fields
        .iter()
        .map(|field| field.name.as_ref())
        .collect::<Vec<_>>();
    assert_eq!(vec!["field_0"], field_names);
    let names = plan
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .collect::<Vec<_>>();
    // The Final node is a rows layout, so it declares the per-row name column behind the label the
    // grouping keeps; the value between the time index and the labels is named after the
    // expression.
    let expression = parser::parse(query).unwrap().to_string();
    assert_eq!(
        vec!["timestamp", expression.as_str(), "tag_0", "__name__"],
        names
    );
    assert!(
        datatypes::schema::is_metric_name_field(
            plan.schema()
                .field_with_unqualified_name("__name__")
                .unwrap()
        ),
        "{plan}"
    );
    assert!(partial_below(final_node).is_some(), "{plan}");
}

/// Split and complete executions of the same compiled query agree on nonempty values and labels.
#[tokio::test]
async fn native_split_and_complete_aggregate_produce_identical_values() {
    use datafusion::arrow::buffer::{Buffer, ScalarBuffer};
    use datatypes::series::frame::{FrameLabelMode, pack_raw_series_chunk};
    use datatypes::series::raw::{RawSeriesChunk, RawTimestamps};
    use datatypes::series::samples::{FieldSpec, Samples, SeriesFields, SeriesSchema};
    use datatypes::series::{Label, SeriesLabels};
    use store_api::region_engine::RawLabelSource;

    let query = "sum by (tag_0) (abs(some_metric))";
    let stmt = EvalStmt {
        expr: parser::parse(query).unwrap(),
        start: UNIX_EPOCH + Duration::from_secs(1),
        end: UNIX_EPOCH + Duration::from_secs(1),
        interval: Duration::from_secs(1),
        lookback_delta: Duration::from_secs(1),
    };
    let raw_schema = Arc::new(SeriesSchema {
        fields: vec![FieldSpec {
            name: "field_0".into(),
        }]
        .into(),
        eval_grid: None,
    });
    let complete_tree = crate::promql::native_compile::compile(
        &stmt,
        Arc::clone(&raw_schema),
        SeriesOrdering::Contiguous,
    )
    .unwrap();
    let provider = build_test_table_provider_with_options(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
        2,
        1,
        vec![],
        ConcreteDataType::timestamp_millisecond_datatype(),
        false,
        ConcreteDataType::float64_datatype(),
        NATIVE_ENGINE,
    )
    .await;
    let state = build_query_engine_state();
    let split = PromPlanner::stmt_to_plan_with_annotations(provider, &stmt, &state, None, true)
        .await
        .unwrap();
    let final_node = find_final_split(&split).expect("the query must use a split aggregate");
    let partial = partial_below(final_node).unwrap();
    let complete = FusedSeries::try_new(
        Arc::from(stmt.expr.to_string()),
        complete_tree,
        final_node.binding().clone(),
        partial.children().to_vec(),
        Arc::clone(final_node.schema()),
    )
    .unwrap();
    let raw = |key: &str, tag: &str, value: f64| {
        let labels = SeriesLabels::try_new(
            Some("some_metric".into()),
            vec![
                Label {
                    name: "tag_0".into(),
                    value: tag.into(),
                },
                Label {
                    name: "tag_1".into(),
                    value: key.into(),
                },
            ],
        )
        .unwrap();
        let chunk = RawSeriesChunk::try_new(
            &raw_schema,
            Buffer::from_slice_ref(key.as_bytes()),
            Some(labels),
            RawTimestamps::try_new(ScalarBuffer::from(vec![1_000])).unwrap(),
            SeriesFields::one(Samples::from_float(Float64Array::from(vec![value]))),
            true,
        )
        .unwrap();
        pack_raw_series_chunk(&raw_schema, FrameLabelMode::Explicit, None, &chunk).unwrap()
    };
    // Two partitions contribute to tag a, exercising state merge rather than just partitioning.
    let first = [raw("a1", "a", -2.0), raw("b1", "b", 4.0)].concat();
    let second = raw("a2", "a", 3.0);
    let frame_schema = first[0].schema();
    let source = || {
        Arc::new(DataSourceExec::new(Arc::new(
            MemorySourceConfig::try_new(
                &[first.clone(), second.clone()],
                Arc::clone(&frame_schema),
                None,
            )
            .unwrap(),
        ))) as Arc<dyn datafusion::physical_plan::ExecutionPlan>
    };
    let input = |source| (source, RawLabelSource::Explicit, SeriesOrdering::Contiguous);
    let partial_exec = partial.to_execution_plan(vec![input(source())]).unwrap();
    let split_exec = final_node
        .to_execution_plan(vec![input(partial_exec)])
        .unwrap();
    let complete_exec = complete.to_execution_plan(vec![input(source())]).unwrap();
    let split_batches =
        datafusion::physical_plan::collect(split_exec, state.session_state().task_ctx())
            .await
            .unwrap();
    let complete_batches =
        datafusion::physical_plan::collect(complete_exec, state.session_state().task_ctx())
            .await
            .unwrap();
    let rows = |batches: &[RecordBatch]| {
        let mut rows = batches
            .iter()
            .flat_map(|batch| {
                let tags = batch
                    .column_by_name("tag_0")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let values = batch
                    .column_by_name(&stmt.expr.to_string())
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                let times = batch
                    .column_by_name("timestamp")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<TimestampMillisecondArray>()
                    .unwrap();
                (0..batch.num_rows())
                    .map(|i| (tags.value(i).to_string(), times.value(i), values.value(i)))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        rows.sort_by(|left, right| left.0.cmp(&right.0));
        rows
    };
    let actual = rows(&split_batches);
    assert_eq!(
        vec![("a".to_string(), 1_000, 5.0), ("b".to_string(), 1_000, 4.0)],
        actual
    );
    assert_eq!(actual, rows(&complete_batches));
}

/// A nested multi-source matching subtree is built as a segment consuming each source's explicit frames.
#[tokio::test]
async fn native_fused_multi_source_matching_segment_is_constructed() {
    let plan = build_native_fused_plan_with_provider(
        "sum(topk(1, some_metric / other_metric))",
        true,
        native_two_table_provider(vec![]).await,
    )
    .await;
    let fused = find_fused_series(&plan).expect("the plan has a native segmented fused root");
    let segments = fused
        .children()
        .iter()
        .filter_map(|child| {
            let LogicalPlan::Extension(Extension { node }) = child else {
                return None;
            };
            node.as_any().downcast_ref::<FusedSeries>()
        })
        .collect::<Vec<_>>();
    assert!(
        segments.iter().any(|segment| segment.children().len() == 2),
        "expected the m/n matching subtree to be one two-child segment: {plan}"
    );
    assert!(
        !plan
            .display_indent()
            .to_string()
            .contains("PromSeriesDivide"),
        "must not fall back to legacy: {plan}"
    );
}

/// A split-series table keeps each cut's field and source binding on its evaluated frame.
#[tokio::test]
async fn native_fused_segment_preserves_time_partitioned_source_fields() {
    let plan = build_native_fused_plan_with_provider(
        "sum(topk(1, rate(some_metric[5m])))",
        true,
        native_engine_provider(vec![1]).await,
    )
    .await;
    let parent = find_fused_series(&plan).expect("the segmented tree stays native");
    let segments = parent
        .children()
        .iter()
        .filter_map(find_fused_series)
        .collect::<Vec<_>>();
    assert!(
        !segments.is_empty(),
        "expected an evaluated segment: {plan}"
    );
    for segment in segments {
        let [LogicalPlan::Extension(Extension { node })] = segment.children() else {
            panic!("the segment must read its raw source: {plan}");
        };
        let source = node
            .as_any()
            .downcast_ref::<RawSeriesSource>()
            .expect("the split series must read a raw source");
        assert_eq!("some_metric", source.metric_name());
        assert_eq!(["field_0"], source.fields());
        assert_eq!(
            vec![source.fields().to_vec()],
            promql::extension_plan::tree_source_fields(segment.tree()).unwrap()
        );
        assert!(
            segment
                .schema()
                .fields()
                .iter()
                .any(|field| field.name() == "labels"),
            "the segment exports an explicit-label frame: {plan}"
        );
    }
}

/// A two-source whole-vector statement uses two per-source prefix segments under one parent, and
/// each segment binds its own source metric.
#[tokio::test]
async fn native_fused_multi_source_aggregate_segmentation_plan() {
    let provider = build_test_table_provider_with_tsid(
        &[
            (DEFAULT_SCHEMA_NAME.to_string(), "m".to_string()),
            (DEFAULT_SCHEMA_NAME.to_string(), "n".to_string()),
        ],
        1,
        1,
    )
    .await;
    let plan =
        build_native_fused_plan_with_provider("sum(max by (tag_0) (m)) / sum(n)", true, provider)
            .await;
    let fused = find_fused_series(&plan).expect("the plan has a native multi-source fused root");
    assert_eq!(
        2,
        fused.children().len(),
        "expected two root children: {plan:?}"
    );
    for (child, expected_metric) in fused.children().iter().zip(["m", "n"]) {
        let LogicalPlan::Extension(Extension { node }) = child else {
            panic!("expected segment FusedSeries for {expected_metric}: {plan:?}");
        };
        let segment = node
            .as_any()
            .downcast_ref::<FusedSeries>()
            .unwrap_or_else(|| {
                panic!("expected segment FusedSeries for {expected_metric}: {plan:?}")
            });
        assert_eq!(
            Some(expected_metric),
            segment.binding().metric_name.as_deref(),
            "segment metric binding should match its source: {plan:?}"
        );
        assert_eq!(
            1,
            segment.children().len(),
            "segment should have one bare scan: {plan:?}"
        );
        let LogicalPlan::TableScan(scan) = &segment.children()[0] else {
            panic!("segment should bind directly to its TableScan: {plan:?}");
        };
        assert_eq!(
            "phy",
            scan.table_name.table().to_string(),
            "segment should bind directly to the shared physical table scan: {plan:?}"
        );
    }
}

/// Two sources on two physical tables: each segment binds its own table's scan, not the first
/// source's scan for both.
#[tokio::test]
async fn native_fused_multi_source_segments_bind_their_own_table_scan() {
    let plan = build_native_fused_plan_with_provider(
        "sum(max by (tag_0) (some_metric)) / sum(other_metric)",
        true,
        native_two_table_provider(vec![]).await,
    )
    .await;
    let fused = find_fused_series(&plan).expect("the plan has a native multi-source fused root");
    let mut bound = Vec::new();
    for child in fused.children() {
        let LogicalPlan::Extension(Extension { node }) = child else {
            panic!("expected a segment FusedSeries: {plan:?}");
        };
        let segment = node
            .as_any()
            .downcast_ref::<FusedSeries>()
            .unwrap_or_else(|| panic!("expected a segment FusedSeries: {plan:?}"));
        let metric = segment
            .binding()
            .metric_name
            .as_deref()
            .map(str::to_string)
            .unwrap_or_else(|| panic!("segment binds no metric: {plan:?}"));
        let [LogicalPlan::TableScan(scan)] = segment.children() else {
            panic!("a segment binds exactly one scan: {plan:?}");
        };
        bound.push((metric, scan.table_name.table().to_string()));
    }
    assert_eq!(
        vec![
            ("some_metric".to_string(), "some_metric".to_string()),
            ("other_metric".to_string(), "other_metric".to_string()),
        ],
        bound,
        "each segment binds the scan of the table its metric lives in: {plan:?}"
    );
}

/// Nested aggregates and their wrappers publish expression names, including segmented trees that
/// the aggregate split declines.
#[tokio::test]
async fn native_fused_nested_rate_abs_aggregates_use_native_schema_names() {
    for query in [
        "sum(abs(avg(rate(some_metric[5m])) by (tag_0)))",
        "abs(sum(avg(rate(some_metric[5m])) by (tag_0)))",
        "ceil(sum(avg(some_metric) by (tag_0)))",
        "(sum(avg(some_metric) by (tag_0)) + 1) / 2",
        "floor(sum(avg(some_metric) by (tag_0)))",
    ] {
        let native = build_native_fused_plan(query, true).await;
        let fused = find_fused_series(&native).unwrap_or_else(|| {
            panic!("{query}: native planning must produce a fused-series node: {native}")
        });
        assert_eq!(
            expected_native_column_names(query, &["__name__"]),
            sorted_column_names(&native),
            "{query}: the boundary uses the expression name"
        );
        assert!(
            native
                .schema()
                .fields()
                .iter()
                .any(|field| field.data_type() == &ArrowDataType::Float64),
            "{query}: native plan must retain a Float64 value field: {native}"
        );
        let NativeType::Samples(root) = &fused.tree().root().output else {
            panic!("{query}: the native root answers samples: {native}");
        };
        assert_eq!(root.fields[0].name.as_ref(), "field_0", "{query}");
        assert_eq!(native.schema(), fused.schema(), "{query}: {native}");
    }
}

/// A nested aggregate declines the split but its segmented output still uses the expression name.
#[tokio::test]
async fn native_fused_declined_nested_aggregate_uses_native_name() {
    let query = "sum(avg(some_metric) by (tag_0))";
    let plan = build_native_fused_plan(query, true).await;

    assert!(find_final_split(&plan).is_none(), "{query}: {plan}");
    assert_eq!(
        expected_native_column_names(query, &["__name__"]),
        sorted_column_names(&plan),
        "a bare outer sum drops the inner grouping label and names the value after the expression"
    );

    let grouped = build_native_fused_plan("sum by (tag_0) (some_metric)", true).await;
    assert_eq!(
        sorted_column_names(&grouped),
        expected_native_column_names("sum by (tag_0) (some_metric)", &["tag_0", "__name__"]),
        "an explicit by grouping keeps its label in the exact native schema"
    );
}

/// `limitk` over a subquery range function over a grouped aggregate is the reachable shape behind
/// the window's unification answer: the window keeps the metric name and its child is a complete
/// aggregate, so the window emits one series per label set and the `limitk` above it needs no
/// collection of its own. The native tree keeps that shape rather than adding a merge node.
#[tokio::test]
async fn native_fused_limitk_over_a_windowed_aggregate_keeps_its_shape() {
    let query = "limitk(1, last_over_time((sum by (job) (some_metric))[5m:1m]))";
    let plan = build_native_fused_plan(query, true).await;
    let fused = find_fused_series(&plan)
        .unwrap_or_else(|| panic!("`{query}` did not take the native route: {plan}"));
    let root = fused.tree().root();
    let NativeExpr::Vector {
        input: window_node,
        op: vector_op,
    } = &root.expr
    else {
        panic!("`{query}`: the root is not a vector operation: {root:?}");
    };
    assert!(
        matches!(vector_op, BoundVectorOp::LimitK { .. }),
        "`{query}`: the vector operation is not `limitk`: {root:?}"
    );
    let NativeExpr::Window {
        input: aggregate_node,
        op: window_op,
    } = &window_node.expr
    else {
        panic!("`{query}`: `limitk` is not over a window: {root:?}");
    };
    assert!(
        !window_op.function.drops_metric_name(),
        "`{query}`: `last_over_time` keeps the metric name"
    );
    assert_eq!(
        Some(true),
        unifies_its_own_contributions(window_node, &[], &[]),
        "`{query}`: the window emits one series per label set, so `limitk` collects nothing"
    );
    let NativeExpr::Aggregate {
        input: step_node,
        op: aggregate_op,
    } = &aggregate_node.expr
    else {
        panic!("`{query}`: the window is not over an aggregate: {root:?}");
    };
    assert!(
        matches!(aggregate_op.stage, AggregateStage::Complete),
        "`{query}`: the aggregate is not complete: {root:?}"
    );
    // The aggregate reads the subquery's step over the one scan, and nothing in between is a
    // canonical merge.
    let reads_scan = match &step_node.expr {
        NativeExpr::Instant { input, .. } => matches!(input.expr, NativeExpr::Input(_)),
        NativeExpr::Input(_) => true,
        _ => panic!("`{query}`: the aggregate's input is not a scan: {root:?}"),
    };
    assert!(reads_scan, "`{query}`: {root:?}");
}

#[tokio::test]
async fn native_fused_clamp_aggregate_is_admitted_without_legacy_registration() {
    for query in [
        "sum(clamp(some_metric, 1, 2))",
        "sum(topk(1, clamp(some_metric, 1, 2)))",
    ] {
        let plan = build_native_fused_plan(query, true).await;
        assert!(
            find_fused_series(&plan).is_some(),
            "`{query}` should be accepted by native: {}",
            plan.display_indent()
        );
        assert!(
            !plan
                .display_indent()
                .to_string()
                .contains("PromSeriesDivide"),
            "`{query}` fell back to legacy: {}",
            plan.display_indent()
        );
    }
}

/// One-row-layout classic histogram fixture with the bucket label the histogram planner folds.
async fn native_classic_histogram_provider() -> DfTableSourceProvider {
    let catalog = MemoryCatalogManager::with_default_setup();
    let schema = Arc::new(Schema::new(vec![
        ColumnSchema::new("host", ConcreteDataType::string_datatype(), false),
        ColumnSchema::new(LE_COLUMN_NAME, ConcreteDataType::string_datatype(), false),
        ColumnSchema::new(
            "timestamp",
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
        )
        .with_time_index(true),
        ColumnSchema::new("field_0", ConcreteDataType::float64_datatype(), true),
    ]));
    let meta = TableMetaBuilder::empty()
        .schema(schema)
        .engine(NATIVE_ENGINE.to_string())
        .primary_key_indices(vec![0, 1])
        .value_indices(vec![3])
        .next_column_id(1024)
        .build()
        .unwrap();
    let info = TableInfoBuilder::default()
        .name("m")
        .meta(meta)
        .build()
        .unwrap();
    catalog
        .register_table_sync(RegisterTableRequest {
            catalog: DEFAULT_CATALOG_NAME.to_string(),
            schema: DEFAULT_SCHEMA_NAME.to_string(),
            table_name: "m".to_string(),
            table_id: 1024,
            table: EmptyTable::from_table_info(&info),
        })
        .unwrap();
    DfTableSourceProvider::new(
        catalog,
        false,
        QueryContext::arc(),
        DummyDecoder::arc(),
        false,
    )
}

/// Two classic-histogram functions over raw series: a `histogram_quantile` reads each histogram off
/// the bucket series that share its other labels and drops `le`, so neither operand keeps `le` in
/// its binding nor in the statement's output. Each occurrence reads its own source, so the division
/// matches above both of them instead of joining two separately fused operands.
#[tokio::test]
async fn native_fused_histogram_quantile_binary_drops_le_from_operand_matching() {
    let provider = native_classic_histogram_provider().await;
    let plan = build_native_fused_plan_with_provider(
        "histogram_quantile(0.9, m) / histogram_quantile(0.5, m)",
        true,
        provider,
    )
    .await;
    let display = plan.display_indent().to_string();
    // One node over one segment per selector occurrence: the two reads are independent, so the
    // division matches above them rather than below a join of two fused operands.
    let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("{display}"));
    assert_eq!(2, fused.inputs().len(), "{display}");
    assert_eq!(
        vec!["m".to_string(), "m".to_string()],
        fused_input_metrics(&plan),
        "each selector occurrence reads its own source: {display}"
    );
    assert!(
        !display.contains(".le ="),
        "join key still references dropped `le`: {display}"
    );
    assert!(
        plan.schema()
            .fields()
            .iter()
            .all(|field| field.name() != LE_COLUMN_NAME),
        "output schema still contains dropped `le`: {display}"
    );

    assert!(
        matches!(fused.tree().root().expr, NativeExpr::Binary { .. }),
        "{display}"
    );
    assert!(
        plan.schema()
            .fields()
            .iter()
            .any(|field| field.name() == "host"),
        "{display}"
    );
    assert!(!display.contains("Join:"), "{display}");
}

/// A whole-vector node preserves a whole native binary below it, not a join of native operands.
///
/// `scalar()` and `quantile` are both native nodes, so each becomes the fused root itself and reads
/// the binary's own fused node as its single bound input — `scalar()` as `ScalarOf`, `quantile` as
/// the `Complete` aggregate it is. Either way the binary matches above its two sources rather than
/// joining two separately evaluated native operands.
#[tokio::test]
async fn native_fused_binary_inside_scalar_and_quantile() {
    for query in [
        "scalar(some_metric + on(tag_0) other_metric)",
        "quantile(0.5, some_metric + on(tag_0) other_metric)",
        "scalar(clamp(some_metric, 0, 1) / on(tag_0) other_metric)",
    ] {
        let provider = build_test_table_provider_with_options(
            &[
                (DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string()),
                (DEFAULT_SCHEMA_NAME.to_string(), "other_metric".to_string()),
            ],
            1,
            1,
            vec![],
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
            ConcreteDataType::float64_datatype(),
            NATIVE_ENGINE,
        )
        .await;
        let plan = build_native_fused_plan_with_provider(query, true, provider).await;
        let display = plan.display_indent().to_string();
        let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("{query}: {display}"));

        // One binary over both sources, with no join of two separately evaluated native operands.
        assert!(!display.contains("Join:"), "{query}: {display}");
        let mut metrics = fused_input_metrics(&plan);
        // The selectors are bound in source order, but the walk collects them wherever the plan
        // carries them, so compare the two metrics without relying on that order.
        metrics.sort();
        assert_eq!(
            vec!["other_metric".to_string(), "some_metric".to_string()],
            metrics,
            "{query}: {display}"
        );

        // The wrapper is this node's root and binds the binary's fused node as its one input.
        let (input, wrapper) = match &fused.tree().root().expr {
            NativeExpr::ScalarOf { input } => (input.as_ref(), "scalar()"),
            NativeExpr::Aggregate { input, op } => {
                assert!(
                    matches!(op.kind, AggregateKind::Quantile { .. }),
                    "`{query}`: the fused root is not the quantile it wrote: {}\n{display}",
                    fused.tree()
                );
                (input.as_ref(), "quantile()")
            }
            other => panic!(
                "`{query}`: the native wrapper is the fused root, and it is {other:?}: {}\n{display}",
                fused.tree()
            ),
        };
        let NativeExpr::Input(bound) = &input.expr else {
            panic!(
                "`{query}`: {wrapper} reads one bound source: {}\n{display}",
                fused.tree()
            );
        };
        // The wrapper's tree has one input, so the binding names child 0: the segment that runs the
        // binary.
        assert_eq!(
            0,
            bound.source_index,
            "`{query}`: {}\n{display}",
            fused.tree()
        );
        assert_eq!(1, fused.children().len(), "`{query}`: {display}");
        let nested = find_fused_series(&fused.children()[0])
            .unwrap_or_else(|| panic!("`{query}`: the wrapper's input is a fused node: {display}"));
        // The binary's node reads both sources itself, so it has one child per operand.
        assert_eq!(2, nested.children().len(), "`{query}`: {display}");
        let tree = nested.tree();
        assert!(
            !display.contains("Aggregate: groupBy="),
            "`{query}`: {display}"
        );
        assert!(
            matches!(tree.root().expr, NativeExpr::Binary { .. }),
            "`{query}`: the binary is one native operation: {tree}\n{display}"
        );
    }
}

/// An aggregate grouped by a value field still splits: the partial and final state rows keep the
/// grouping label named like the folded field.
#[tokio::test]
async fn native_fused_aggregate_grouped_by_a_value_field_splits() {
    let query = "sum by (field_0) (some_metric)";
    let plan = build_native_fused_plan(query, true).await;
    assert!(
        find_fused_series(&plan).is_some(),
        "`{query}`: {}",
        plan.display_indent()
    );
    assert!(
        find_final_split(&plan).is_some(),
        "`{query}`: {}",
        plan.display_indent()
    );
}

fn assert_native_split_grouping(plan: &LogicalPlan, query: &str, expected: &[&str]) {
    let final_node = find_final_split(plan).unwrap_or_else(|| {
        panic!(
            "`{query}` must split its aggregate: {}",
            plan.display_indent()
        )
    });
    let partial = partial_below(final_node).expect("the split has a partial producer");
    let expected = Grouping::By(
        expected
            .iter()
            .map(|label| Arc::<str>::from(*label))
            .collect(),
    );
    for (stage, node) in [("final", final_node), ("partial", partial)] {
        let NativeExpr::Aggregate { op, .. } = &node.tree().root().expr else {
            panic!(
                "`{query}`: {stage} root is not an aggregate: {}",
                node.tree()
            );
        };
        assert_eq!(expected, op.group, "`{query}`: {stage} grouping");
    }
}

#[tokio::test]
async fn native_fused_aggregate_preserves_value_field_names_in_grouping() {
    for (query, table, tags, grouped) in [
        (
            "max by(value)(avg_over_time(metric[59s] offset 5m)>1)",
            "metric",
            &[][..],
            &["value"][..],
        ),
        (
            "sum by(le,value)(avg_over_time(bucket[2m] offset 2m))",
            "bucket",
            &["le"][..],
            &["le", "value"][..],
        ),
    ] {
        let provider = native_tables_provider(&[(table, tags, "timestamp", "value")]);
        let plan = build_native_fused_plan_with_provider(query, true, provider).await;
        assert_native_split_grouping(&plan, query, grouped);
        let mut expected_tags = grouped
            .iter()
            .copied()
            .filter(|label| tags.contains(label))
            .collect::<Vec<_>>();
        expected_tags.push("__name__");
        assert_eq!(
            expected_native_column_names(query, &expected_tags),
            sorted_column_names(&plan),
            "`{query}`: {}",
            plan.display_indent()
        );
    }
}

#[tokio::test]
async fn native_fused_aggregate_keeps_a_tag_named_like_a_value_field() {
    let query = "sum by(le,value)(avg_over_time(bucket[2m] offset 2m))";
    let provider = native_tables_provider(&[("bucket", &["le", "value"], "timestamp", "amount")]);
    let plan = build_native_fused_plan_with_provider(query, true, provider).await;
    assert_native_split_grouping(&plan, query, &["le", "value"]);
    assert_eq!(
        expected_native_column_names(query, &["le", "value", "__name__"]),
        sorted_column_names(&plan),
        "`{query}`: {}",
        plan.display_indent()
    );
}

#[tokio::test]
async fn native_fused_averaged_value_field_grouping_keeps_selector_matchers_and_label_name() {
    let query =
        r#"sum by(le,value)(avg_over_time(bucket{le="0.5",__field__="value"}[2m] offset 2m))"#;
    let provider = native_tables_provider(&[("bucket", &["le"], "timestamp", "value")]);
    let plan = build_native_fused_plan_with_provider(query, true, provider).await;
    assert_native_split_grouping(&plan, query, &["le", "value"]);
    assert_eq!(
        expected_native_column_names(query, &["le", "__name__"]),
        sorted_column_names(&plan),
        "`{query}`: {}",
        plan.display_indent()
    );
    let scans = table_scans(&plan);
    assert_eq!(1, scans.len(), "`{query}`: {}", plan.display_indent());
    assert!(
        scans
            .iter()
            .any(|scan| scan.filters.contains(&tag_is("le", "0.5"))),
        "`{query}`: {}",
        plan.display_indent()
    );
}

/// A scalar comparison filters the selected field; grouping preserves names and keeps real tags.
#[tokio::test]
async fn native_fused_averaged_comparison_preserves_grouping_for_selected_field() {
    for (query, grouped, tags) in [
        (
            "max by(value)(avg_over_time(metric[2m]) > 1)",
            &["value"][..],
            &[][..],
        ),
        (
            r#"max by(value)(avg_over_time(metric{__field__="value"}[2m]) > 1)"#,
            &["value"][..],
            &[][..],
        ),
        (
            r#"max by(host,value)(avg_over_time(metric{__field__="value"}[2m]) > 1)"#,
            &["host", "value"][..],
            &["host"][..],
        ),
    ] {
        let plan =
            build_native_fused_plan_with_provider(query, true, native_two_value_field_provider())
                .await;
        assert_native_split_grouping(&plan, query, grouped);
        let mut expected_tags = tags.to_vec();
        expected_tags.push("__name__");
        let expected_columns = if query == "max by(value)(avg_over_time(metric[2m]) > 1)" {
            let expression = parser::parse(query).unwrap().to_string();
            let mut columns = vec![
                format!("{expression}.amount"),
                format!("{expression}.value"),
                "__name__".to_string(),
                "timestamp".to_string(),
            ];
            columns.sort();
            columns
        } else {
            expected_native_column_names(query, &expected_tags)
        };
        assert_eq!(
            expected_columns,
            sorted_column_names(&plan),
            "`{query}`: {}",
            plan.display_indent()
        );
    }
}

#[tokio::test]
async fn native_fused_aggregate_groups_by_value_and_time_index_labels() {
    for (query, grouped, tags) in [
        ("sum by (value) (metric)", &["value"][..], &[][..]),
        ("sum by (timestamp) (metric)", &["timestamp"][..], &[][..]),
        ("sum by (value) (rate(metric[2m]))", &["value"][..], &[][..]),
        (
            "sum by (value) (avg_over_time(metric[2m]) > bool 1)",
            &["value"][..],
            &[][..],
        ),
        (
            "sum by (value) (avg_over_time(metric[2m]) + 1)",
            &["value"][..],
            &[][..],
        ),
    ] {
        let provider = native_tables_provider(&[("metric", &["tag_0"], "timestamp", "value")]);
        let plan = build_native_fused_plan_with_provider(query, true, provider).await;
        assert_native_split_grouping(&plan, query, grouped);
        let expected_tags = tags.iter().copied().chain(["__name__"]).collect::<Vec<_>>();
        assert_eq!(
            expected_native_column_names(query, &expected_tags),
            sorted_column_names(&plan),
            "`{query}`: {}",
            plan.display_indent()
        );
    }
}

/// A `quantile` is native as the one `Complete` aggregate it can be.
///
/// Its answer is the φ-quantile of a group's whole sample set, so the runtime keeps the input and
/// answers from all of it once the input ends. The tree therefore carries one `Complete` aggregate
/// with the φ the query wrote and the grouping it named, and it carries it under a second aggregate
/// too: neither the split nor the segmentation cuts a `quantile` out, because it exports no state to
/// combine and a partition's quantile is not part of the group's.
#[tokio::test]
async fn native_fused_quantile_is_a_complete_aggregate() {
    for (query, quantile, grouped, columns) in [
        (
            "quantile(0.5, some_metric)",
            0.5f64,
            false,
            vec!["__name__", "quantile(0.5, some_metric)", "timestamp"],
        ),
        (
            "quantile(0.9, some_metric) by (tag_0)",
            0.9f64,
            true,
            vec![
                "__name__",
                "quantile by (tag_0) (0.9, some_metric)",
                "tag_0",
                "timestamp",
            ],
        ),
        (
            "sum(quantile(0.5, some_metric))",
            0.5f64,
            false,
            vec!["__name__", "sum(quantile(0.5, some_metric))", "timestamp"],
        ),
    ] {
        let plan = build_native_fused_plan(query, true).await;
        let display = plan.display_indent().to_string();
        let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("`{query}`: {display}"));
        // A quantile exports no state, so there is no split half for it: the statement is one
        // execution's work.
        assert!(find_final_split(&plan).is_none(), "`{query}`: {display}");
        let mut node = fused.tree().root();
        if query.starts_with("sum(") {
            // The outer fold reads the quantile's answer in the same execution, so the quantile is
            // the node below it rather than a boundary between two of them.
            let NativeExpr::Aggregate { input, op } = &node.expr else {
                panic!("`{query}`: the root is not the outer sum: {display}");
            };
            assert!(
                matches!(op.kind, AggregateKind::Sum) && op.stage == AggregateStage::Complete,
                "`{query}`: {display}"
            );
            node = input.as_ref();
        }
        let NativeExpr::Aggregate { input, op } = &node.expr else {
            panic!("`{query}`: the node is not an aggregate: {display}");
        };
        assert!(
            matches!(
                op.kind,
                AggregateKind::Quantile { quantile: value } if value.to_bits() == quantile.to_bits()
            ),
            "`{query}`: {display}"
        );
        assert_eq!(AggregateStage::Complete, op.stage, "`{query}`: {display}");
        assert_eq!(
            grouped,
            matches!(&op.group, Grouping::By(labels) if !labels.is_empty()),
            "`{query}`: {display}"
        );
        assert!(
            matches!(
                input.expr,
                NativeExpr::Instant { .. } | NativeExpr::Input(_)
            ),
            "`{query}`: the quantile reads the selection, cut or not: {display}"
        );
        // The quantile answers a float per group, under the fields and labels it read.
        assert_eq!(columns, sorted_column_names(&plan), "`{query}`");
    }
}

/// A `quantile` whose argument the query evaluates binds that argument beside the fold, and answers
/// per point.
///
/// Prometheus reads the parameter at every step, so `quantile(scalar(foo), m)` is not the quantile of
/// a number bound before the query ran: the tree holds one `Complete` fold with its argument as a
/// second operand, the fold's input first. Neither route splits it - a quantile exports no state to
/// combine and a partition's quantile is not part of the group's - and a constant written as an
/// expression stays the number it folds to, exactly as it was.
#[tokio::test]
async fn native_fused_quantile_reads_a_per_point_parameter() {
    // A constant the statement decides - a literal or arithmetic over literals - is bound on the
    // fold, so the tree keeps the constant path it always had.
    for (query, quantile) in [
        (
            "quantile(0.25 + 0.1 + 0.15, some_metric)",
            0.25 + 0.1 + 0.15,
        ),
        (
            "quantile(pi() / 4, some_metric)",
            std::f64::consts::PI / 4.0,
        ),
    ] {
        let plan = build_native_fused_plan(query, true).await;
        let display = plan.display_indent().to_string();
        let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("`{query}`: {display}"));
        let NativeExpr::Aggregate { op, .. } = &fused.tree().root().expr else {
            panic!("`{query}`: the folded constant left the constant path: {display}");
        };
        assert!(
            matches!(
                op.kind,
                AggregateKind::Quantile { quantile: value } if value.to_bits() == quantile.to_bits()
            ),
            "`{query}`: {:?}",
            op.kind
        );
    }

    // An argument the statement evaluates: the fold reads it once per grid point. The columns are
    // the grouping's either way, which is why the ungrouped statements publish no tag at all.
    for (query, tags, grouped) in [
        (
            "quantile(scalar(some_metric), some_metric)",
            &["__name__"][..],
            false,
        ),
        (
            "quantile(time() / 150 + 0.5, some_metric)",
            &["__name__"][..],
            false,
        ),
        (
            "quantile(scalar(some_metric), some_metric) by (tag_0)",
            &["__name__", "tag_0"][..],
            true,
        ),
    ] {
        let plan = build_native_fused_plan(query, true).await;
        let display = plan.display_indent().to_string();
        let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("`{query}`: {display}"));
        // A quantile exports no state, so there is no split half for it, with an argument or without.
        assert!(find_final_split(&plan).is_none(), "`{query}`: {display}");
        let NativeExpr::ParameterizedAggregate {
            input,
            op,
            parameter,
        } = &fused.tree().root().expr
        else {
            panic!("`{query}`: the root is not a per-point fold: {display}");
        };
        assert!(
            matches!(op.kind, AggregateKind::Quantile { .. })
                && op.stage == AggregateStage::Complete,
            "`{query}`: {display}"
        );
        assert_eq!(
            grouped,
            matches!(&op.group, Grouping::By(labels) if !labels.is_empty()),
            "`{query}`: {display}"
        );
        // The fold reads the vector, the argument the scalar expression beside it.
        assert!(
            matches!(
                input.expr,
                NativeExpr::Instant { .. } | NativeExpr::Input(_)
            ),
            "`{query}`: {display}"
        );
        assert!(
            matches!(parameter.output, NativeType::Scalar(_)),
            "`{query}`: the argument is not a scalar: {display}"
        );
        assert_eq!(
            // The value column the statement publishes is the expression it wrote, and the argument
            // adds no column of its own: a scalar carries no labels.
            expected_native_column_names(query, tags),
            sorted_column_names(&plan),
            "`{query}`"
        );
    }
}

/// A fold that reads its argument per point keeps the canonical boundary below it.
///
/// `label_replace` rewrites the label set two series can share, so the fragments it produces meet
/// at a canonical merge before anything folds them. The fold above that merge reads the whole
/// vector - a `quantile` answers from its group's whole sample set, with a `φ` the statement
/// evaluates or with a number bound on it - so it is a global consumer of the same kind the bound
/// fold is, and the segmentation has to read it as one: the fold is cut out as its own segment and
/// the merge below it keeps its own boundary. Read as a per-partition node instead, the whole
/// subtree would be cut over the scans in one go, and the label-set merge would run once per
/// partition with nothing above it to collect the pieces.
#[tokio::test]
async fn native_fused_nested_per_point_quantile_keeps_its_canonical_boundary() {
    let query = r#"quantile(time() / 2400, label_replace(some_metric, "tag_0", "same", "tag_0", ".*")) + 0"#;
    let plan = build_native_fused_plan(query, true).await;
    let display = plan.display_indent().to_string();
    fn segment_of(plan: &LogicalPlan) -> &FusedSeries {
        let LogicalPlan::Extension(Extension { node }) = plan else {
            panic!("a segment is an extension node");
        };
        node.as_any()
            .downcast_ref::<FusedSeries>()
            .expect("the extension is not a fused segment")
    }
    // The root is the pointwise rewrite, and what it reads is the fold as a segment of its own.
    let root = find_fused_series(&plan).unwrap_or_else(|| panic!("`{query}`: {display}"));
    let [fold] = root.children() else {
        panic!("`{query}`: the rewrite must read the fold and nothing else: {display}");
    };
    let fold = segment_of(fold);
    assert!(
        matches!(
            fold.tree().root().expr,
            NativeExpr::ParameterizedAggregate { .. }
        ),
        "`{query}`: the fold is not a segment of its own: {display}"
    );
    // Below the fold is the canonical boundary the label rewrite needs, as its own segment over the
    // scan it reads.
    let [producer] = fold.children() else {
        panic!("`{query}`: the fold must read the canonical boundary: {display}");
    };
    let producer = segment_of(producer);
    assert!(
        producer.is_canonical_producer()
            && matches!(producer.tree().root().expr, NativeExpr::Merge { .. }),
        "`{query}`: the label-set merge is not a boundary below the fold: {display}"
    );
    let [source] = producer.children() else {
        panic!("`{query}`: the producer must read the scan it merges: {display}");
    };
    assert!(
        find_fused_series(source).is_none(),
        "`{query}`: the producer reads the scan itself, not another segment: {display}"
    );
    assert!(find_final_split(&plan).is_none(), "`{query}`: {display}");
}

/// A `quantile` whose argument reads a second table still runs as one native execution.
///
/// The argument is a scalar expression over another metric, so the statement reads two tables: the
/// fold reads one and its argument the other, and one execution above both is what folds them.
#[tokio::test]
async fn native_fused_quantile_parameter_over_a_second_table() {
    let tables = [
        (DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string()),
        (DEFAULT_SCHEMA_NAME.to_string(), "other_metric".to_string()),
    ];
    let provider = || build_test_table_provider_with_tsid(&tables, 1, 1);
    let query = "quantile(scalar(some_metric), other_metric)";
    let plan = build_native_fused_plan_with_provider(query, true, provider().await).await;
    let display = plan.display_indent().to_string();
    let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("`{query}`: {display}"));
    assert_eq!(None, fused.binding().metric_name, "`{query}`: {display}");
    assert!(
        matches!(
            fused.tree().root().expr,
            NativeExpr::ParameterizedAggregate { .. }
        ),
        "`{query}`: {display}"
    );
    // The fold's input is bound first and its argument second, which is the order the sources are
    // read in, and the statement still reads both tables.
    assert_eq!(
        vec!["other_metric", "some_metric"],
        fused_input_metrics(&plan),
        "`{query}`: {display}"
    );
    assert!(find_final_split(&plan).is_none(), "`{query}`: {display}");
}

/// An argument that ranks its series plans natively.
///
/// `scalar()` hands the fold one value per grid point, so the `limitk` inside the argument ranks the
/// argument's own source. Its members follow the label hash, not the order a tree over more than
/// one input gathers them in, so the argument below pins that the old gate is gone rather than
/// bypassed.
///
/// The plan is asserted on the native attempt alone: the existing planner binds a `quantile`
/// argument only as a literal, so these trees have no other route - the statement is answered
/// natively or not at all.
#[tokio::test]
async fn native_fused_plans_a_quantile_over_a_ranked_argument() {
    let state = build_query_engine_state();
    for query in [
        // The argument keeps the series its label hash ranks first, the same one however two
        // gathered inputs arrive - and a statement Prometheus leaves to the engine.
        "quantile(scalar(limitk(1, some_metric)), other_metric)",
        // Neither fold reads its source in arrival order, so this shape was never the refusal's
        // subject: it is here to show the two are answered alike.
        "quantile(scalar(max by (tag_0) (some_metric)), other_metric)",
    ] {
        let tables = [
            (DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string()),
            (DEFAULT_SCHEMA_NAME.to_string(), "other_metric".to_string()),
        ];
        let stmt = build_eval_stmt(query);
        let mut planner = PromPlanner {
            table_provider: build_test_table_provider_with_tsid(&tables, 1, 1).await,
            ctx: PromPlannerContext::from_eval_stmt(&stmt).unwrap(),
            promql_annotations: None,
            native_fused: true,
            native_binary_offer: true,
        };
        let planned = planner
            .try_plan_native_fused(&stmt.expr, &state)
            .await
            .unwrap();
        assert!(
            planned.is_some(),
            "`{query}`: a selection the statement leaves to the engine is not refused: {}",
            planned
                .map(|plan| plan.display_indent().to_string())
                .unwrap_or_default()
        );
    }
}

/// A `quantile` over a histogram column folds it natively, exactly as `min` and `max` do.
///
/// The phi-quantile orders the samples it reads, so a histogram is one it cannot order: Prometheus
/// answers the quantile of the float samples of the group and skips the histogram ones, which the
/// legacy planner writes as the same drop-and-Float-NULL branch it gives `min`/`max`/`stddev`/
/// `stdvar` (`create_native_histogram_aggregate_expr`). The native fold therefore reads a histogram
/// where `min` reads one - it skips it the same way, and reports the same "ignored native histogram
/// samples" info at run time - so the admission lets it through instead of keeping the plan it had.
#[tokio::test]
async fn native_fused_quantile_over_a_histogram_folds_it_like_min() {
    let query = "quantile(0.5, some_metric)";
    let native = build_native_fused_plan_with_provider(
        query,
        true,
        build_test_native_histogram_table_provider("some_metric").await,
    )
    .await;
    let display = native.display_indent_schema().to_string();
    let fused = find_fused_series(&native)
        .unwrap_or_else(|| panic!("a quantile over a histogram left the route: {display}"));
    // The answer is one float per group, not a column carrying the histograms it skipped. The
    // column is named after the expression now, so the type is what says it is not a histogram.
    let float_fields = fused
        .schema()
        .fields()
        .iter()
        .filter(|field| field.data_type() == &ArrowDataType::Float64)
        .count();
    assert!(
        float_fields >= 1,
        "the quantile published no float column: {display}"
    );
    assert!(
        fused
            .schema()
            .fields()
            .iter()
            .all(|field| field.data_type() != &native_histogram_value_type().as_arrow_type()),
        "a quantile answers a float, not a histogram: {display}"
    );
    // The fold is the one `Complete` aggregate the quantile can be, reading the selection it was
    // written over.
    let NativeExpr::Aggregate { input, op } = &fused.tree().root().expr else {
        panic!("the fused root is not the quantile: {display}");
    };
    assert!(
        matches!(op.kind, AggregateKind::Quantile { .. }) && op.stage == AggregateStage::Complete,
        "{display}"
    );
    assert!(
        matches!(
            input.expr,
            NativeExpr::Instant { .. } | NativeExpr::Input(_)
        ),
        "the quantile reads the selection: {display}"
    );
    // The statement is planned as `min` is: the same columns, one float per group, over the same
    // labels and timestamps.
    let like_min = build_native_fused_plan_with_provider(
        "min(some_metric)",
        true,
        build_test_native_histogram_table_provider("some_metric").await,
    )
    .await;
    assert!(
        find_fused_series(&like_min).is_some(),
        "min over a histogram stopped folding natively: {}",
        like_min.display_indent()
    );
    // The columns are named after their expressions now, so the shape is what says the two are
    // planned alike: one float value column beside the name and the timestamp.
    let column_types = |plan: &LogicalPlan| {
        let mut types: Vec<_> = plan
            .schema()
            .fields()
            .iter()
            .map(|field| (field.name().clone(), field.data_type().clone()))
            .collect();
        types.sort_by(|a, b| a.0.cmp(&b.0));
        types.into_iter().map(|(_, ty)| ty).collect::<Vec<_>>()
    };
    assert_eq!(
        column_types(&native),
        column_types(&like_min),
        "a quantile over a histogram is planned like min: {display}"
    );
    // The route is the setting's doing, which is what the refusal above used to hide.
    let without_flag = build_native_fused_plan_with_provider(
        query,
        false,
        build_test_native_histogram_table_provider("some_metric").await,
    )
    .await;
    assert!(
        find_fused_series(&without_flag).is_none(),
        "the existing planner does not use the native route: {}",
        without_flag.display_indent()
    );
}

/// A `quantile` is never folded once per partition, whatever shape the table behind it has.
///
/// The split is the route that answers an aggregate per partition and merges the state, so a
/// `quantile` - whose state is its group's sample set - has no split half anywhere: `check_cut`
/// declines the kind, and the tree itself refuses a `Partial` or `Final` one. What runs instead is a
/// single `Complete` fold above the per-series prefixes. A table partitioned on a tag keeps every
/// series whole in one region; a table that splits one series across regions is read through a raw
/// source that reconciles its fragments, so the fold still sees whole series. Both shapes are
/// asserted here, because "one fold, never one per partition" is the invariant and "falls back" is
/// not: gathering the whole vector into one execution is not folding it by partition.
#[tokio::test]
async fn native_fused_quantile_is_never_folded_per_partition() {
    for partition_key_indices in [vec![0], vec![1]] {
        let query = "quantile(0.5, some_metric)";
        let plan = build_native_fused_plan_with_provider(
            query,
            true,
            native_engine_provider(partition_key_indices.clone()).await,
        )
        .await;
        // `display_indent_schema` still renders the statement, which is what the last assertion
        // below reads; `display_indent` now shows only the plan lines #10202 introduced.
        let display = plan.display_indent_schema().to_string();
        assert!(
            find_fused_series(&plan).is_some(),
            "partition on {partition_key_indices:?}: {display}"
        );
        // No `Final` over a `Partial`: a quantile has no state to export, so the fold is one node's
        // work over the whole vector rather than one per partition.
        assert!(
            find_final_split(&plan).is_none(),
            "partition on {partition_key_indices:?}: the quantile must not be split: {display}"
        );
        // The fold is above the prefixes: the node that holds it reads a segment rather than the
        // scan, and the tree still shows the quantile the statement wrote rather than a fold of
        // something else.
        assert!(
            display.contains("Aggregate: quantile 0.5"),
            "partition on {partition_key_indices:?}: {display}"
        );
    }
}

/// A fold beside an independent selector is two occurrences, so each reads its own source and the
/// operation runs above both. A scalar over the second occurrence requires the whole vector and
/// therefore gathers the inputs before evaluation.
#[tokio::test]
async fn native_fused_aggregate_above_an_independent_selector_is_admitted() {
    for query in [
        "sum(some_metric) / some_metric",
        "some_metric + sum(some_metric)",
        "sum(some_metric) / scalar(some_metric)",
    ] {
        let native = build_native_fused_plan(query, true).await;
        let fused = find_fused_series(&native).unwrap_or_else(|| panic!("`{query}`: {native}"));
        assert_eq!(2, fused.inputs().len(), "`{query}`: {native}");
        assert_eq!(
            vec!["some_metric".to_string(), "some_metric".to_string()],
            fused_input_metrics(&native),
            "`{query}`: each selector occurrence reads its own source: {native}"
        );
        if query.contains("scalar(") {
            assert!(
                matches!(
                    input_locality(fused.tree().root()),
                    InputLocality::SinglePartition
                ),
                "`{query}`: scalar() must see the whole vector: {native}"
            );
        }
        assert!(
            find_final_split(&native).is_none(),
            "`{query}`: a tree over two inputs is not a one-input split: {native}"
        );
        let without_flag = build_native_fused_plan(query, false).await;
        assert!(
            !without_flag
                .display_indent()
                .to_string()
                .contains("FusedSeries"),
            "`{query}` takes the native plan only when it is enabled: {without_flag}"
        );
    }
}

/// Suffixes whose answers need the whole vector cannot fuse into a partition-local `Final`, so
/// the split declines them: it neither exports aggregate state nor runs a `Final` aggregate.
/// A second aggregate, and a selection whose answer is an order or a first-`k` of the whole
/// evaluated vector, cannot be answered from a partition's groups alone. Classic histogram
/// functions, by contrast, route all buckets of a histogram to the same owner.
///
/// What they fall back to is not asserted: the segmentation route answers some of them, and the
/// point is only that none of them becomes a split.
#[tokio::test]
async fn native_fused_split_declines_a_whole_vector_suffix() {
    for (suffix, declined, splits) in [
        // A second fold over the merged values would have to become its own state split.
        (
            "a second aggregate",
            "sum(avg(some_metric) by (tag_0))",
            "avg(some_metric) by (tag_0)",
        ),
        (
            "limitk",
            "limitk(1, sum by (tag_0) (some_metric))",
            "sum by (tag_0) (some_metric)",
        ),
        (
            "sort",
            "sort(sum by (tag_0) (some_metric))",
            "sum by (tag_0) (some_metric)",
        ),
    ] {
        // The control first: the same fold without the suffix is a split, so the refusal below is
        // about the suffix and not about a fold this route never takes.
        let control = build_native_fused_plan(splits, true).await;
        assert!(
            find_final_split(&control).is_some(),
            "{suffix}: `{splits}` must still split, or the refusal proves nothing: {}",
            control.display_indent()
        );

        let declined_plan = build_native_fused_plan(declined, true).await;
        assert!(
            find_final_split(&declined_plan).is_none(),
            "{suffix}: `{declined}` must not split: {}",
            declined_plan.display_indent()
        );
    }
}

/// A histogram suffix runs after the Final aggregate, with all of each histogram's buckets routed
/// together rather than distributed by `le`.
#[tokio::test]
async fn native_fused_histogram_above_aggregate_splits_with_bucket_routing() {
    let query = "histogram_quantile(0.99, sum by (le) (rate(m[5m])))";
    let plan = build_native_fused_plan_with_provider(
        query,
        true,
        native_classic_histogram_provider().await,
    )
    .await;
    let display = plan.display_indent().to_string();
    let final_node = find_final_split(&plan)
        .unwrap_or_else(|| panic!("`{query}` must split into Partial and Final: {display}"));
    // Only the Final node over state publishes this suffix, so the plan's own text pins it.
    assert!(
        display.contains(
            "FusedSeries: (state routing: canonical labels except [\"le\", \"__name__\", \"__type__\", \"__unit__\"])"
        ),
        "`{query}`: {display}"
    );
    let NativeExpr::Vector {
        input,
        op: BoundVectorOp::Histogram(_),
    } = &final_node.tree().root().expr
    else {
        panic!("`{query}`: histogram must run above Final: {display}");
    };
    assert!(
        matches!(&input.expr, NativeExpr::Aggregate { op, .. } if op.stage == AggregateStage::Final),
        "`{query}`: histogram must read the Final aggregate: {display}"
    );
    let partial = partial_below(final_node)
        .unwrap_or_else(|| panic!("`{query}`: Final must read a Partial producer: {display}"));
    assert!(
        matches!(&partial.tree().root().expr, NativeExpr::Aggregate { op, .. } if op.stage == AggregateStage::Partial),
        "`{query}`: producer must export Partial state: {display}"
    );
}

#[tokio::test]
async fn native_fused_label_rewrite_above_a_histogram_fold_splits() {
    let fold = "sum without (host) (rate(m[5m]))";
    let above =
        format!(r#"label_replace(histogram_quantile(0.99, {fold}), "route", "$1", "le", "(.*)")"#);
    let plan = build_native_fused_plan_with_provider(
        &above,
        true,
        native_classic_histogram_provider().await,
    )
    .await;
    let display = plan.display_indent().to_string();
    let final_node =
        find_final_split(&plan).unwrap_or_else(|| panic!("`{above}` must split: {display}"));
    let NativeExpr::Map { input, .. } = &final_node.tree().root().expr else {
        panic!("`{above}`: the rewrite runs above the folded answer: {display}");
    };
    assert!(
        matches!(
            &input.expr,
            NativeExpr::Vector {
                op: BoundVectorOp::Histogram(_),
                ..
            }
        ),
        "`{above}`: the rewrite reads the histogram function: {display}"
    );

    let below =
        format!(r#"histogram_quantile(0.99, label_replace({fold}, "route", "$1", "le", "(.*)"))"#);
    let plan = build_native_fused_plan_with_provider(
        &below,
        true,
        native_classic_histogram_provider().await,
    )
    .await;
    assert!(
        find_final_split(&plan).is_none(),
        "`{below}` must not split: {}",
        plan.display_indent()
    );
}

/// The native route can plan a reversed clamp range without consulting the existing planner,
/// which has no clamp kernel.
#[tokio::test]
async fn native_fused_clamp_reversed_bounds_are_planned_natively() {
    let native = build_native_fused_plan("sum(clamp(some_metric, 2, 1))", true).await;
    assert!(find_fused_series(&native).is_some(), "{native}");
}

/// Native planning derives aggregate schema from the compiled tree, admitting clamp with an exact
/// native output schema while the legacy planner continues to reject this function.
#[tokio::test]
async fn native_fused_clamp_aggregate_is_admitted() {
    let query = "sum(clamp(m, 1, 2))";
    let make_provider = || {
        let catalog = MemoryCatalogManager::with_default_setup();
        catalog
            .register_table_sync(RegisterTableRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: "m".to_string(),
                table_id: 3_001,
                table: operator_metric_table_with_engine(
                    "m",
                    3_001,
                    "a",
                    None,
                    DirectOrValue::Float64(0.5),
                    NATIVE_ENGINE,
                ),
            })
            .unwrap();
        DfTableSourceProvider::new(
            catalog,
            false,
            QueryContext::arc(),
            DummyDecoder::arc(),
            false,
        )
    };
    let state = build_query_engine_state();
    let provider = make_provider();
    let plan = PromPlanner::stmt_to_plan_with_annotations(
        provider,
        &operator_eval_stmt(query),
        &state,
        None,
        true,
    )
    .await
    .unwrap();
    assert!(
        find_final_split(&plan).is_some(),
        "{}",
        plan.display_indent()
    );
    let mut native_names = plan
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect::<Vec<_>>();
    native_names.sort();
    assert_eq!(
        expected_native_column_names(query, &["__name__"]),
        native_names
    );

    let legacy_provider = make_provider();
    let legacy_result = PromPlanner::stmt_to_plan_with_annotations(
        legacy_provider,
        &operator_eval_stmt(query),
        &state,
        None,
        false,
    )
    .await;
    assert!(
        legacy_result
            .unwrap_err()
            .to_string()
            .contains("Unsupported expr type: clamp"),
        "with the native flag off, legacy planning must still reject clamp"
    );
}

/// A label rewrite is planned natively on every shape below and declares the label it writes.
///
/// Two series the rewrite puts under one label set are refused at runtime where they share a point,
/// as Prometheus does; `a_label_rewrite_relabels_series_and_refuses_a_shared_point`
/// (`promql/src/native/execute/tests.rs`) pins that refusal.
#[tokio::test]
async fn native_fused_label_rewrites_plan_natively() {
    for query in [
        // The rewrite at the statement root...
        r#"label_replace(some_metric, "newlabel", "$1", "tag_0", "(.*)")"#,
        r#"label_join(some_metric, "newlabel", "-", "tag_0", "tag_0")"#,
        // ... and below another call, which is the same shape one level deeper.
        r#"abs(label_replace(some_metric, "newlabel", "$1", "tag_0", "(.*)"))"#,
        r#"abs(label_join(some_metric, "newlabel", "-", "tag_0", "tag_0"))"#,
        // A rewrite that meets the same metric again is admitted too: what the runtime refuses is
        // two series under one label set, not the shape, and the refusal is the Prometheus answer.
        r#"label_replace(some_metric, "newlabel", "$1", "tag_0", "(.*)") + on(newlabel) some_metric"#,
        r#"label_join(some_metric, "newlabel", "-", "tag_0", "tag_0") + some_metric"#,
    ] {
        let native = build_native_fused_plan(query, true).await;
        let display = native.display_indent().to_string();
        let fused = find_fused_series(&native).unwrap_or_else(|| {
            panic!("`{query}` is a point-wise rewrite the native route admits: {display}")
        });
        assert!(
            fused
                .schema()
                .fields()
                .iter()
                .any(|field| field.name() == "newlabel"),
            "`{query}` must declare the rewritten label: {display}"
        );
        let without_flag = build_native_fused_plan(query, false).await;
        assert_ne!(
            display,
            without_flag.display_indent().to_string(),
            "`{query}` must use the native plan only when it is enabled"
        );
    }
}

/// A `__name__` destination is native-only: the existing planner refuses the destination outright,
/// so the only plan that can answer it is this one. What it must get right is which rewrites publish
/// the name as a column and which leave the output without one.
#[tokio::test]
async fn native_fused_metric_name_rewrites_publish_or_drop_the_name() {
    for (query, keeps_name) in [
        // The rewrite at the statement root, and a join that writes a value into the name.
        (
            r#"label_replace(some_metric, "__name__", "same", "__name__", "(.*)")"#,
            true,
        ),
        (r#"label_join(some_metric, "__name__", "-", "tag_0")"#, true),
        // A delete-only rewrite of a scan that publishes no name column publishes none.
        (
            r#"label_replace(some_metric, "__name__", "", "__name__", "(.*)")"#,
            false,
        ),
        (r#"label_join(some_metric, "__name__", "-")"#, false),
        // A kernel above the rewrite computes a value of its own and drops the name with it.
        (
            r#"abs(label_replace(some_metric, "__name__", "same", "__name__", "(.*)"))"#,
            false,
        ),
        (
            r#"histogram_count(label_replace(some_metric, "__name__", "same", "__name__", "(.*)"))"#,
            false,
        ),
        (
            r#"timestamp(label_replace(some_metric, "__name__", "same", "__name__", "(.*)"))"#,
            false,
        ),
        // A fresh name above a dropped one is a new label, and still becomes a column.
        (
            r#"label_replace(abs(some_metric), "__name__", "same", "__name__", "(.*)")"#,
            true,
        ),
    ] {
        let plan = build_native_fused_plan(query, true).await;
        let display = plan.display_indent().to_string();
        let fused = find_fused_series(&plan)
            .unwrap_or_else(|| panic!("`{query}` must run natively: {display}"));
        // The rows layout declares the per-row name column on every answer; a rewrite that drops
        // the name leaves it null instead of removing it.
        assert!(
            plan.schema()
                .fields()
                .iter()
                .any(|field| field.name() == METRIC_NAME),
            "`{query}`: every rows answer declares the name column: {display}"
        );
        // What the rewrite decides is whether the tree publishes a name at all, which is the tag
        // list the walk derives for the root - the column above is appended after that.
        let tags = promql::native::plan::fused_output_tags(
            fused.tree().root(),
            &[fused.binding().tags.clone()],
        )
        .unwrap_or_else(|| panic!("`{query}`: the tree derives its output tags: {display}"));
        assert_eq!(
            tags.iter().any(|tag| tag == METRIC_NAME),
            keeps_name,
            "`{query}`: {display}"
        );
    }
}

/// A rewrite of the metric name over a discovered selector writes a label the source declares, so
/// two metrics whose ordinary labels are equal are collected by the canonical boundary.
#[tokio::test]
async fn native_metric_discovery_name_rewrite_canonicalizes_by_name() {
    let plan = build_native_fused_plan_with_provider(
        r#"label_replace({tag_0="x"}, "__name__", "same", "__name__", "(.*)")"#,
        true,
        metric_discovery_provider(&["alpha_total", "beta_total"]).await,
    )
    .await;
    let display = plan.display_indent().to_string();
    assert!(
        plan.schema()
            .fields()
            .iter()
            .any(|field| field.name() == METRIC_NAME),
        "the rewritten name is a column of the answer: {display}"
    );
    let fused = find_fused_series(&plan).expect("fused plan");
    assert!(
        fused.children().iter().any(|child| matches!(
            child,
            LogicalPlan::Extension(Extension { node })
                if node
                    .as_any()
                    .downcast_ref::<FusedSeries>()
                    .is_some_and(FusedSeries::is_canonical_producer)
        )),
        "the name rewrite runs through a canonical boundary: {display}"
    );
}

/// A `__field__` operand beside a scalar-multiplied one keeps the matcher it was written with, and
/// the scan it binds projects the field it names.
///
/// The matcher is not propagated into the operand beside it (see `matching_filters::propagate`).
#[tokio::test]
async fn native_fused_rewritten_scalar_operand_uses_rewritten_field_columns() {
    let query = r#"(some_metric * 2) / on(tag_0) some_metric{tag_0="x",__field__="field_0"}"#;
    let plan = build_native_fused_plan(query, true).await;
    let display = plan.display_indent().to_string();
    let scans = table_scans(&plan);
    assert_eq!(2, scans.len(), "one scan per operand: {display}");
    assert_eq!(
        1,
        scans
            .iter()
            .filter(|scan| scan.filters.contains(&tag_0_is_x()))
            .count(),
        "the matcher filters the scan of the operand that states it and no other: {display}"
    );
    assert_eq!(
        Some(vec!["field_0"]),
        scan_projected_field_names(&plan),
        "the narrowed scan reads the selected field: {display}"
    );
}

/// A `__field__` operand of a composition plans natively: the selection is the scan's projection.
#[tokio::test]
async fn native_field_selector_operand_of_a_composition_plans_natively() {
    for query in [
        r#"(some_metric * 2) / on(tag_0) some_metric{tag_0="x",__field__="field_0"}"#,
        r#"absent(vector(1)) + on(tag_0) some_metric{tag_0="x",__field__="field_0"}"#,
    ] {
        let provider = native_field_selector_provider().await;
        let native = build_native_fused_plan_with_provider(query, true, provider).await;
        let display = native.display_indent().to_string();
        assert!(
            count_fused_nodes(&native) > 0,
            "`{query}` keeps the existing plan instead of running natively: {display}"
        );
        assert!(
            !display.contains("PromSeriesNormalize"),
            "`{query}` reads through a native node and not the existing normalization: {display}"
        );
        assert_eq!(
            Some(vec!["field_0"]),
            scan_projected_field_names(&native),
            "`{query}`: {display}"
        );

        let legacy = build_native_fused_plan_with_provider(
            query,
            false,
            native_field_selector_provider().await,
        )
        .await;
        assert_eq!(
            value_field_count(&native),
            value_field_count(&legacy),
            "`{query}` publishes the fields the existing plan publishes: {}",
            legacy.display_indent()
        );
    }
}

/// A `__field__` matcher selects what a native selector reads, under every operator the existing
/// plan supports, and in the same field order.
#[tokio::test]
async fn native_field_selector_reads_the_fields_it_names() {
    for (query, expected) in [
        (r#"some_metric{__field__="field_1"}"#, vec!["field_1"]),
        (
            r#"some_metric{__field__!="field_1"}"#,
            vec!["field_0", "field_2"],
        ),
        (
            r#"some_metric{__field__=~"field_(0|2)"}"#,
            vec!["field_0", "field_2"],
        ),
        (r#"some_metric{__field__!~"field_(0|2)"}"#, vec!["field_1"]),
        // The fields keep the table's order, whatever order the matchers are stated in.
        (
            r#"some_metric{__field__="field_2", __field__="field_0"}"#,
            vec!["field_0", "field_2"],
        ),
        // A `=~` that matches no field keeps every field, as the existing plan does.
        (
            r#"some_metric{__field__=~"nope.*"}"#,
            vec!["field_0", "field_1", "field_2"],
        ),
    ] {
        let native = build_native_fused_plan_with_provider(
            query,
            true,
            native_field_selector_provider().await,
        )
        .await;
        let display = native.display_indent().to_string();
        assert_eq!(
            Some(expected),
            scan_projected_field_names(&native),
            "`{query}`: {display}"
        );
        let legacy = build_native_fused_plan_with_provider(
            query,
            false,
            native_field_selector_provider().await,
        )
        .await;
        assert_eq!(
            value_field_count(&native),
            value_field_count(&legacy),
            "`{query}` publishes the fields the existing plan publishes: {}",
            legacy.display_indent()
        );
    }

    // A matcher naming a column the table does not carry is an error in the existing plan, and a
    // selection that keeps no field has no value to read: both refuse the statement with the cause
    // they name.
    for (query, refusal) in [
        (
            r#"some_metric{__field__="nonexistent"}"#,
            "field_selector_names_a_column_the_table_lacks",
        ),
        (
            r#"some_metric{__field__!="nonexistent"}"#,
            "field_selector_names_a_column_the_table_lacks",
        ),
        (
            r#"some_metric{__field__="field_0", __field__!="field_0"}"#,
            "selector_reads_no_field",
        ),
    ] {
        assert_eq!(
            refusal,
            native_decline_reason(query, native_field_selector_provider().await).await,
            "`{query}` has no field selection this route can state"
        );
    }
}

/// A selector's `or` alternatives are one predicate on the one scan below the node, so a series both
/// groups keep is read once.
#[tokio::test]
async fn native_alternatives_read_as_one_scan() {
    for (statement, expected) in [
        (
            r#"some_metric{tag_1="a", tag_0="x" or tag_0="y"}"#,
            tag_is("tag_1", "a")
                .and(tag_is("tag_0", "x"))
                .or(tag_is("tag_0", "y")),
        ),
        (
            r#"some_metric{tag_1="a", tag_0="x" or tag_1="a", tag_0="y"}"#,
            tag_is("tag_1", "a")
                .and(tag_is("tag_0", "x"))
                .or(tag_is("tag_1", "a").and(tag_is("tag_0", "y"))),
        ),
        (
            r#"rate(some_metric{tag_1="a", tag_0="x" or tag_0="y"}[5m])"#,
            tag_is("tag_1", "a")
                .and(tag_is("tag_0", "x"))
                .or(tag_is("tag_0", "y")),
        ),
    ] {
        let native =
            build_native_fused_plan_with_provider(statement, true, native_two_tag_provider().await)
                .await;
        let display = native.display_indent().to_string();
        assert!(
            find_fused_series(&native).is_some(),
            "`{statement}` keeps the existing plan: {display}"
        );
        let scans = table_scans(&native);
        assert_eq!(
            1,
            scans.len(),
            "`{statement}` reads one scan, not one per alternative: {display}"
        );
        assert!(
            scans[0].filters.contains(&expected),
            "`{statement}`: the alternatives are one disjunction: {display} / {:?}",
            scans[0].filters
        );
    }

    // Alternatives that read the same field are one selection, whatever rows each keeps.
    let native = build_native_fused_plan_with_provider(
        r#"some_metric{__field__="field_0", tag_0="x" or __field__="field_0", tag_0="y"}"#,
        true,
        native_field_selector_provider().await,
    )
    .await;
    assert_eq!(
        Some(vec!["field_0"]),
        scan_projected_field_names(&native),
        "`__field__` alternatives that agree read the field they name: {}",
        native.display_indent()
    );

    // Alternatives that name different tables read two tables, which one scan cannot state.
    let provider = build_test_table_provider_with_options(
        &[
            (DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string()),
            (DEFAULT_SCHEMA_NAME.to_string(), "other_metric".to_string()),
        ],
        1,
        1,
        vec![],
        ConcreteDataType::timestamp_millisecond_datatype(),
        false,
        ConcreteDataType::float64_datatype(),
        NATIVE_ENGINE,
    )
    .await;
    assert_eq!(
        "or_matchers_name_different_tables",
        native_decline_reason(
            r#"{__name__="some_metric" or __name__="other_metric"}"#,
            provider
        )
        .await,
        "a cross-table alternative has no one scan to read"
    );
}

/// Alternatives one scan cannot answer as they are written are refused: a single scan reads one
/// field list, and one table, for every alternative.
#[tokio::test]
async fn native_alternatives_one_scan_cannot_answer_are_refused() {
    for (statement, refusal) in [
        // Alternatives that read different fields: one projection cannot keep them apart.
        (
            r#"some_metric{__field__="field_0", tag_0="x" or __field__="field_1", tag_0="y"}"#,
            "or_alternatives_select_different_fields",
        ),
        (
            r#"some_metric{__field__="field_0", tag_0="x" or __field__="field_1"}"#,
            "or_alternatives_select_different_fields",
        ),
        // An alternative that names no field reads the whole table's.
        (
            r#"some_metric{__field__="field_0", tag_0="x" or tag_0="y"}"#,
            "or_alternatives_select_different_fields",
        ),
        (
            r#"some_metric{__field__="field_0" or __field__="field_2"}"#,
            "or_alternatives_select_different_fields",
        ),
        // An alternative that names a table would have one scan read it for its siblings too.
        (
            r#"some_metric{__schema__="secret", tag_0="x" or tag_0="y"}"#,
            "or_alternatives_name_a_table",
        ),
        (
            r#"some_metric{__database__="secret", tag_0="x" or tag_0="y"}"#,
            "or_alternatives_name_a_table",
        ),
        (
            r#"{__name__="some_metric", tag_0="x" or tag_0="y"}"#,
            "or_alternatives_name_a_table",
        ),
    ] {
        assert_eq!(
            refusal,
            native_decline_reason(statement, native_field_selector_provider().await).await,
            "`{statement}` is refused: one scan cannot state it"
        );
    }
}

/// A text column is not a value kind: it reaches the route as a label the raw scan binds from the
/// primary key, or as a column that has no place here at all.
#[tokio::test]
async fn native_text_columns_are_not_value_kinds() {
    // A table that keys by its text column reads a value field of its own.
    let keyed = r#"some_metric{tag_0="x"}"#;
    take_reported_decline();
    let native = build_native_fused_plan_with_provider(
        keyed,
        true,
        build_test_text_field_table_provider(true).await,
    )
    .await;
    assert_eq!(
        None,
        take_reported_decline(),
        "a text column the table keys by is a label, not a value kind: {}",
        native.display_indent()
    );
    assert!(
        find_fused_series(&native).is_some(),
        "the keyed text column is a label and the value column beside it is read: {}",
        native.display_indent()
    );

    // Nothing binds an unkeyed text column as a label, and no raw frame carries it.
    for (query, refusal) in [
        ("some_metric", "text_field_is_not_a_table_key"),
        (
            r#"some_metric{__field__="text_field"}"#,
            "field_selector_names_a_text_column",
        ),
    ] {
        assert_eq!(
            refusal,
            native_decline_reason(query, build_test_text_field_table_provider(false).await).await,
            "`{query}` has no value column this route reads"
        );
    }

    // A table whose only field column is text reads no value, and says which column it cannot read.
    assert_eq!(
        "text_field_is_not_a_table_key",
        native_decline_reason("some_metric", build_test_text_only_table_provider().await).await,
        "a text-only table has no value column this route reads"
    );
}

/// A row matcher over a column the selection does not read is refused.
///
/// The route projects the fields first, so the column the matcher names is not there to compare: it
/// would read as the empty label instead.
#[tokio::test]
async fn native_row_matcher_over_a_column_outside_the_selection_is_refused() {
    for row_source in [false, true] {
        for query in [
            r#"some_metric{__field__="val", status="ready"}"#,
            r#"some_metric{__field__="val", status="ready" or __field__="val", status="pending"}"#,
        ] {
            assert_eq!(
                "field_selector_and_row_matcher_need_different_columns",
                native_decline_reason(
                    query,
                    build_test_unread_text_column_table_provider(row_source).await
                )
                .await,
                "`{query}` (row_source={row_source}) needs a column its selection drops"
            );
        }

        // A label the table does not carry is the empty label Prometheus compares against.
        let query = r#"some_metric{__field__="val", status_missing="ready"}"#;
        take_reported_decline();
        let native = build_native_fused_plan_with_provider(
            query,
            true,
            build_test_unread_text_column_table_provider(row_source).await,
        )
        .await;
        assert_eq!(
            None,
            take_reported_decline(),
            "`{query}` (row_source={row_source}): {}",
            native.display_indent()
        );
        assert!(
            find_fused_series(&native).is_some(),
            "`{query}` runs natively: {}",
            native.display_indent()
        );
    }
}

#[tokio::test]
async fn native_fused_preparation_decline_is_an_error() {
    let query = "absent(vector(1)) + on(tag_0) some_metric";
    assert_eq!(
        "text_field_is_not_a_table_key",
        native_decline_reason(query, build_test_text_field_table_provider(false).await).await,
        "a `Utf8` field is no value column of the node, so the operand refuses the statement"
    );
}

/// A subquery is planned natively: it is a window over an evaluated input, which the split and
/// the segment machinery both understand, so it no longer keeps the existing plan.
#[tokio::test]
async fn native_fused_subquery_plans_natively() {
    for query in [
        "rate(some_metric[5m:1m])",
        "rate(rate(some_metric[5m:1m])[10m:1m])",
    ] {
        let plan = build_native_fused_plan(query, true).await;
        let display = plan.display_indent().to_string();
        assert!(display.contains("FusedSeries"), "{query}: {display}");
    }
}

/// The flag off: no statement is offered to the native route at all.
#[tokio::test]
async fn native_fused_flag_off_keeps_the_existing_plan() {
    let plan = build_native_fused_plan("rate(some_metric[5m])", false).await;

    let display = plan.display_indent().to_string();
    assert!(!display.contains("FusedSeries"), "{display}");
    assert!(display.contains("PromRangeManipulate"), "{display}");
}

/// The native selector scan is bounded to the range selector window, not the table retention.
#[tokio::test]
async fn native_fused_rate_scan_has_bounded_time_filter() {
    let plan = build_native_fused_plan("rate(some_metric[5m])", true).await;
    let display = plan.display_indent().to_string();

    assert!(
        display.contains("timestamp > TimestampMillisecond(-300000, None)")
            && display.contains("timestamp <= TimestampMillisecond(100000000, None)"),
        "native scan should include the bounded five-minute statement window: {display}"
    );
}

/// An anchored native range scan uses the anchor, while preserving the outer statement window.
#[tokio::test]
async fn native_fused_offset_rate_scan_uses_offset_window_bounds() {
    let plan = build_native_fused_plan("rate(some_metric[5m] offset 10s)", true).await;
    let display = plan.display_indent().to_string();

    assert!(
        display.contains("timestamp > TimestampMillisecond(-310000, None)")
            && display.contains("timestamp <= TimestampMillisecond(99990000, None)"),
        "native scan should account for the selector offset: {display}"
    );
}

#[tokio::test]
async fn native_fused_anchored_rate_scan_uses_anchor_bounds() {
    let plan = build_native_fused_plan("rate(some_metric[5m] @ 300)", true).await;
    let display = plan.display_indent().to_string();

    assert!(
        display.contains("timestamp > TimestampMillisecond(0, None)")
            && display.contains("timestamp <= TimestampMillisecond(300000, None)"),
        "native scan should cover the five-minute window ending at the anchor: {display}"
    );
}

#[tokio::test]
async fn native_fused_instant_anchor_reaches_scan_and_runtime() {
    let plan = build_native_fused_plan("some_metric @ 300000 offset 1m", true).await;
    let fused = find_fused_series(&plan).expect("the plan holds a native node");
    let promql::native::plan::NativeExpr::Instant { op, .. } = &fused.tree().root().expr else {
        panic!("anchored selector did not compile to an instant node");
    };
    assert_eq!(op.at_ms, Some(300_000_000));
    assert_eq!(op.offset_ms, 60_000);
    let display = plan.display_indent().to_string();
    assert!(
        display.contains("timestamp > TimestampMillisecond(299939000, None)")
            && display.contains("timestamp <= TimestampMillisecond(299940000, None)"),
        "native scan should cover the anchored instant and lookback outside the statement range: {display}"
    );
}

#[tokio::test]
async fn single_abs() {
    do_single_instant_function_call("abs", "abs").await;
}

/// The plan `fn_name` builds above `some_metric{tag_0!="bar"}`, whose own plan
/// `do_single_instant_function_call` pins.
async fn plan_above_selector(fn_name: &str) -> String {
    let plan = indie_query_plan(&format!(r#"{fn_name}(some_metric{{tag_0!="bar"}})"#)).await;
    plan.lines()
        .take_while(|line| !line.trim_start().starts_with("PromInstantManipulate:"))
        .collect::<Vec<_>>()
        .join("\n")
}

#[tokio::test]
async fn single_absent() {
    assert_eq!(
        plan_above_selector("absent").await,
        "PromAbsent: start=0, end=100000000, step=5000 [timestamp:Timestamp(ms);N, field_0:Float64;N]\
            \n  Sort: some_metric.timestamp ASC NULLS LAST [timestamp:Timestamp(ms), first_value(some_metric.field_0):Float64;N]\
            \n    Aggregate: groupBy=[[some_metric.timestamp]], aggr=[[first_value(some_metric.field_0)]] [timestamp:Timestamp(ms), first_value(some_metric.field_0):Float64;N]"
    );
}

#[tokio::test]
async fn single_ceil() {
    do_single_instant_function_call("ceil", "ceil").await;
}

#[tokio::test]
async fn single_exp() {
    do_single_instant_function_call("exp", "exp").await;
}

#[tokio::test]
async fn single_ln() {
    do_single_instant_function_call("ln", "ln").await;
}

#[tokio::test]
async fn single_log2() {
    do_single_instant_function_call("log2", "log2").await;
}

#[tokio::test]
async fn single_log10() {
    do_single_instant_function_call("log10", "log10").await;
}

#[tokio::test]
async fn single_scalar() {
    assert_eq!(
        plan_above_selector("scalar").await,
        "ScalarCalculate: tags=[\"tag_0\"] [timestamp:Timestamp(ms), scalar(field_0):Float64;N]"
    );
}

#[tokio::test]
async fn single_sgn() {
    do_single_instant_function_call("sgn", "signum").await;
}

#[tokio::test]
async fn single_sort() {
    assert_eq!(
        plan_above_selector("sort").await,
        "Sort: field_0 ASC NULLS FIRST [timestamp:Timestamp(ms), field_0:Float64;N, tag_0:Utf8]\
            \n  Filter: field_0 IS NOT NULL [timestamp:Timestamp(ms), field_0:Float64;N, tag_0:Utf8]\
            \n    Projection: some_metric.timestamp, some_metric.field_0 AS field_0, some_metric.tag_0 [timestamp:Timestamp(ms), field_0:Float64;N, tag_0:Utf8]"
    );
}

#[tokio::test]
async fn single_sort_desc() {
    assert_eq!(
        plan_above_selector("sort_desc").await,
        "Sort: field_0 DESC NULLS FIRST [timestamp:Timestamp(ms), field_0:Float64;N, tag_0:Utf8]\
            \n  Filter: field_0 IS NOT NULL [timestamp:Timestamp(ms), field_0:Float64;N, tag_0:Utf8]\
            \n    Projection: some_metric.timestamp, some_metric.field_0 AS field_0, some_metric.tag_0 [timestamp:Timestamp(ms), field_0:Float64;N, tag_0:Utf8]"
    );
}

#[tokio::test]
async fn single_sqrt() {
    // Negative input is mapped to NaN before DataFusion's `sqrt`, which rejects it.
    indie_query_plan_compare(
        r#"sqrt(some_metric{tag_0!="bar"})"#,
        "Filter: sqrt(field_0) IS NOT NULL [timestamp:Timestamp(ms), sqrt(field_0):Float64;N, tag_0:Utf8]\
            \n  Projection: some_metric.timestamp, prom_sqrt(some_metric.field_0) AS sqrt(field_0), some_metric.tag_0 [timestamp:Timestamp(ms), sqrt(field_0):Float64;N, tag_0:Utf8]\
            \n    PromInstantManipulate: range=[0..100000000], lookback=[1000], interval=[5000], time index=[timestamp] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n      PromSeriesDivide: tags=[\"tag_0\"] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n        Sort: some_metric.tag_0 ASC NULLS FIRST, some_metric.timestamp ASC NULLS FIRST [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n          Filter: some_metric.tag_0 != Utf8(\"bar\") AND some_metric.timestamp >= TimestampMillisecond(-999, None) AND some_metric.timestamp <= TimestampMillisecond(100000000, None) [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n            TableScan: some_metric [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]",
    )
    .await;
}

#[tokio::test]
async fn single_timestamp_plan_preserves_source_value() {
    let eval_stmt = build_eval_stmt(r#"timestamp(some_metric{tag_0!="bar"})"#);
    let table_provider = build_test_table_provider(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
        1,
        1,
    )
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    let expected = String::from(
        "Filter: value IS NOT NULL [timestamp:Timestamp(ms), value:Float64, tag_0:Utf8]\
            \n  Projection: some_metric.timestamp, value AS value, some_metric.tag_0 [timestamp:Timestamp(ms), value:Float64, tag_0:Utf8]\
            \n    Projection: some_metric.timestamp, __promql_timestamp_value_ AS value, some_metric.tag_0 [timestamp:Timestamp(ms), value:Float64, tag_0:Utf8]\
            \n      Filter: some_metric.field_0 IS NOT NULL [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, __promql_timestamp_value_:Float64]\
            \n        PromInstantManipulate: range=[0..100000000], lookback=[1000], interval=[5000], time index=[timestamp] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, __promql_timestamp_value_:Float64]\
            \n          Projection: some_metric.tag_0, some_metric.timestamp, some_metric.field_0, CAST(CAST(some_metric.timestamp AS Int64) AS Float64) / Float64(1000) AS __promql_timestamp_value_ [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, __promql_timestamp_value_:Float64]\
            \n            PromSeriesDivide: tags=[\"tag_0\"] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n              Sort: some_metric.tag_0 ASC NULLS FIRST, some_metric.timestamp ASC NULLS FIRST [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n                Filter: some_metric.tag_0 != Utf8(\"bar\") AND some_metric.timestamp >= TimestampMillisecond(-999, None) AND some_metric.timestamp <= TimestampMillisecond(100000000, None) [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n                  TableScan: some_metric [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]",
    );

    assert_eq!(plan.display_indent_schema().to_string(), expected);
}

#[tokio::test]
async fn single_acos() {
    do_single_instant_function_call("acos", "acos").await;
}

#[tokio::test]
async fn single_acosh() {
    do_single_instant_function_call("acosh", "acosh").await;
}

#[tokio::test]
async fn single_asin() {
    do_single_instant_function_call("asin", "asin").await;
}

#[tokio::test]
async fn single_asinh() {
    do_single_instant_function_call("asinh", "asinh").await;
}

#[tokio::test]
async fn single_atan() {
    do_single_instant_function_call("atan", "atan").await;
}

#[tokio::test]
async fn single_atanh() {
    do_single_instant_function_call("atanh", "atanh").await;
}

#[tokio::test]
async fn single_cos() {
    do_single_instant_function_call("cos", "cos").await;
}

#[tokio::test]
async fn single_cosh() {
    do_single_instant_function_call("cosh", "cosh").await;
}

#[tokio::test]
async fn single_sin() {
    do_single_instant_function_call("sin", "sin").await;
}

#[tokio::test]
async fn single_sinh() {
    do_single_instant_function_call("sinh", "sinh").await;
}

#[tokio::test]
async fn single_tan() {
    do_single_instant_function_call("tan", "tan").await;
}

#[tokio::test]
async fn single_tanh() {
    do_single_instant_function_call("tanh", "tanh").await;
}

#[tokio::test]
async fn single_deg() {
    do_single_instant_function_call("deg", "degrees").await;
}

#[tokio::test]
async fn single_rad() {
    do_single_instant_function_call("rad", "radians").await;
}

// {
//     input: "avg by (foo)(some_metric)",
//     expected: &AggregateExpr{
//         Op: AVG,
//         Expr: &VectorSelector{
//             Name: "some_metric",
//             LabelMatchers: []*labels.Matcher{
//                 MustLabelMatcher(labels.MatchEqual, model.MetricNameLabel, "some_metric"),
//             },
//             PosRange: PositionRange{
//                 Start: 13,
//                 End:   24,
//             },
//         },
//         Grouping: []string{"foo"},
//         PosRange: PositionRange{
//             Start: 0,
//             End:   25,
//         },
//     },
// },
async fn do_aggregate_expr_plan(fn_name: &str, plan_name: &str) {
    do_aggregate_expr_plan_with_display(fn_name, plan_name, plan_name, "Float64;N").await;
}

/// `display_name` is the aggregate function as the plan shows it, `plan_name` the name of the
/// output column; they differ for PromQL `min`/`max`. `value_type` is the output columns' type as
/// the schema shows it.
async fn do_aggregate_expr_plan_with_display(
    fn_name: &str,
    plan_name: &str,
    display_name: &str,
    value_type: &str,
) {
    let display = |field: &str| {
        if display_name == plan_name {
            format!("{plan_name}({field})")
        } else {
            format!("{display_name}({field}) AS {plan_name}({field})")
        }
    };
    let prom_expr = parser::parse(&format!(
        "{fn_name} by (tag_1)(some_metric{{tag_0!=\"bar\"}})",
    ))
    .unwrap();
    let mut eval_stmt = EvalStmt {
        expr: prom_expr,
        start: UNIX_EPOCH,
        end: UNIX_EPOCH
            .checked_add(Duration::from_secs(100_000))
            .unwrap(),
        interval: Duration::from_secs(5),
        lookback_delta: Duration::from_secs(1),
    };

    // test group by
    let table_provider = build_test_table_provider(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
        2,
        2,
    )
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();
    let expected_no_without = String::from(
        "Sort: some_metric.tag_1 ASC NULLS LAST, some_metric.timestamp ASC NULLS LAST [tag_1:Utf8, timestamp:Timestamp(ms), TEMPLATE(some_metric.field_0):VALUE_TYPE, TEMPLATE(some_metric.field_1):VALUE_TYPE]\
            \n  Aggregate: groupBy=[[some_metric.tag_1, some_metric.timestamp]], aggr=[[DISPLAY_0, DISPLAY_1]] [tag_1:Utf8, timestamp:Timestamp(ms), TEMPLATE(some_metric.field_0):VALUE_TYPE, TEMPLATE(some_metric.field_1):VALUE_TYPE]\
            \n    PromInstantManipulate: range=[0..100000000], lookback=[1000], interval=[5000], time index=[timestamp] [tag_0:Utf8, tag_1:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, field_1:Float64;N]\
            \n      PromSeriesDivide: tags=[\"tag_0\", \"tag_1\"] [tag_0:Utf8, tag_1:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, field_1:Float64;N]\
            \n        Sort: some_metric.tag_0 ASC NULLS FIRST, some_metric.tag_1 ASC NULLS FIRST, some_metric.timestamp ASC NULLS FIRST [tag_0:Utf8, tag_1:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, field_1:Float64;N]\
            \n          Filter: some_metric.tag_0 != Utf8(\"bar\") AND some_metric.timestamp >= TimestampMillisecond(-999, None) AND some_metric.timestamp <= TimestampMillisecond(100000000, None) [tag_0:Utf8, tag_1:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, field_1:Float64;N]\
            \n            TableScan: some_metric [tag_0:Utf8, tag_1:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, field_1:Float64;N]"
    )
    .replace("TEMPLATE", plan_name)
    .replace("VALUE_TYPE", value_type)
    .replace("DISPLAY_0", &display("some_metric.field_0"))
    .replace("DISPLAY_1", &display("some_metric.field_1"));
    assert_eq!(
        plan.display_indent_schema().to_string(),
        expected_no_without
    );

    // test group without
    if let PromExpr::Aggregate(AggregateExpr { modifier, .. }) = &mut eval_stmt.expr {
        *modifier = Some(LabelModifier::Exclude(Labels {
            labels: vec![String::from("tag_1")].into_iter().collect(),
        }));
    }
    let table_provider = build_test_table_provider(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
        2,
        2,
    )
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();
    let expected_without = String::from(
        "Sort: some_metric.tag_0 ASC NULLS LAST, some_metric.timestamp ASC NULLS LAST [tag_0:Utf8, timestamp:Timestamp(ms), TEMPLATE(some_metric.field_0):VALUE_TYPE, TEMPLATE(some_metric.field_1):VALUE_TYPE]\
            \n  Aggregate: groupBy=[[some_metric.tag_0, some_metric.timestamp]], aggr=[[DISPLAY_0, DISPLAY_1]] [tag_0:Utf8, timestamp:Timestamp(ms), TEMPLATE(some_metric.field_0):VALUE_TYPE, TEMPLATE(some_metric.field_1):VALUE_TYPE]\
            \n    PromInstantManipulate: range=[0..100000000], lookback=[1000], interval=[5000], time index=[timestamp] [tag_0:Utf8, tag_1:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, field_1:Float64;N]\
            \n      PromSeriesDivide: tags=[\"tag_0\", \"tag_1\"] [tag_0:Utf8, tag_1:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, field_1:Float64;N]\
            \n        Sort: some_metric.tag_0 ASC NULLS FIRST, some_metric.tag_1 ASC NULLS FIRST, some_metric.timestamp ASC NULLS FIRST [tag_0:Utf8, tag_1:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, field_1:Float64;N]\
            \n          Filter: some_metric.tag_0 != Utf8(\"bar\") AND some_metric.timestamp >= TimestampMillisecond(-999, None) AND some_metric.timestamp <= TimestampMillisecond(100000000, None) [tag_0:Utf8, tag_1:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, field_1:Float64;N]\
            \n            TableScan: some_metric [tag_0:Utf8, tag_1:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, field_1:Float64;N]"
    ).replace("TEMPLATE", plan_name)
    .replace("VALUE_TYPE", value_type)
    .replace("DISPLAY_0", &display("some_metric.field_0"))
    .replace("DISPLAY_1", &display("some_metric.field_1"));
    assert_eq!(plan.display_indent_schema().to_string(), expected_without);
}

#[tokio::test]
async fn aggregate_sum() {
    do_aggregate_expr_plan("sum", "sum").await;
}

#[tokio::test]
async fn tsid_is_used_for_series_divide_when_available() {
    let prom_expr = parser::parse("some_metric").unwrap();
    let eval_stmt = EvalStmt {
        expr: prom_expr,
        start: UNIX_EPOCH,
        end: UNIX_EPOCH
            .checked_add(Duration::from_secs(100_000))
            .unwrap(),
        interval: Duration::from_secs(5),
        lookback_delta: Duration::from_secs(1),
    };

    let table_provider = build_test_table_provider_with_tsid(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
        1,
        1,
    )
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    let plan_str = plan.display_indent_schema().to_string();
    assert!(plan_str.contains("PromSeriesDivide: tags=[\"__tsid\"]"));
    assert!(plan_str.contains("__tsid ASC NULLS FIRST"));
    assert!(
        !plan
            .schema()
            .fields()
            .iter()
            .any(|field| field.name() == DATA_SCHEMA_TSID_COLUMN_NAME)
    );

    let manipulate = find_instant_manipulate(&plan).unwrap();
    let exec = manipulate.to_execution_plan(Arc::new(DataSourceExec::new(Arc::new(
        MemorySourceConfig::try_new(
            &[],
            Arc::new(
                datafusion_expr::UserDefinedLogicalNodeCore::inputs(manipulate)[0]
                    .schema()
                    .as_arrow()
                    .clone(),
            ),
            None,
        )
        .unwrap(),
    ))));
    assert!(format!("{exec:?}").contains("reuse_tsid_column: true"));
}

async fn build_at_modifier_plan(query: &str, start_secs: u64, end_secs: u64) -> LogicalPlan {
    let eval_stmt = build_at_modifier_eval_stmt(query, start_secs, end_secs);
    let table_provider = build_test_table_provider(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
        1,
        1,
    )
    .await;
    PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap()
}

fn build_at_modifier_eval_stmt(query: &str, start_secs: u64, end_secs: u64) -> EvalStmt {
    EvalStmt {
        expr: parser::parse(query).unwrap(),
        start: UNIX_EPOCH
            .checked_add(Duration::from_secs(start_secs))
            .unwrap(),
        end: UNIX_EPOCH
            .checked_add(Duration::from_secs(end_secs))
            .unwrap(),
        interval: Duration::from_secs(5),
        lookback_delta: Duration::from_secs(1),
    }
}

/// Every selector of an `@` anchored query must scan around the anchor only, instead of the
/// whole evaluation range.
#[tokio::test]
async fn at_modifier_anchors_selector_scan_window() {
    // `@ 100` anchors at t=100s; the lookback delta is 1s, so the scan covers (99s, 100s].
    let plan = build_at_modifier_plan("some_metric @ 100", 0, 1000).await;
    let plan_str = plan.display_indent_schema().to_string();
    assert!(
        plan_str.contains(
            "some_metric.timestamp >= TimestampMillisecond(99001, None) AND some_metric.timestamp <= TimestampMillisecond(100000, None)"
        ),
        "{plan_str}"
    );
    // The result is reported at the evaluation timestamps, not at the anchor.
    assert!(plan_str.contains("range=[0..1000000]"), "{plan_str}");

    // `@ start()` / `@ end()` resolve to the evaluation range of the statement.
    let plan = build_at_modifier_plan("some_metric @ start()", 0, 1000).await;
    let plan_str = plan.display_indent_schema().to_string();
    assert!(
        plan_str.contains(
            "some_metric.timestamp >= TimestampMillisecond(-999, None) AND some_metric.timestamp <= TimestampMillisecond(0, None)"
        ),
        "{plan_str}"
    );

    let plan = build_at_modifier_plan("some_metric @ end()", 0, 1000).await;
    let plan_str = plan.display_indent_schema().to_string();
    assert!(
        plan_str.contains(
            "some_metric.timestamp >= TimestampMillisecond(999001, None) AND some_metric.timestamp <= TimestampMillisecond(1000000, None)"
        ),
        "{plan_str}"
    );

    // `offset` moves the anchor backwards and is not applied twice.
    let plan = build_at_modifier_plan("some_metric @ 200 offset 50s", 0, 1000).await;
    let plan_str = plan.display_indent_schema().to_string();
    assert!(
        plan_str.contains(
            "some_metric.timestamp >= TimestampMillisecond(149001, None) AND some_metric.timestamp <= TimestampMillisecond(150000, None)"
        ),
        "{plan_str}"
    );

    // A timestamp before the Unix epoch is accepted, as in Prometheus.
    let plan = build_at_modifier_plan("some_metric @ -1", 0, 1000).await;
    let plan_str = plan.display_indent_schema().to_string();
    assert!(
        plan_str.contains(
            "some_metric.timestamp >= TimestampMillisecond(-1999, None) AND some_metric.timestamp <= TimestampMillisecond(-1000, None)"
        ),
        "{plan_str}"
    );
}

/// A call over one range selector anchored by `@` is evaluated once, at the start of the
/// evaluation, and its result is reported at every step: the window is folded around the anchor
/// instead of following the outer evaluation grid. This is the planner's counterpart of
/// Prometheus' `StepInvariantExpr` wrapper; see [`PromPlanner::promotes_anchored_range_call`].
#[tokio::test]
async fn at_modifier_promotes_anchored_range_call() {
    let plan = build_at_modifier_plan("rate(some_metric[5m] @ 300)", 0, 1000).await;
    let plan_str = plan.display_indent_schema().to_string();
    // The scan is limited to the anchored window (offset by `eval_start - anchor`).
    assert!(
        plan_str.contains(
            "some_metric.timestamp >= TimestampMillisecond(1, None) AND some_metric.timestamp <= TimestampMillisecond(300000, None)"
        ),
        "{plan_str}"
    );
    // A single fold, at the anchor...
    assert_eq!(
        plan_str
            .matches("PromRangeManipulate: req range=[0..0]")
            .count(),
        1,
        "{plan_str}"
    );
    // ... never a fold per step of the outer grid.
    assert!(
        !plan_str.contains("PromRangeManipulate: req range=[0..1000000]"),
        "{plan_str}"
    );
    // A single replay of the function result over the whole grid...
    assert_eq!(
        plan_str.matches("PromInstantManipulate").count(),
        1,
        "{plan_str}"
    );
    assert!(
        plan_str.contains("PromInstantManipulate: range=[0..1000000], lookback=[1000001]"),
        "{plan_str}"
    );
    // ... so `rate` itself is evaluated below that replay node, on the single evaluation
    // instant of the anchored subtree, instead of once per step.
    let replay = plan_str
        .find("PromInstantManipulate")
        .expect("instant manipulate node");
    let rate = plan_str.find("prom_rate(").expect("rate projection");
    assert!(
        replay < rate,
        "`rate` must be evaluated below the replay node:\n{plan_str}"
    );
}

/// Parentheses around the range argument are transparent: `rate((some_metric[5m] @ 300))` gets
/// the same fixed-window promotion as `rate(some_metric[5m] @ 300)`, with the anchored window
/// folded once and its result replayed at every step of the grid. Only that one argument is
/// looked through, so a parenthesis above the call promotes no operator of its own and a
/// parenthesized subtree is planned exactly like the bare one.
#[tokio::test]
async fn at_modifier_promotes_parenthesized_range_argument() {
    // Each form is planned exactly like its unparenthesized counterpart: parentheses below the
    // call are transparent, a parenthesis around the call adds nothing, and a parenthesis above
    // it does not widen the promotion.
    for (query, plain) in [
        (
            "rate((some_metric[5m] @ 300))",
            "rate(some_metric[5m] @ 300)",
        ),
        (
            "rate(((some_metric[5m] @ 300)))",
            "rate(some_metric[5m] @ 300)",
        ),
        (
            "(rate(some_metric[5m] @ 300))",
            "rate(some_metric[5m] @ 300)",
        ),
        (
            "abs((rate(some_metric[5m] @ 300)))",
            "abs(rate(some_metric[5m] @ 300))",
        ),
    ] {
        assert_eq!(
            build_at_modifier_plan(query, 0, 1000)
                .await
                .display_indent_schema()
                .to_string(),
            build_at_modifier_plan(plain, 0, 1000)
                .await
                .display_indent_schema()
                .to_string(),
            "`{query}` must be planned like `{plain}`"
        );
    }

    // The parentheses do not push the enclosing operator into the promotion either: `abs` stays
    // above the replay of the promoted call, exactly as it does without them. The promotion
    // itself (one anchored fold, one replay, `rate` below it) is asserted for the
    // unparenthesized form by `at_modifier_promotes_anchored_range_call`, and the form above is
    // planned identically to it.
    let plan_str = build_at_modifier_plan("abs((rate(some_metric[5m] @ 300)))", 0, 1000)
        .await
        .display_indent_schema()
        .to_string();
    let replay = plan_str
        .find("PromInstantManipulate")
        .expect("instant manipulate node");
    assert!(
        plan_str.find("abs(").expect("`abs` projection") < replay,
        "`abs` must be evaluated above the replay of the promoted call:\n{plan_str}"
    );
}

/// `@ start()` and `@ end()` are fixed anchors for the whole statement, so a call using them is
/// promoted as well.
#[tokio::test]
async fn at_modifier_promotes_start_and_end_anchored_call() {
    for query in [
        "rate(some_metric[5m] @ start())",
        "rate(some_metric[5m] @ end())",
        "max_over_time(some_metric[5m] @ end())",
    ] {
        let plan = build_at_modifier_plan(query, 0, 1000).await;
        let plan_str = plan.display_indent_schema().to_string();
        assert_eq!(
            plan_str
                .matches("PromRangeManipulate: req range=[0..0]")
                .count(),
            1,
            "{query}:\n{plan_str}"
        );
        assert!(
            plan_str.contains("PromInstantManipulate: range=[0..1000000], lookback=[1000001]"),
            "{query}:\n{plan_str}"
        );
    }

    // Only the call itself is promoted: a call above it (`abs`) is planned as usual and
    // evaluated at every step over the replayed result of the promoted call. The window is
    // still folded once, around the anchor.
    let plan = build_at_modifier_plan("abs(max_over_time(some_metric[5m] @ end()))", 0, 1000).await;
    let plan_str = plan.display_indent_schema().to_string();
    assert_eq!(
        plan_str
            .matches("PromRangeManipulate: req range=[0..0]")
            .count(),
        1,
        "{plan_str}"
    );
    let abs = plan_str.find("abs(").expect("`abs` projection");
    let replay = plan_str
        .find("PromInstantManipulate: range=[0..1000000], lookback=[1000001]")
        .expect("replay node");
    assert!(
        abs < replay,
        "`abs` must be evaluated above the replay of the promoted call:\n{plan_str}"
    );
    // The window is the only one folded once, and it sits below the replay: the promoted call
    // feeds the grid from there.
    let fold = plan_str.find("PromRangeManipulate").expect("range fold");
    assert!(
        replay < fold,
        "the anchored window must be folded below the replay:\n{plan_str}"
    );

    // An aggregation above the promoted call stays above it as well: `sum` aggregates the
    // replayed per-series rows at every step, instead of aggregating the single anchored
    // instant and replaying the aggregation — which would also have to replay rows of several
    // groups through the one-series-per-batch `InstantManipulate`.
    let plan = build_at_modifier_plan("sum(rate(some_metric[5m] @ start()))", 0, 1000).await;
    let plan_str = plan.display_indent_schema().to_string();
    assert_eq!(
        plan_str
            .matches("PromRangeManipulate: req range=[0..0]")
            .count(),
        1,
        "{plan_str}"
    );
    // A single replay, and it sits below the aggregation node: `sum` aggregates the replayed
    // per-series rows at every step.
    assert_eq!(
        plan_str.matches("PromInstantManipulate").count(),
        1,
        "{plan_str}"
    );
    let aggregate = plan_str.find("Aggregate:").expect("aggregate node");
    let replay = plan_str
        .find("PromInstantManipulate: range=[0..1000000], lookback=[1000001]")
        .expect("replay node");
    assert!(
        aggregate < replay,
        "the aggregation must stay above the replay of the promoted call:\n{plan_str}"
    );

    // Without `@` nothing is promoted: the function keeps folding one window per step.
    let plan = build_at_modifier_plan("rate(some_metric[5m])", 0, 1000).await;
    let plan_str = plan.display_indent_schema().to_string();
    assert!(
        plan_str.contains("PromRangeManipulate: req range=[0..1000000]"),
        "{plan_str}"
    );
    assert!(!plan_str.contains("lookback=[1000001]"), "{plan_str}");
}

/// A call or a unary operator above the anchored range call is planned as usual: the inner range
/// call is promoted on its own (it is the direct call over the anchored range selector), and the
/// operator above it is evaluated at every step over the replayed result.
#[tokio::test]
async fn at_modifier_promotes_inner_range_call_below_wrappers() {
    for (query, wrapper) in [
        ("abs(rate(some_metric[5m] @ 300))", "abs(prom_rate("),
        ("-rate(some_metric[5m] @ 300)", "(- prom_rate("),
        (
            "abs(max_over_time(some_metric[5m] @ 300))",
            "abs(prom_max_over_time(",
        ),
    ] {
        let plan = build_at_modifier_plan(query, 0, 1000).await;
        let plan_str = plan.display_indent_schema().to_string();
        // The anchored window is folded once, and the wrapper sits above its replay.
        assert_eq!(
            plan_str
                .matches("PromRangeManipulate: req range=[0..0]")
                .count(),
            1,
            "{query}:\n{plan_str}"
        );
        assert_eq!(
            plan_str.matches("PromInstantManipulate").count(),
            1,
            "{query}:\n{plan_str}"
        );
        let wrapper = plan_str
            .find(wrapper)
            .unwrap_or_else(|| panic!("no `{wrapper}` projection in:\n{plan_str}"));
        let replay = plan_str
            .find("PromInstantManipulate: range=[0..1000000], lookback=[1000001]")
            .expect("replay node");
        assert!(
            wrapper < replay,
            "the wrapper must be evaluated above the replay of the range call:\n{plan_str}"
        );
    }
}

/// `anchored + plain`: only the binary operand that is a call over the anchored range selector
/// is promoted, and the plain side keeps following the evaluation step.
#[tokio::test]
async fn at_modifier_promotes_only_anchored_binary_operand() {
    let plan = build_at_modifier_plan("rate(some_metric[5m] @ 300) + some_metric", 0, 1000).await;
    let plan_str = plan.display_indent_schema().to_string();
    // The anchored operand is folded once and its result replayed over the whole grid.
    assert_eq!(
        plan_str
            .matches("PromRangeManipulate: req range=[0..0]")
            .count(),
        1,
        "{plan_str}"
    );
    assert!(
        plan_str.contains("PromInstantManipulate: range=[0..1000000], lookback=[1000001]"),
        "{plan_str}"
    );
    // The plain operand still selects one sample per step with the default lookback.
    assert!(
        plan_str.contains("PromInstantManipulate: range=[0..1000000], lookback=[1000]"),
        "{plan_str}"
    );
    assert_eq!(
        plan_str.matches("PromInstantManipulate").count(),
        2,
        "{plan_str}"
    );

    // Both operands anchored: the binary expression is not promoted as a whole, because a join
    // emits the rows of several series in shared batches and the replay needs one series per
    // batch. Each operand anchors and replays on its own instead, and the join runs at every
    // step over those per-series results.
    let plan = build_at_modifier_plan("some_metric @ 300 + some_metric @ 0", 0, 1000).await;
    let plan_str = plan.display_indent_schema().to_string();
    // One anchoring node and one replay per operand...
    assert_eq!(
        plan_str.matches("PromInstantManipulate").count(),
        4,
        "{plan_str}"
    );
    assert_eq!(
        plan_str
            .matches("PromInstantManipulate: range=[0..1000000], lookback=[1000001]")
            .count(),
        2,
        "{plan_str}"
    );
    // ... and the two operands are anchored at different timestamps, so both select their own
    // sample.
    assert_eq!(
        plan_str
            .matches("PromInstantManipulate: range=[0..0], lookback=[1000]")
            .count(),
        2,
        "{plan_str}"
    );
}

/// Only a direct call over an anchored range selector is promoted. A value function or a unary
/// operator over an anchored *instant* selector needs no promotion: the selector anchors and
/// replays its sample per series on its own, and the operator above it is row-wise, so it can be
/// evaluated at every step over that replay.
#[tokio::test]
async fn at_modifier_does_not_promote_value_calls_over_anchored_selectors() {
    for (query, value_expr) in [
        ("abs(some_metric @ 300)", "abs(some_metric.field_0)"),
        ("-some_metric @ 300", "(- some_metric.field_0)"),
    ] {
        let plan = build_at_modifier_plan(query, 0, 1000).await;
        let plan_str = plan.display_indent_schema().to_string();
        // The scan is limited to the anchored sample (the lookback delta of this test is 1s).
        assert!(
            plan_str.contains(
                "some_metric.timestamp >= TimestampMillisecond(299001, None) AND some_metric.timestamp <= TimestampMillisecond(300000, None)"
            ),
            "{query}:\n{plan_str}"
        );
        // ... and the result is replayed at every step by the selector itself: the anchored
        // selection, then the grid replay, with no promoted subtree on top of the operator.
        assert!(
            !plan_str.starts_with("PromInstantManipulate"),
            "{query}:\n{plan_str}"
        );
        assert_eq!(
            plan_str
                .matches("PromInstantManipulate: range=[0..0], lookback=[1000]")
                .count(),
            1,
            "{query}:\n{plan_str}"
        );
        let replay = plan_str
            .find("PromInstantManipulate: range=[0..1000000], lookback=[1000001]")
            .unwrap_or_else(|| panic!("replay node:\n{plan_str}"));
        let value = plan_str
            .find(value_expr)
            .unwrap_or_else(|| panic!("no `{value_expr}` projection in:\n{plan_str}"));
        assert!(
            value < replay,
            "`{value_expr}` must be evaluated above the per-series replay:\n{plan_str}"
        );
    }
}

/// A call whose argument merges series (an aggregation or a join) or whose own output reorders
/// the whole vector (`sort*`, the histogram folds) is never the promoted root either: it is
/// planned as usual over the leaf-level anchoring of its selectors, which replays every selector
/// per series and keeps the one-series-per-batch layout the replay needs.
#[tokio::test]
async fn at_modifier_keeps_multi_series_roots_out_of_promoted_subtree() {
    // An aggregation below the call emits one row per group in shared batches, so the call is
    // not promoted: the replay of the anchored selector stays below the aggregate.
    let plan = build_at_modifier_plan("abs(sum(some_metric @ 300))", 0, 1000).await;
    let plan_str = plan.display_indent_schema().to_string();
    let aggregate = plan_str.find("Aggregate:").expect("aggregate node");
    let replay = plan_str
        .find("PromInstantManipulate: range=[0..1000000], lookback=[1000001]")
        .expect("replay node");
    assert!(
        aggregate < replay,
        "the aggregation must stay above the replay:\n{plan_str}"
    );

    // A join of two anchored selectors below the call: neither the join nor the call is
    // promoted, so each operand is replayed on its own.
    let plan = build_at_modifier_plan("abs(some_metric @ 300 + some_metric @ 0)", 0, 1000).await;
    let plan_str = plan.display_indent_schema().to_string();
    assert!(!plan_str.starts_with("PromInstantManipulate"), "{plan_str}");
    assert_eq!(
        plan_str
            .matches("PromInstantManipulate: range=[0..1000000], lookback=[1000001]")
            .count(),
        2,
        "{plan_str}"
    );

    // A call that reorders the whole vector keeps its sort above the per-series replay.
    let plan = build_at_modifier_plan("sort_by_label(some_metric @ 300, \"tag_0\")", 0, 1000).await;
    let plan_str = plan.display_indent_schema().to_string();
    assert!(plan_str.starts_with("Sort:"), "{plan_str}");
    assert_eq!(
        plan_str
            .matches("PromInstantManipulate: range=[0..1000000], lookback=[1000001]")
            .count(),
        1,
        "{plan_str}"
    );
}

/// `label_join` rewrites the labels of its input series, so it is never the promoted root: the
/// anchored selector keeps replaying one series per batch, and the join runs at every step above
/// that replay (see [`Self::promotes_anchored_range_call`]). Promoting it would replay the
/// joined rows through the labels the join just rewrote, which merges the distinct input series
/// into one timeline.
#[tokio::test]
async fn at_modifier_does_not_promote_label_join() {
    for query in [
        // Directly above the anchored instant selector...
        "label_join(some_metric @ 300, \"tag_0\", \"-\", \"tag_0\", \"tag_0\")",
        // ... and below another call, which is planned as usual over the join.
        "abs(label_join(some_metric @ 300, \"tag_0\", \"-\", \"tag_0\", \"tag_0\"))",
    ] {
        let plan = build_at_modifier_plan(query, 0, 1000).await;
        let plan_str = plan.display_indent_schema().to_string();
        // The join is not wrapped in a replay of its own; the only replay over the grid is the
        // one of the anchored selector...
        assert!(
            !plan_str.starts_with("PromInstantManipulate"),
            "{query}:\n{plan_str}"
        );
        assert_eq!(
            plan_str
                .matches("PromInstantManipulate: range=[0..1000000], lookback=[1000001]")
                .count(),
            1,
            "{query}:\n{plan_str}"
        );
        // ... and the projected join stays above it, evaluated at every step.
        let join = plan_str
            .find("concat_ws(")
            .unwrap_or_else(|| panic!("no `label_join` projection in:\n{plan_str}"));
        let replay = plan_str
            .find("PromInstantManipulate: range=[0..1000000], lookback=[1000001]")
            .expect("replay node");
        assert!(
            join < replay,
            "`label_join` must be evaluated above the per-series replay:\n{plan_str}"
        );
    }

    // A range call below the join is still promoted on its own: the anchored window is folded
    // once per series, and the join above it is evaluated at every step over that replay.
    let plan = build_at_modifier_plan(
        "label_join(rate(some_metric[5m] @ 300), \"tag_0\", \"-\", \"tag_0\", \"tag_0\")",
        0,
        1000,
    )
    .await;
    let plan_str = plan.display_indent_schema().to_string();
    assert_eq!(
        plan_str
            .matches("PromRangeManipulate: req range=[0..0]")
            .count(),
        1,
        "{plan_str}"
    );
    assert!(!plan_str.starts_with("PromInstantManipulate"), "{plan_str}");
    let join = plan_str.find("concat_ws(").expect("join projection");
    let replay = plan_str
        .find("PromInstantManipulate: range=[0..1000000], lookback=[1000001]")
        .expect("replay node");
    assert!(
        join < replay,
        "the join must be evaluated above the replay of the range call:\n{plan_str}"
    );
}

#[test]
fn at_modifier_rejects_subtraction_overflow() {
    for (anchor, offset) in [(i64::MAX, -1), (i64::MIN, 1)] {
        let err = PromPlanner::anchor_sub(anchor, offset).unwrap_err();
        assert_eq!(err.status_code(), StatusCode::InvalidArguments);
        assert!(
            err.to_string()
                .contains("Timestamp out of range for the `@` modifier"),
            "{err}"
        );
    }
    assert_eq!(PromPlanner::anchor_sub(-1, 1).unwrap(), -2);
}

/// `@` beyond the representable millisecond range is rejected instead of silently wrapping.
///
/// `@ 1e16` is 10^19 milliseconds, beyond `i64::MAX`. A Unix `SystemTime` can hold it, so
/// the planner rejects the anchor it cannot represent. A Windows `SystemTime` tops out
/// below `i64::MAX` milliseconds, so the same literal is already rejected while parsing.
#[tokio::test]
async fn at_modifier_rejects_unrepresentable_timestamp() {
    #[cfg(windows)]
    {
        let err = parser::parse("some_metric @ 1e16").unwrap_err();
        assert!(
            err.to_string()
                .contains("timestamp out of bounds for @ modifier"),
            "{err}"
        );
    }

    #[cfg(not(windows))]
    {
        let eval_stmt = build_eval_stmt("some_metric @ 1e16");
        let table_provider = build_test_table_provider(
            &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
            1,
            1,
        )
        .await;
        let err =
            PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
                .await
                .unwrap_err();
        assert!(
            err.to_string()
                .contains("Timestamp out of range for the `@` modifier"),
            "{err}"
        );
        assert_eq!(err.status_code(), StatusCode::InvalidArguments);
    }
}

#[tokio::test]
async fn default_binary_join_uses_tsid_when_available() {
    let eval_stmt = build_eval_stmt("some_metric / some_alt_metric");

    let table_provider = build_test_table_provider_with_tsid(
        &[
            (DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string()),
            (
                DEFAULT_SCHEMA_NAME.to_string(),
                "some_alt_metric".to_string(),
            ),
        ],
        1,
        1,
    )
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    let plan_str = plan.display_indent_schema().to_string();
    assert!(
        plan_str.contains("some_metric.__tsid = some_alt_metric.__tsid"),
        "{plan_str}"
    );
    assert!(
        !plan_str.contains("some_metric.tag_0 = some_alt_metric.tag_0"),
        "{plan_str}"
    );
}

#[tokio::test]
async fn reject_binary_fill_modifiers() {
    let state = build_query_engine_state();

    for query in [
        "some_metric + fill(0) some_alt_metric",
        "some_metric + fill_left(0) some_alt_metric",
        "some_metric + fill_right(0) some_alt_metric",
        "(some_metric + fill(0) some_alt_metric) + some_metric",
    ] {
        let eval_stmt = build_eval_stmt(query);
        let table_provider = build_test_table_provider(&[], 0, 0).await;
        let err = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &state)
            .await
            .unwrap_err();

        assert!(
            matches!(
                &err,
                crate::promql::error::Error::UnsupportedExpr { name, .. }
                    if name == "PromQL fill modifiers"
            ),
            "{err}"
        );
    }
}

#[tokio::test]
async fn timestamp_binary_join_falls_back_when_tsid_is_projected_out() {
    for query in [
        "timestamp(some_metric) / some_metric",
        "some_metric / timestamp(some_metric)",
    ] {
        let eval_stmt = build_eval_stmt(query);

        let table_provider = build_test_table_provider_with_tsid(
            &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
            1,
            1,
        )
        .await;
        let plan =
            PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
                .await
                .unwrap();

        let plan_str = plan.display_indent_schema().to_string();
        assert!(!plan_str.contains("__tsid ="), "{query}: {plan_str}");
        assert!(
            plan_str.contains("lhs.tag_0 = rhs.tag_0"),
            "{query}: {plan_str}"
        );
        assert!(
            !plan
                .schema()
                .fields()
                .iter()
                .any(|field| field.name() == DATA_SCHEMA_TSID_COLUMN_NAME),
            "{query}: {plan_str}"
        );
    }
}

#[tokio::test]
async fn timestamp_binary_join_rejects_default_matching_on_mismatched_labels() {
    let eval_stmt = build_eval_stmt("timestamp(left_host_job) / right_by_job");

    let table_provider = build_test_table_provider_with_tsid_tag_fields(&[
        (
            (DEFAULT_SCHEMA_NAME.to_string(), "left_host_job".to_string()),
            2,
            1,
        ),
        (
            (DEFAULT_SCHEMA_NAME.to_string(), "right_by_job".to_string()),
            1,
            1,
        ),
    ])
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();
    let plan_str = plan.display_indent_schema().to_string();

    assert!(plan_str.contains("Boolean(false)"), "{plan_str}");
}

#[tokio::test]
async fn tsid_is_preserved_for_nested_default_binary_joins() {
    let eval_stmt = build_eval_stmt("(some_metric - some_alt_metric) / some_third_metric");

    let table_provider = build_test_table_provider_with_tsid(
        &[
            (DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string()),
            (
                DEFAULT_SCHEMA_NAME.to_string(),
                "some_alt_metric".to_string(),
            ),
            (
                DEFAULT_SCHEMA_NAME.to_string(),
                "some_third_metric".to_string(),
            ),
        ],
        1,
        1,
    )
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    let plan_str = plan.display_indent_schema().to_string();
    assert_eq!(plan_str.matches("__tsid =").count(), 2, "{plan_str}");
    assert!(!plan_str.contains("tag_0 ="), "{plan_str}");
}

#[tokio::test]
async fn repeated_tsid_binary_operand_reuses_leaf_plan() {
    let eval_stmt = build_eval_stmt("((some_metric - some_alt_metric) / some_metric) * 100");

    let table_provider = build_test_table_provider_with_tsid(
        &[
            (DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string()),
            (
                DEFAULT_SCHEMA_NAME.to_string(),
                "some_alt_metric".to_string(),
            ),
        ],
        1,
        1,
    )
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    let plan_str = plan.display_indent_schema().to_string();
    assert_eq!(plan_str.matches("__tsid =").count(), 1, "{plan_str}");
    assert_eq!(
        plan_str
            .matches("Filter: phy.__table_id = UInt32(1024)")
            .count(),
        1,
        "{plan_str}"
    );
    assert_eq!(
        plan_str.matches("PromInstantManipulate").count(),
        2,
        "{plan_str}"
    );
    assert!(!plan_str.contains("tag_0 ="), "{plan_str}");
}

#[tokio::test]
async fn repeated_tsid_binary_operand_reuses_shorter_field_side() {
    let eval_stmt =
        build_eval_stmt("((two_field_metric - one_field_metric) / one_field_metric) * 100");

    let table_provider = build_test_table_provider_with_tsid_fields(
        &[
            (
                (
                    DEFAULT_SCHEMA_NAME.to_string(),
                    "two_field_metric".to_string(),
                ),
                2,
            ),
            (
                (
                    DEFAULT_SCHEMA_NAME.to_string(),
                    "one_field_metric".to_string(),
                ),
                1,
            ),
        ],
        1,
    )
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    let field_names = plan
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect::<Vec<_>>();
    let value_columns = field_names
        .iter()
        .filter(|name| {
            *name != "tag_0" && *name != "timestamp" && *name != DATA_SCHEMA_TSID_COLUMN_NAME
        })
        .count();
    assert_eq!(value_columns, 1, "{field_names:?}");
    let plan_str = plan.display_indent_schema().to_string();
    assert_eq!(plan_str.matches("__tsid =").count(), 1, "{plan_str}");
    assert_eq!(
        plan_str
            .matches("Filter: phy.__table_id = UInt32(1025)")
            .count(),
        1,
        "{plan_str}"
    );
    assert!(!plan_str.contains("tag_0 ="), "{plan_str}");
}

#[tokio::test]
async fn binary_island_reuses_self_operand_without_join() {
    let eval_stmt = build_eval_stmt("some_metric / some_metric");

    let table_provider = build_test_table_provider_with_tsid(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
        1,
        1,
    )
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    let plan_str = plan.display_indent_schema().to_string();
    assert_eq!(plan_str.matches("__tsid =").count(), 0, "{plan_str}");
    assert_eq!(
        plan_str
            .matches("Filter: phy.__table_id = UInt32(1024)")
            .count(),
        1,
        "{plan_str}"
    );
    assert_eq!(
        plan_str.matches("PromInstantManipulate").count(),
        1,
        "{plan_str}"
    );
}

#[tokio::test]
async fn binary_island_reuses_leaf_across_two_branches() {
    let eval_stmt =
        build_eval_stmt("(some_metric + some_alt_metric) / (some_metric + third_metric)");

    let table_provider = build_test_table_provider_with_tsid(
        &[
            (DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string()),
            (
                DEFAULT_SCHEMA_NAME.to_string(),
                "some_alt_metric".to_string(),
            ),
            (DEFAULT_SCHEMA_NAME.to_string(), "third_metric".to_string()),
        ],
        1,
        1,
    )
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    let plan_str = plan.display_indent_schema().to_string();
    assert_eq!(plan_str.matches("__tsid =").count(), 2, "{plan_str}");
    assert_eq!(
        plan_str
            .matches("Filter: phy.__table_id = UInt32(1024)")
            .count(),
        1,
        "{plan_str}"
    );
    assert_eq!(
        plan_str.matches("PromInstantManipulate").count(),
        3,
        "{plan_str}"
    );
}

#[tokio::test]
async fn binary_island_generated_alias_avoids_user_column_names() {
    let eval_stmt = build_eval_stmt("(some_metric + some_alt_metric) / some_metric");

    let table_provider = build_test_table_provider_with_fields(
        &[
            (DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string()),
            (
                DEFAULT_SCHEMA_NAME.to_string(),
                "some_alt_metric".to_string(),
            ),
        ],
        &["prom_v0", "__prom_v0"],
    )
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    let field_names = plan.schema().field_names();
    assert!(field_names.iter().any(|name| name.ends_with(".prom_v0")));
    assert!(field_names.iter().any(|name| name.ends_with(".__prom_v0")));

    let plan_str = plan.display_indent_schema().to_string();
    assert!(plan_str.contains("SubqueryAlias: __prom_v0"), "{plan_str}");
    assert_eq!(
        plan_str.matches("PromInstantManipulate").count(),
        2,
        "{plan_str}"
    );
}

#[tokio::test]
async fn binary_island_clears_qualifier_for_nested_unary_projection() {
    let eval_stmt = build_eval_stmt("-((some_metric + some_alt_metric) / some_metric)");

    let table_provider = build_test_table_provider_with_tsid(
        &[
            (DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string()),
            (
                DEFAULT_SCHEMA_NAME.to_string(),
                "some_alt_metric".to_string(),
            ),
        ],
        1,
        1,
    )
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    let plan_str = plan.display_indent_schema().to_string();
    assert_eq!(plan_str.matches("__tsid =").count(), 1, "{plan_str}");
    assert_eq!(
        plan_str.matches("PromInstantManipulate").count(),
        2,
        "{plan_str}"
    );
}

#[tokio::test]
async fn binary_island_keeps_distinct_matcher_leaves() {
    let eval_stmt = build_eval_stmt(
        "(some_metric{tag_0=\"foo\"} + some_alt_metric) / some_metric{tag_0=\"bar\"}",
    );

    let table_provider = build_test_table_provider_with_tsid(
        &[
            (DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string()),
            (
                DEFAULT_SCHEMA_NAME.to_string(),
                "some_alt_metric".to_string(),
            ),
        ],
        1,
        1,
    )
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    let plan_str = plan.display_indent_schema().to_string();
    assert_eq!(plan_str.matches("__tsid =").count(), 2, "{plan_str}");
    assert_eq!(
        plan_str.matches("PromInstantManipulate").count(),
        3,
        "{plan_str}"
    );
}

#[tokio::test]
async fn binary_island_keeps_offset_leaves_distinct() {
    let eval_stmt = build_eval_stmt("(some_metric offset 5m + some_alt_metric) / some_metric");

    let table_provider = build_test_table_provider_with_tsid(
        &[
            (DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string()),
            (
                DEFAULT_SCHEMA_NAME.to_string(),
                "some_alt_metric".to_string(),
            ),
        ],
        1,
        1,
    )
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    let plan_str = plan.display_indent_schema().to_string();
    assert_eq!(plan_str.matches("__tsid =").count(), 2, "{plan_str}");
    assert_eq!(
        plan_str.matches("PromInstantManipulate").count(),
        3,
        "{plan_str}"
    );
}

#[tokio::test]
async fn binary_island_falls_back_for_group_modifier() {
    let eval_stmt =
        build_eval_stmt("(some_metric + ignoring(tag_0) group_left some_alt_metric) / some_metric");

    let table_provider = build_test_table_provider_with_tsid(
        &[
            (DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string()),
            (
                DEFAULT_SCHEMA_NAME.to_string(),
                "some_alt_metric".to_string(),
            ),
        ],
        1,
        1,
    )
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    let plan_str = plan.display_indent_schema().to_string();
    assert_eq!(
        plan_str.matches("PromInstantManipulate").count(),
        3,
        "{plan_str}"
    );
}

#[tokio::test]
async fn binary_island_falls_back_for_comparison_filter() {
    let eval_stmt = build_eval_stmt("(some_metric > some_alt_metric) / some_metric");

    let table_provider = build_test_table_provider_with_tsid(
        &[
            (DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string()),
            (
                DEFAULT_SCHEMA_NAME.to_string(),
                "some_alt_metric".to_string(),
            ),
        ],
        1,
        1,
    )
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    let plan_str = plan.display_indent_schema().to_string();
    assert_eq!(plan_str.matches("__tsid =").count(), 2, "{plan_str}");
    assert_eq!(
        plan_str.matches("PromInstantManipulate").count(),
        3,
        "{plan_str}"
    );
}

#[tokio::test]
async fn tsid_binary_join_uses_shorter_field_side() {
    let eval_stmt = build_eval_stmt("one_field_metric / two_field_metric");

    let table_provider = build_test_table_provider_with_tsid_fields(
        &[
            (
                (
                    DEFAULT_SCHEMA_NAME.to_string(),
                    "one_field_metric".to_string(),
                ),
                1,
            ),
            (
                (
                    DEFAULT_SCHEMA_NAME.to_string(),
                    "two_field_metric".to_string(),
                ),
                2,
            ),
        ],
        1,
    )
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    let field_names = plan
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect::<Vec<_>>();
    let value_columns = field_names
        .iter()
        .filter(|name| {
            *name != "tag_0" && *name != "timestamp" && *name != DATA_SCHEMA_TSID_COLUMN_NAME
        })
        .count();
    assert_eq!(value_columns, 1, "{field_names:?}");
}

#[tokio::test]
async fn comparison_binary_join_uses_shorter_field_side() {
    let eval_stmt = build_eval_stmt("two_field_metric > one_field_metric");

    let table_provider = build_test_table_provider_with_tsid_fields(
        &[
            (
                (
                    DEFAULT_SCHEMA_NAME.to_string(),
                    "two_field_metric".to_string(),
                ),
                2,
            ),
            (
                (
                    DEFAULT_SCHEMA_NAME.to_string(),
                    "one_field_metric".to_string(),
                ),
                1,
            ),
        ],
        1,
    )
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    let field_names = plan
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect::<Vec<_>>();
    assert!(
        field_names.iter().any(|name| name == "field_0"),
        "{field_names:?}"
    );
    assert!(
        !field_names.iter().any(|name| name == "field_1"),
        "{field_names:?}"
    );
}

#[tokio::test]
async fn label_matching_modifier_disables_tsid_binary_join() {
    let eval_stmt = build_eval_stmt("some_metric / ignoring(tag_0) some_alt_metric");

    let table_provider = build_test_table_provider_with_tsid(
        &[
            (DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string()),
            (
                DEFAULT_SCHEMA_NAME.to_string(),
                "some_alt_metric".to_string(),
            ),
        ],
        2,
        1,
    )
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    let plan_str = plan.display_indent_schema().to_string();
    assert!(!plan_str.contains("__tsid ="), "{plan_str}");
    assert!(
        plan_str.contains("some_metric.tag_1 = some_alt_metric.tag_1"),
        "{plan_str}"
    );
}

#[tokio::test]
async fn ignoring_absent_label_keeps_tsid_binary_join() {
    let eval_stmt = build_eval_stmt("some_metric / ignoring(missing) some_alt_metric");

    let table_provider = build_test_table_provider_with_tsid(
        &[
            (DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string()),
            (
                DEFAULT_SCHEMA_NAME.to_string(),
                "some_alt_metric".to_string(),
            ),
        ],
        2,
        1,
    )
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    let plan_str = plan.display_indent_schema().to_string();
    assert!(
        plan_str.contains("some_metric.__tsid = some_alt_metric.__tsid"),
        "{plan_str}"
    );
    assert!(!plan_str.contains("tag_0 ="), "{plan_str}");
    assert!(!plan_str.contains("tag_1 ="), "{plan_str}");
}

#[tokio::test]
async fn or_on_operand_with_matching_modifier_keeps_resolvable_time_index() {
    // An operand of `or` derives its result labels from a matching modifier (`on(...)`,
    // `ignoring(...)`, `group_left`/`group_right`), so the projected plan mixes qualifiers: the
    // labels are `lhs.<label>` while the time index keeps the right operand's qualifier
    // (`rhs.<time index>`). `or` must resolve that time index against the operand schema instead
    // of reusing the qualifier of its first field.
    for expr in [
        "sum by (tag_0) (some_metric) or on (tag_0) \
         sum by (tag_0) (some_metric) / ignoring(tag_1) group_left() sum by (tag_0) (some_metric)",
        "sum by (tag_0) (some_metric) or on (tag_0) \
         sum by (tag_0) (some_metric) / ignoring(tag_2) sum by (tag_0) (some_metric)",
    ] {
        let eval_stmt = build_eval_stmt(expr);
        let table_provider = build_test_table_provider_with_tsid(
            &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
            3,
            1,
        )
        .await;
        let plan =
            PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
                .await
                .unwrap_or_else(|err| panic!("{expr}: {err}"));

        let schema = plan.schema();
        // The test table's time index column; the plan must carry it exactly once.
        let time_index_columns = schema
            .fields()
            .iter()
            .filter(|field| field.name() == "timestamp")
            .count();
        assert_eq!(1, time_index_columns, "{expr}: {schema:?}");
        assert!(
            schema.fields().iter().any(|field| field.name() == "tag_0"),
            "{expr}: {schema:?}"
        );
    }
}

#[tokio::test]
async fn range_function_keeps_tsid_for_absent_ignoring_binary_join() {
    let eval_stmt = build_eval_stmt("rate(some_metric[5m]) / ignoring(missing) some_alt_metric");

    let table_provider = build_test_table_provider_with_tsid(
        &[
            (DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string()),
            (
                DEFAULT_SCHEMA_NAME.to_string(),
                "some_alt_metric".to_string(),
            ),
        ],
        2,
        1,
    )
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    let plan_str = plan.display_indent_schema().to_string();
    assert!(
        plan_str.contains("some_metric.__tsid = some_alt_metric.__tsid"),
        "{plan_str}"
    );
    assert!(!plan_str.contains("tag_0 ="), "{plan_str}");
    assert!(!plan_str.contains("tag_1 ="), "{plan_str}");
}

#[tokio::test]
async fn on_full_label_set_keeps_tsid_binary_join() {
    let eval_stmt = build_eval_stmt("some_metric / on(tag_0, tag_1) some_alt_metric");

    let table_provider = build_test_table_provider_with_tsid(
        &[
            (DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string()),
            (
                DEFAULT_SCHEMA_NAME.to_string(),
                "some_alt_metric".to_string(),
            ),
        ],
        2,
        1,
    )
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    let plan_str = plan.display_indent_schema().to_string();
    assert!(
        plan_str.contains("some_metric.__tsid = some_alt_metric.__tsid"),
        "{plan_str}"
    );
    assert!(!plan_str.contains("tag_0 ="), "{plan_str}");
    assert!(!plan_str.contains("tag_1 ="), "{plan_str}");
}

#[tokio::test]
async fn on_partial_label_set_disables_tsid_binary_join() {
    let eval_stmt = build_eval_stmt("some_metric / on(tag_0) some_alt_metric");

    let table_provider = build_test_table_provider_with_tsid(
        &[
            (DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string()),
            (
                DEFAULT_SCHEMA_NAME.to_string(),
                "some_alt_metric".to_string(),
            ),
        ],
        2,
        1,
    )
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    let plan_str = plan.display_indent_schema().to_string();
    assert!(!plan_str.contains("__tsid ="), "{plan_str}");
    assert!(
        plan_str.contains("some_metric.tag_0 = some_alt_metric.tag_0"),
        "{plan_str}"
    );
    assert!(!plan_str.contains("tag_1 ="), "{plan_str}");
}

#[tokio::test]
async fn on_label_set_must_cover_both_sides_to_use_tsid_binary_join() {
    let eval_stmt = build_eval_stmt("some_metric / on(tag_0) some_alt_metric");

    let table_provider = build_test_table_provider_with_tsid_tag_fields(&[
        (
            (DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string()),
            2,
            1,
        ),
        (
            (
                DEFAULT_SCHEMA_NAME.to_string(),
                "some_alt_metric".to_string(),
            ),
            1,
            1,
        ),
    ])
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    let plan_str = plan.display_indent_schema().to_string();
    assert!(!plan_str.contains("__tsid ="), "{plan_str}");
    assert!(
        plan_str.contains("some_metric.tag_0 = some_alt_metric.tag_0"),
        "{plan_str}"
    );
    assert!(!plan_str.contains("tag_1 ="), "{plan_str}");
}

#[tokio::test]
async fn comparison_binary_join_uses_tsid_and_keeps_it_in_filtered_result() {
    let eval_stmt = build_eval_stmt("some_metric > some_alt_metric");

    let table_provider = build_test_table_provider_with_tsid(
        &[
            (DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string()),
            (
                DEFAULT_SCHEMA_NAME.to_string(),
                "some_alt_metric".to_string(),
            ),
        ],
        2,
        1,
    )
    .await;
    let mut planner = PromPlanner {
        table_provider,
        ctx: PromPlannerContext::from_eval_stmt(&eval_stmt).unwrap(),
        promql_annotations: None,
        native_fused: false,
        native_binary_offer: true,
    };
    let plan = planner
        .prom_expr_to_plan(&eval_stmt.expr, &build_query_engine_state())
        .await
        .unwrap();

    let plan_str = plan.display_indent_schema().to_string();
    assert!(
        plan_str.contains("some_metric.__tsid = some_alt_metric.__tsid"),
        "{plan_str}"
    );
    assert!(
        plan.schema()
            .fields()
            .iter()
            .any(|field| field.name() == DATA_SCHEMA_TSID_COLUMN_NAME),
        "{plan_str}"
    );
    assert!(planner.ctx.use_tsid, "{plan_str}");
}

#[tokio::test]
async fn comparison_bool_binary_join_uses_tsid_when_available() {
    let eval_stmt = build_eval_stmt("some_metric > bool some_alt_metric");

    let table_provider = build_test_table_provider_with_tsid(
        &[
            (DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string()),
            (
                DEFAULT_SCHEMA_NAME.to_string(),
                "some_alt_metric".to_string(),
            ),
        ],
        2,
        1,
    )
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    let plan_str = plan.display_indent_schema().to_string();
    assert!(
        plan_str.contains("some_metric.__tsid = some_alt_metric.__tsid"),
        "{plan_str}"
    );
    assert!(!plan_str.contains("tag_0 ="), "{plan_str}");
    assert!(!plan_str.contains("tag_1 ="), "{plan_str}");
}

#[tokio::test]
async fn scalar_count_count_range_keeps_full_window() {
    let plan_str = build_optimized_tsid_plan(
        "scalar(count(count(some_metric) by (tag_0)))",
        1,
        1,
        100_000,
        1,
    )
    .await;
    assert!(plan_str.contains("ScalarCalculate: tags=[]"));
    assert!(plan_str.contains("PromInstantManipulate: range=[0..100000000]"));
    assert!(!plan_str.contains("PromInstantManipulate: range=[99999000..99999000]"));
}

#[tokio::test]
async fn scalar_count_count_rewrite_applies_inside_binary_expr_for_tsid_input() {
    let plan_str = build_optimized_tsid_plan(
        "sum(irate(some_metric[1h])) / scalar(count(count(some_metric) by (tag_0)))",
        2,
        1,
        10,
        300,
    )
    .await;
    assert!(plan_str.contains("Distinct:"), "{plan_str}");
}

#[tokio::test]
async fn nested_count_rewrite_keeps_full_series_key_with_tsid_input() {
    assert_nested_count_rewrite_applies(
        "count(count(some_metric) by (tag_0))",
        "Aggregate: groupBy=[[some_metric.timestamp]], aggr=[[count(Int64(1)) AS count(count(some_metric.field_0))]]"
    )
    .await;
}

#[tokio::test]
async fn nested_sum_count_rewrite_keeps_full_series_key_with_tsid_input() {
    assert_nested_count_rewrite_applies(
        "count(sum(some_metric) by (tag_0))",
        "Aggregate: groupBy=[[some_metric.timestamp]], aggr=[[count(Int64(1)) AS count(sum(some_metric.field_0))]]"
    )
    .await;
}

#[tokio::test]
async fn nested_supported_inner_aggs_rewrite_apply_for_tsid_input() {
    for (query, expected_outer_agg) in [
        (
            "count(avg(some_metric) by (tag_0))",
            "Aggregate: groupBy=[[some_metric.timestamp]], aggr=[[count(Int64(1)) AS count(avg(some_metric.field_0))]]",
        ),
        (
            "count(min(some_metric) by (tag_0))",
            "Aggregate: groupBy=[[some_metric.timestamp]], aggr=[[count(Int64(1)) AS count(min(some_metric.field_0))]]",
        ),
        (
            "count(max(some_metric) by (tag_0))",
            "Aggregate: groupBy=[[some_metric.timestamp]], aggr=[[count(Int64(1)) AS count(max(some_metric.field_0))]]",
        ),
        (
            "count(stddev(some_metric) by (tag_0))",
            "Aggregate: groupBy=[[some_metric.timestamp]], aggr=[[count(Int64(1)) AS count(stddev_pop(some_metric.field_0))]]",
        ),
        (
            "count(stdvar(some_metric) by (tag_0))",
            "Aggregate: groupBy=[[some_metric.timestamp]], aggr=[[count(Int64(1)) AS count(var_pop(some_metric.field_0))]]",
        ),
    ] {
        assert_nested_count_rewrite_applies(query, expected_outer_agg).await;
    }
}

#[tokio::test]
async fn nested_non_count_inner_aggs_rewrite_filter_null_values_for_tsid_input() {
    let count_plan =
        build_optimized_tsid_plan("count(count(some_metric) by (tag_0))", 2, 1, 100_000, 1).await;
    assert!(
        !count_plan.contains("some_metric.field_0 IS NOT NULL"),
        "{count_plan}"
    );

    for query in [
        "count(sum(some_metric) by (tag_0))",
        "count(avg(some_metric) by (tag_0))",
        "count(min(some_metric) by (tag_0))",
        "count(max(some_metric) by (tag_0))",
        "count(stddev(some_metric) by (tag_0))",
        "count(stdvar(some_metric) by (tag_0))",
    ] {
        let plan_str = build_optimized_tsid_plan(query, 2, 1, 100_000, 1).await;
        assert!(
            plan_str.contains("Filter: some_metric.field_0 IS NOT NULL"),
            "{query}: {plan_str}"
        );
    }
}

#[tokio::test]
async fn nested_unsupported_or_non_direct_inner_aggs_do_not_rewrite() {
    assert_nested_count_rewrite_missing("count(group(some_metric) by (tag_0))", 2, 1).await;
    assert_nested_count_rewrite_missing("count(sum(irate(some_metric[1h])) by (tag_0))", 2, 300)
        .await;
}

#[tokio::test]
async fn physical_table_name_is_not_leaked_in_plan() {
    let prom_expr = parser::parse("some_metric").unwrap();
    let eval_stmt = EvalStmt {
        expr: prom_expr,
        start: UNIX_EPOCH,
        end: UNIX_EPOCH
            .checked_add(Duration::from_secs(100_000))
            .unwrap(),
        interval: Duration::from_secs(5),
        lookback_delta: Duration::from_secs(1),
    };

    let table_provider = build_test_table_provider_with_tsid(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
        1,
        1,
    )
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    let plan_str = plan.display_indent_schema().to_string();
    assert!(plan_str.contains("TableScan: phy"), "{plan}");
    assert!(plan_str.contains("SubqueryAlias: some_metric"));
    assert!(plan_str.contains("Filter: phy.__table_id = UInt32(1024)"));
    assert!(!plan_str.contains("TableScan: some_metric"));
}

#[tokio::test]
async fn sum_without_does_not_group_by_tsid() {
    let prom_expr = parser::parse("sum without (tag_0) (some_metric)").unwrap();
    let eval_stmt = EvalStmt {
        expr: prom_expr,
        start: UNIX_EPOCH,
        end: UNIX_EPOCH
            .checked_add(Duration::from_secs(100_000))
            .unwrap(),
        interval: Duration::from_secs(5),
        lookback_delta: Duration::from_secs(1),
    };

    let table_provider = build_test_table_provider_with_tsid(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
        1,
        1,
    )
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    let plan_str = plan.display_indent_schema().to_string();
    assert!(plan_str.contains("PromSeriesDivide: tags=[\"__tsid\"]"));

    let aggr_line = plan_str
        .lines()
        .find(|line| line.contains("Aggregate: groupBy="))
        .unwrap();
    assert!(!aggr_line.contains(DATA_SCHEMA_TSID_COLUMN_NAME));
}

#[tokio::test]
async fn topk_without_does_not_partition_by_tsid() {
    let prom_expr = parser::parse("topk without (tag_0) (1, some_metric)").unwrap();
    let eval_stmt = EvalStmt {
        expr: prom_expr,
        start: UNIX_EPOCH,
        end: UNIX_EPOCH
            .checked_add(Duration::from_secs(100_000))
            .unwrap(),
        interval: Duration::from_secs(5),
        lookback_delta: Duration::from_secs(1),
    };

    let table_provider = build_test_table_provider_with_tsid(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
        1,
        1,
    )
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    let plan_str = plan.display_indent_schema().to_string();
    assert!(plan_str.contains("PromSeriesDivide: tags=[\"__tsid\"]"));

    let window_line = plan_str
        .lines()
        .find(|line| line.contains("WindowAggr: windowExpr=[[row_number()"))
        .unwrap();
    let partition_by = window_line
        .split("PARTITION BY [")
        .nth(1)
        .and_then(|s| s.split("] ORDER BY").next())
        .unwrap();
    assert!(!partition_by.contains(DATA_SCHEMA_TSID_COLUMN_NAME));
}

#[tokio::test]
async fn sum_by_does_not_group_by_tsid() {
    let prom_expr = parser::parse("sum by (__tsid) (some_metric)").unwrap();
    let eval_stmt = EvalStmt {
        expr: prom_expr,
        start: UNIX_EPOCH,
        end: UNIX_EPOCH
            .checked_add(Duration::from_secs(100_000))
            .unwrap(),
        interval: Duration::from_secs(5),
        lookback_delta: Duration::from_secs(1),
    };

    let table_provider = build_test_table_provider_with_tsid(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
        1,
        1,
    )
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    let plan_str = plan.display_indent_schema().to_string();
    assert!(plan_str.contains("PromSeriesDivide: tags=[\"__tsid\"]"));

    let aggr_line = plan_str
        .lines()
        .find(|line| line.contains("Aggregate: groupBy="))
        .unwrap();
    assert!(!aggr_line.contains(DATA_SCHEMA_TSID_COLUMN_NAME));
}

#[tokio::test]
async fn aggregate_over_binary_time_function_expr() {
    for op in ["sum", "min", "max", "avg"] {
        let prom_expr = parser::parse(&format!(
            "{op} by (tag_0, tag_1, tag_2) (time() - some_metric)"
        ))
        .unwrap();
        let eval_stmt = EvalStmt {
            expr: prom_expr,
            start: UNIX_EPOCH,
            end: UNIX_EPOCH
                .checked_add(Duration::from_secs(100_000))
                .unwrap(),
            interval: Duration::from_secs(5),
            lookback_delta: Duration::from_secs(1),
        };

        let table_provider = build_test_table_provider_with_tsid(
            &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
            3,
            1,
        )
        .await;
        let plan =
            PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
                .await
                .unwrap();

        let plan_str = plan.display_indent_schema().to_string();
        let aggr_line = plan_str
            .lines()
            .find(|line| line.contains("Aggregate: groupBy="))
            .unwrap();
        assert!(aggr_line.contains(op), "{plan_str}");
        assert!(aggr_line.contains("first_value"), "{plan_str}");
        assert!(
            !plan
                .schema()
                .fields()
                .iter()
                .any(|field| { field.name() == DATA_SCHEMA_TSID_COLUMN_NAME })
        );
    }
}

#[tokio::test]
async fn topk_by_does_not_partition_by_tsid() {
    let prom_expr = parser::parse("topk by (__tsid) (1, some_metric)").unwrap();
    let eval_stmt = EvalStmt {
        expr: prom_expr,
        start: UNIX_EPOCH,
        end: UNIX_EPOCH
            .checked_add(Duration::from_secs(100_000))
            .unwrap(),
        interval: Duration::from_secs(5),
        lookback_delta: Duration::from_secs(1),
    };

    let table_provider = build_test_table_provider_with_tsid(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
        1,
        1,
    )
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    let plan_str = plan.display_indent_schema().to_string();
    assert!(plan_str.contains("PromSeriesDivide: tags=[\"__tsid\"]"));

    let window_line = plan_str
        .lines()
        .find(|line| line.contains("WindowAggr: windowExpr=[[row_number()"))
        .unwrap();
    let partition_by = window_line
        .split("PARTITION BY [")
        .nth(1)
        .and_then(|s| s.split("] ORDER BY").next())
        .unwrap();
    assert!(!partition_by.contains(DATA_SCHEMA_TSID_COLUMN_NAME));
}

#[tokio::test]
async fn selector_matcher_on_tsid_does_not_use_internal_column() {
    let prom_expr = parser::parse(r#"some_metric{__tsid="123"}"#).unwrap();
    let eval_stmt = EvalStmt {
        expr: prom_expr,
        start: UNIX_EPOCH,
        end: UNIX_EPOCH
            .checked_add(Duration::from_secs(100_000))
            .unwrap(),
        interval: Duration::from_secs(5),
        lookback_delta: Duration::from_secs(1),
    };

    let table_provider = build_test_table_provider_with_tsid(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
        1,
        1,
    )
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    fn collect_filter_cols(plan: &LogicalPlan, out: &mut HashSet<Column>) {
        if let LogicalPlan::Filter(filter) = plan {
            datafusion_expr::utils::expr_to_columns(&filter.predicate, out).unwrap();
        }
        for input in plan.inputs() {
            collect_filter_cols(input, out);
        }
    }

    let mut filter_cols = HashSet::new();
    collect_filter_cols(&plan, &mut filter_cols);
    assert!(
        !filter_cols
            .iter()
            .any(|c| c.name == DATA_SCHEMA_TSID_COLUMN_NAME)
    );
}

#[tokio::test]
async fn tsid_is_not_used_when_physical_table_is_missing() {
    let prom_expr = parser::parse("some_metric").unwrap();
    let eval_stmt = EvalStmt {
        expr: prom_expr,
        start: UNIX_EPOCH,
        end: UNIX_EPOCH
            .checked_add(Duration::from_secs(100_000))
            .unwrap(),
        interval: Duration::from_secs(5),
        lookback_delta: Duration::from_secs(1),
    };

    let catalog_list = MemoryCatalogManager::with_default_setup();

    // Register a metric engine logical table referencing a missing physical table.
    let mut columns = vec![ColumnSchema::new(
        "tag_0".to_string(),
        ConcreteDataType::string_datatype(),
        false,
    )];
    columns.push(
        ColumnSchema::new(
            "timestamp".to_string(),
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
        )
        .with_time_index(true),
    );
    columns.push(ColumnSchema::new(
        "field_0".to_string(),
        ConcreteDataType::float64_datatype(),
        true,
    ));
    let schema = Arc::new(Schema::new(columns));
    let mut options = table::requests::TableOptions::default();
    options
        .extra_options
        .insert(LOGICAL_TABLE_METADATA_KEY.to_string(), "phy".to_string());
    let table_meta = TableMetaBuilder::empty()
        .schema(schema)
        .primary_key_indices(vec![0])
        .value_indices(vec![2])
        .engine(METRIC_ENGINE_NAME.to_string())
        .options(options)
        .next_column_id(1024)
        .build()
        .unwrap();
    let table_info = TableInfoBuilder::default()
        .table_id(1024)
        .name("some_metric")
        .meta(table_meta)
        .build()
        .unwrap();
    let table = EmptyTable::from_table_info(&table_info);
    catalog_list
        .register_table_sync(RegisterTableRequest {
            catalog: DEFAULT_CATALOG_NAME.to_string(),
            schema: DEFAULT_SCHEMA_NAME.to_string(),
            table_name: "some_metric".to_string(),
            table_id: 1024,
            table,
        })
        .unwrap();

    let table_provider = DfTableSourceProvider::new(
        catalog_list,
        false,
        QueryContext::arc(),
        DummyDecoder::arc(),
        false,
    );

    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    let plan_str = plan.display_indent_schema().to_string();
    assert!(plan_str.contains("PromSeriesDivide: tags=[\"tag_0\"]"));
    assert!(!plan_str.contains("PromSeriesDivide: tags=[\"__tsid\"]"));
}

#[tokio::test]
async fn tsid_is_carried_only_when_aggregate_preserves_label_set() {
    let prom_expr = parser::parse("sum by (tag_0) (some_metric)").unwrap();
    let eval_stmt = EvalStmt {
        expr: prom_expr,
        start: UNIX_EPOCH,
        end: UNIX_EPOCH
            .checked_add(Duration::from_secs(100_000))
            .unwrap(),
        interval: Duration::from_secs(5),
        lookback_delta: Duration::from_secs(1),
    };

    let table_provider = build_test_table_provider_with_tsid(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
        1,
        1,
    )
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    let plan_str = plan.display_indent_schema().to_string();
    assert!(plan_str.contains("first_value") && plan_str.contains("__tsid"));
    assert!(
        !plan
            .schema()
            .fields()
            .iter()
            .any(|field| field.name() == DATA_SCHEMA_TSID_COLUMN_NAME)
    );

    // Merging aggregate: label set is reduced, tsid should not be carried.
    let prom_expr = parser::parse("sum(some_metric)").unwrap();
    let eval_stmt = EvalStmt {
        expr: prom_expr,
        start: UNIX_EPOCH,
        end: UNIX_EPOCH
            .checked_add(Duration::from_secs(100_000))
            .unwrap(),
        interval: Duration::from_secs(5),
        lookback_delta: Duration::from_secs(1),
    };
    let table_provider = build_test_table_provider_with_tsid(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
        1,
        1,
    )
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();
    let plan_str = plan.display_indent_schema().to_string();
    assert!(!plan_str.contains("first_value"));
}

#[tokio::test]
async fn or_operator_with_unknown_metric_does_not_require_tsid() {
    let prom_expr = parser::parse("unknown_metric or some_metric").unwrap();
    let eval_stmt = EvalStmt {
        expr: prom_expr,
        start: UNIX_EPOCH,
        end: UNIX_EPOCH
            .checked_add(Duration::from_secs(100_000))
            .unwrap(),
        interval: Duration::from_secs(5),
        lookback_delta: Duration::from_secs(1),
    };

    let table_provider = build_test_table_provider_with_tsid(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
        1,
        1,
    )
    .await;

    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    assert!(
        !plan
            .schema()
            .fields()
            .iter()
            .any(|field| field.name() == DATA_SCHEMA_TSID_COLUMN_NAME)
    );
}

/// `sum by (__name__)` groups by the identity of the series, not by the statement's one name.
///
/// A discovered selector reports each series' identity as a name tag, which the grouping then keeps
/// as a column. Without it every discovered metric falls into one group.
#[tokio::test]
async fn native_sum_by_name_separates_discovered_metrics() {
    let query = "sum by (__name__) ({tag_0=\"x\"})";
    let plan = build_native_fused_plan_with_provider(
        query,
        true,
        metric_discovery_provider(&["alpha_total", "beta_total"]).await,
    )
    .await;
    let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("{plan}"));
    // The grouped discovered source binds each metric name it reads.
    assert_eq!(
        vec!["alpha_total".to_string(), "beta_total".to_string()],
        fused_input_metrics(&plan),
        "{plan}"
    );
    assert_eq!(
        1,
        fused.inputs().len(),
        "the discovered metrics share one input: {plan}"
    );
    // The grouping keeps the name, so the aggregate answers one group per metric rather than one,
    // and the value column is named after the statement's expression.
    let expression = parser::parse(query).unwrap().to_string();
    assert_eq!(
        vec!["timestamp", expression.as_str(), "__name__"],
        plan.schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        "{plan}"
    );
}

/// Every raw source the plan reads, as the metric it names and the field columns it declares.
///
/// A source's tags are the scan's own columns, which never hold `__name__`: the name is the metric
/// the source binds, which the frame reports as a label of its own.
fn fused_sources(plan: &LogicalPlan) -> Vec<(String, Vec<String>)> {
    fn visit(plan: &LogicalPlan, sources: &mut Vec<(String, Vec<String>)>) {
        if let LogicalPlan::Extension(Extension { node }) = plan
            && let Some(source) = node.as_any().downcast_ref::<RawSeriesSource>()
        {
            sources.push((source.metric_name().to_string(), source.fields().to_vec()));
        }
        for input in plan.inputs() {
            visit(input, sources);
        }
    }
    let mut sources = Vec::new();
    visit(plan, &mut sources);
    sources
}

/// A tree reading more than one metric-bound input declares the name each input reports.
///
/// `__name__` is not a column of any scan: it is the name every series of a metric-bound input
/// carries, so a source names it and nothing else. A statement reading one input can only ever
/// report the one name it binds, which no grouping by the name can use to tell two of its groups
/// apart - but a statement reading two binds two names, and `by (__name__)` groups by exactly that
/// identity. Each of those sources therefore declares the name it reports, as a discovered source
/// does, and the output layout names the label the grouping keeps instead of publishing the two
/// metrics under one label set.
#[tokio::test]
async fn native_multi_input_grouping_by_name_declares_each_input_name() {
    for query in [
        // Two aggregates, one per metric table, in one binary.
        "sum by (__name__) (some_metric) + sum by (__name__) (other_metric)",
        // The same pair through set membership, which keeps the left side's answer.
        "sum by (__name__) (some_metric) or sum by (__name__) (other_metric)",
    ] {
        let plan = build_native_fused_plan_with_provider(
            query,
            true,
            native_two_table_provider(vec![]).await,
        )
        .await;
        assert!(
            find_fused_series(&plan).is_some(),
            "`{query}` left the native route: {}",
            plan.display_indent()
        );
        // Each occurrence is bound to the metric table it reads, which is the name the grouping
        // above it groups by.
        let mut metrics = fused_input_metrics(&plan);
        metrics.sort();
        assert_eq!(
            vec!["other_metric".to_string(), "some_metric".to_string()],
            metrics,
            "`{query}`: one input per metric table: {}",
            plan.display_indent()
        );
        // The tree groups by the name on both sides, which is the label the declaration has to
        // carry: `by (__name__)` keeps a label no scan column holds.
        let fused = find_fused_series(&plan).expect("a fused node");
        let (left, right) = match &fused.tree().root().expr {
            NativeExpr::Binary { left, right, .. } => (left, right),
            NativeExpr::Set { left, right, .. } => (left, right),
            other => panic!(
                "`{query}` reads both inputs in one node, not {other:?}: {}",
                plan.display_indent()
            ),
        };
        for side in [left, right] {
            let NativeExpr::Aggregate { op, .. } = &side.expr else {
                panic!(
                    "`{query}`: an operand is not the aggregate it was written as: {}",
                    plan.display_indent()
                );
            };
            assert_eq!(
                Grouping::By(Arc::new([Arc::from(METRIC_NAME)])),
                op.group,
                "`{query}`: both sides group by the name: {}",
                plan.display_indent()
            );
        }
        let declared_names = plan
            .schema()
            .fields()
            .iter()
            .filter(|field| is_metric_name_field(field))
            .count();
        assert_eq!(
            1,
            declared_names,
            "`{query}`: the rows layout declares the name once: {:?}",
            plan.schema()
        );
        assert_eq!(
            METRIC_NAME,
            plan.schema().fields().last().unwrap().name(),
            "`{query}`: the name column comes after the labels: {}",
            plan.display_indent()
        );
    }
}

/// A statement reading one metric-bound input keeps the layout it had: its one name cannot tell
/// two of its own groups apart, so the column stays the appended one rather than a group label.
#[tokio::test]
async fn native_single_input_grouping_by_name_keeps_the_appended_column() {
    let query = "sum by (__name__) (some_metric)";
    let plan =
        build_native_fused_plan_with_provider(query, true, native_two_table_provider(vec![]).await)
            .await;
    assert!(
        find_fused_series(&plan).is_some(),
        "`{query}` left the native route: {}",
        plan.display_indent()
    );
    let expression = parser::parse(query).unwrap().to_string();
    assert_eq!(
        vec!["timestamp", expression.as_str(), METRIC_NAME],
        plan.schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        "{query}: {}",
        plan.display_indent()
    );
}

/// An `or` reports each row's own name, so its column carries the side the row came from rather
/// than the statement's single name.
#[tokio::test]
async fn native_or_declares_the_name_of_each_row() {
    let plan = build_native_fused_plan_with_provider(
        "alpha_total or beta_total",
        true,
        metric_discovery_provider(&["alpha_total", "beta_total"]).await,
    )
    .await;
    assert!(find_fused_series(&plan).is_some(), "{plan:?}");
    let name_field = plan
        .schema()
        .fields()
        .iter()
        .find(|field| is_metric_name_field(field))
        .unwrap_or_else(|| panic!("no declared metric name column in {:?}", plan.schema()));
    assert_eq!(name_field.name(), METRIC_NAME);
    assert_eq!(name_field.data_type(), &ArrowDataType::Utf8);
    assert!(name_field.is_nullable());
}

/// `and` and `unless` report the left side's series, so every row keeps the name of that side.
#[tokio::test]
async fn native_and_and_unless_name_each_row_after_the_left_side() {
    for query in [
        "alpha_total and beta_total",
        "alpha_total unless beta_total",
    ] {
        let plan = build_native_fused_plan_with_provider(
            query,
            true,
            metric_discovery_provider(&["alpha_total", "beta_total"]).await,
        )
        .await;
        assert!(find_fused_series(&plan).is_some(), "{query}: {plan:?}");
        let name_field = plan
            .schema()
            .fields()
            .iter()
            .find(|field| is_metric_name_field(field))
            .unwrap_or_else(|| panic!("{query}: no declared name column in {:?}", plan.schema()));
        assert_eq!(name_field.name(), METRIC_NAME, "{query}");
    }
}

#[tokio::test]
async fn aggregate_avg() {
    do_aggregate_expr_plan("avg", "avg").await;
}

#[tokio::test]
async fn aggregate_count() {
    do_aggregate_expr_plan_with_display("count", "count", "count", "Int64").await;
}

#[tokio::test]
async fn aggregate_min() {
    do_aggregate_expr_plan_with_display("min", "min", "prom_min", "Float64;N").await;
}

#[tokio::test]
async fn aggregate_max() {
    do_aggregate_expr_plan_with_display("max", "max", "prom_max", "Float64;N").await;
}

#[tokio::test]
async fn aggregate_group() {
    // Regression test for `group()` aggregator.
    // PromQL: sum(group by (cluster)(kubernetes_build_info{service="kubernetes",job="apiserver"}))
    // should be plannable, and `group()` should produce constant 1 for each group.
    let prom_expr = parser::parse(
        "sum(group by (cluster)(kubernetes_build_info{service=\"kubernetes\",job=\"apiserver\"}))",
    )
    .unwrap();
    let eval_stmt = EvalStmt {
        expr: prom_expr,
        start: UNIX_EPOCH,
        end: UNIX_EPOCH
            .checked_add(Duration::from_secs(100_000))
            .unwrap(),
        interval: Duration::from_secs(5),
        lookback_delta: Duration::from_secs(1),
    };

    let table_provider = build_test_table_provider_with_fields(
        &[(
            DEFAULT_SCHEMA_NAME.to_string(),
            "kubernetes_build_info".to_string(),
        )],
        &["cluster", "service", "job"],
    )
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    let plan_str = plan.display_indent_schema().to_string();
    assert!(plan_str.contains("max(Float64(1"));
}

#[tokio::test]
async fn aggregate_stddev() {
    do_aggregate_expr_plan("stddev", "stddev_pop").await;
}

#[tokio::test]
async fn aggregate_stdvar() {
    do_aggregate_expr_plan("stdvar", "var_pop").await;
}

// TODO(ruihang): add range fn tests once exprs are ready.

// {
//     input: "some_metric{tag_0="foo"} + some_metric{tag_0="bar"}",
//     expected: &BinaryExpr{
//         Op: ADD,
//         LHS: &VectorSelector{
//             Name: "a",
//             LabelMatchers: []*labels.Matcher{
//                     MustLabelMatcher(labels.MatchEqual, "tag_0", "foo"),
//                     MustLabelMatcher(labels.MatchEqual, model.MetricNameLabel, "some_metric"),
//             },
//         },
//         RHS: &VectorSelector{
//             Name: "sum",
//             LabelMatchers: []*labels.Matcher{
//                     MustLabelMatcher(labels.MatchxEqual, "tag_0", "bar"),
//                     MustLabelMatcher(labels.MatchEqual, model.MetricNameLabel, "some_metric"),
//             },
//         },
//         VectorMatching: &VectorMatching{},
//     },
// },
#[tokio::test]
async fn binary_op_column_column() {
    let prom_expr =
        parser::parse(r#"some_metric{tag_0="foo"} + some_metric{tag_0="bar"}"#).unwrap();
    let eval_stmt = EvalStmt {
        expr: prom_expr,
        start: UNIX_EPOCH,
        end: UNIX_EPOCH
            .checked_add(Duration::from_secs(100_000))
            .unwrap(),
        interval: Duration::from_secs(5),
        lookback_delta: Duration::from_secs(1),
    };

    let table_provider = build_test_table_provider(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
        1,
        1,
    )
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    let expected = String::from(
        "Projection: rhs.tag_0, rhs.timestamp, CAST(lhs.field_0 AS Float64) + CAST(rhs.field_0 AS Float64) AS lhs.field_0 + rhs.field_0 [tag_0:Utf8, timestamp:Timestamp(ms), lhs.field_0 + rhs.field_0:Float64;N]\
            \n  Inner Join: lhs.tag_0 = rhs.tag_0, lhs.timestamp = rhs.timestamp [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n    SubqueryAlias: lhs [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n      PromInstantManipulate: range=[0..100000000], lookback=[1000], interval=[5000], time index=[timestamp] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n        PromSeriesDivide: tags=[\"tag_0\"] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n          Sort: some_metric.tag_0 ASC NULLS FIRST, some_metric.timestamp ASC NULLS FIRST [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n            Filter: some_metric.tag_0 = Utf8(\"foo\") AND some_metric.tag_0 = Utf8(\"bar\") AND some_metric.timestamp >= TimestampMillisecond(-999, None) AND some_metric.timestamp <= TimestampMillisecond(100000000, None) [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n              TableScan: some_metric [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n    SubqueryAlias: rhs [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n      PromInstantManipulate: range=[0..100000000], lookback=[1000], interval=[5000], time index=[timestamp] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n        PromSeriesDivide: tags=[\"tag_0\"] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n          Sort: some_metric.tag_0 ASC NULLS FIRST, some_metric.timestamp ASC NULLS FIRST [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n            Filter: some_metric.tag_0 = Utf8(\"bar\") AND some_metric.tag_0 = Utf8(\"foo\") AND some_metric.timestamp >= TimestampMillisecond(-999, None) AND some_metric.timestamp <= TimestampMillisecond(100000000, None) [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n              TableScan: some_metric [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]",
    );

    assert_eq!(plan.display_indent_schema().to_string(), expected);
}

async fn indie_query_plan(query: &str) -> String {
    let prom_expr = parser::parse(query).unwrap();
    let eval_stmt = EvalStmt {
        expr: prom_expr,
        start: UNIX_EPOCH,
        end: UNIX_EPOCH
            .checked_add(Duration::from_secs(100_000))
            .unwrap(),
        interval: Duration::from_secs(5),
        lookback_delta: Duration::from_secs(1),
    };

    let table_provider = build_test_table_provider(
        &[
            (DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string()),
            (
                "greptime_private".to_string(),
                "some_alt_metric".to_string(),
            ),
        ],
        1,
        1,
    )
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    plan.display_indent_schema().to_string()
}

async fn indie_query_plan_compare<T: AsRef<str>>(query: &str, expected: T) {
    let plan = indie_query_plan(query).await;
    assert_eq!(plan, expected.as_ref());
}

#[tokio::test]
async fn binary_op_literal_column() {
    let query = r#"1 + some_metric{tag_0="bar"}"#;
    let expected = String::from(
        "Projection: some_metric.tag_0, some_metric.timestamp, Float64(1) + CAST(some_metric.field_0 AS Float64) AS Float64(1) + field_0 [tag_0:Utf8, timestamp:Timestamp(ms), Float64(1) + field_0:Float64;N]\
            \n  PromInstantManipulate: range=[0..100000000], lookback=[1000], interval=[5000], time index=[timestamp] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n    PromSeriesDivide: tags=[\"tag_0\"] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n      Sort: some_metric.tag_0 ASC NULLS FIRST, some_metric.timestamp ASC NULLS FIRST [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n        Filter: some_metric.tag_0 = Utf8(\"bar\") AND some_metric.timestamp >= TimestampMillisecond(-999, None) AND some_metric.timestamp <= TimestampMillisecond(100000000, None) [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n          TableScan: some_metric [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]",
    );

    indie_query_plan_compare(query, expected).await;
}

#[tokio::test]
async fn binary_op_literal_literal() {
    let query = r#"1 + 1"#;
    let expected = r#"EmptyMetric: range=[0..100000000], interval=[5000] [time:Timestamp(ms), value:Float64;N]
  TableScan: dummy [time:Timestamp(ms), value:Float64;N]"#;
    indie_query_plan_compare(query, expected).await;
}

#[tokio::test]
async fn simple_bool_grammar() {
    let query = "some_metric != bool 1.2345";
    let expected = String::from(
        "Projection: some_metric.tag_0, some_metric.timestamp, CAST(prom_ne(some_metric.field_0, Float64(1.2345)) AS Float64) AS field_0 != Float64(1.2345) [tag_0:Utf8, timestamp:Timestamp(ms), field_0 != Float64(1.2345):Float64;N]\
            \n  PromInstantManipulate: range=[0..100000000], lookback=[1000], interval=[5000], time index=[timestamp] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n    PromSeriesDivide: tags=[\"tag_0\"] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n      Sort: some_metric.tag_0 ASC NULLS FIRST, some_metric.timestamp ASC NULLS FIRST [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n        Filter: some_metric.timestamp >= TimestampMillisecond(-999, None) AND some_metric.timestamp <= TimestampMillisecond(100000000, None) [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n          TableScan: some_metric [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]",
    );

    indie_query_plan_compare(query, expected).await;
}

#[tokio::test]
async fn bool_with_additional_arithmetic() {
    let query = "some_metric + (1 == bool 2)";
    let expected = String::from(
        "Projection: some_metric.tag_0, some_metric.timestamp, CAST(some_metric.field_0 AS Float64) + CAST(prom_eq(Float64(1), Float64(2)) AS Float64) AS field_0 + Float64(1) = Float64(2) [tag_0:Utf8, timestamp:Timestamp(ms), field_0 + Float64(1) = Float64(2):Float64;N]\
            \n  PromInstantManipulate: range=[0..100000000], lookback=[1000], interval=[5000], time index=[timestamp] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n    PromSeriesDivide: tags=[\"tag_0\"] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n      Sort: some_metric.tag_0 ASC NULLS FIRST, some_metric.timestamp ASC NULLS FIRST [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n        Filter: some_metric.timestamp >= TimestampMillisecond(-999, None) AND some_metric.timestamp <= TimestampMillisecond(100000000, None) [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n          TableScan: some_metric [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]",
    );

    indie_query_plan_compare(query, expected).await;
}

#[tokio::test]
async fn simple_unary() {
    let query = "-some_metric";
    let expected = String::from(
        "Projection: some_metric.tag_0, some_metric.timestamp, (- some_metric.field_0) AS (- field_0) [tag_0:Utf8, timestamp:Timestamp(ms), (- field_0):Float64;N]\
            \n  PromInstantManipulate: range=[0..100000000], lookback=[1000], interval=[5000], time index=[timestamp] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n    PromSeriesDivide: tags=[\"tag_0\"] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n      Sort: some_metric.tag_0 ASC NULLS FIRST, some_metric.timestamp ASC NULLS FIRST [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n        Filter: some_metric.timestamp >= TimestampMillisecond(-999, None) AND some_metric.timestamp <= TimestampMillisecond(100000000, None) [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n          TableScan: some_metric [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]",
    );

    indie_query_plan_compare(query, expected).await;
}

#[tokio::test]
async fn increase_aggr() {
    let query = "increase(some_metric[5m])";
    let expected = String::from(
        "Filter: prom_increase(timestamp_range,field_0,timestamp,Int64(300000)) IS NOT NULL [timestamp:Timestamp(ms), prom_increase(timestamp_range,field_0,timestamp,Int64(300000)):Float64;N, tag_0:Utf8]\
            \n  Projection: some_metric.timestamp, prom_increase(timestamp_range, field_0, some_metric.timestamp, Int64(300000)) AS prom_increase(timestamp_range,field_0,timestamp,Int64(300000)), some_metric.tag_0 [timestamp:Timestamp(ms), prom_increase(timestamp_range,field_0,timestamp,Int64(300000)):Float64;N, tag_0:Utf8]\
            \n    PromRangeManipulate: req range=[0..100000000], interval=[5000], eval range=[300000], time index=[timestamp], values=[\"field_0\"] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Dictionary(Int64, Float64);N, timestamp_range:Dictionary(Int64, Timestamp(ms))]\
            \n      PromSeriesNormalize: offset=[0], time index=[timestamp], filter NaN: [true] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n        PromSeriesDivide: tags=[\"tag_0\"] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n          Sort: some_metric.tag_0 ASC NULLS FIRST, some_metric.timestamp ASC NULLS FIRST [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n            Filter: some_metric.timestamp >= TimestampMillisecond(-299999, None) AND some_metric.timestamp <= TimestampMillisecond(100000000, None) [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n              TableScan: some_metric [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]",
    );

    indie_query_plan_compare(query, expected).await;
}

#[tokio::test]
async fn predict_linear_injects_the_eval_timestamp() {
    // The fourth argument is the evaluation instant of each row, which the fold offset
    // recovers from the row's time index (here: no `@` and no `offset`, so the step itself).
    let query = "predict_linear(some_metric[5m], 60)";
    let expected = String::from(
        "Filter: prom_predict_linear(timestamp_range,field_0,Float64(60)) IS NOT NULL [timestamp:Timestamp(ms), prom_predict_linear(timestamp_range,field_0,Float64(60)):Float64;N, tag_0:Utf8]\
        \n  Projection: some_metric.timestamp, prom_predict_linear(timestamp_range, field_0, CAST(Float64(60) AS Int64), CAST(CAST(some_metric.timestamp AS Int64) + Int64(0) AS Timestamp(ms))) AS prom_predict_linear(timestamp_range,field_0,Float64(60)), some_metric.tag_0 [timestamp:Timestamp(ms), prom_predict_linear(timestamp_range,field_0,Float64(60)):Float64;N, tag_0:Utf8]\
        \n    PromRangeManipulate: req range=[0..100000000], interval=[5000], eval range=[300000], time index=[timestamp], values=[\"field_0\"] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Dictionary(Int64, Float64);N, timestamp_range:Dictionary(Int64, Timestamp(ms))]\
        \n      PromSeriesNormalize: offset=[0], time index=[timestamp], filter NaN: [true] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
        \n        PromSeriesDivide: tags=[\"tag_0\"] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
        \n          Sort: some_metric.tag_0 ASC NULLS FIRST, some_metric.timestamp ASC NULLS FIRST [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
        \n            Filter: some_metric.timestamp >= TimestampMillisecond(-299999, None) AND some_metric.timestamp <= TimestampMillisecond(100000000, None) [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
        \n              TableScan: some_metric [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]",
    );

    indie_query_plan_compare(query, expected).await;
}

/// The evaluation instant follows the selector's fold offset, not the projection's: an
/// `@`-anchored selector is folded with `at_offset`, which is what the window's timestamps were
/// shifted by. The evaluation starts at 0s here, so `@ 100` anchors 100s in the future and
/// yields `at_offset` = -100000ms.
#[tokio::test]
async fn predict_linear_eval_ts_follows_the_fold_offset() {
    for (query, expected_offset) in [
        (
            "predict_linear(some_metric[5m] @ 100, 60)",
            "Int64(-100000)",
        ),
        (
            "predict_linear(some_metric[5m] offset 2m, 60)",
            "Int64(120000)",
        ),
    ] {
        let plan = indie_query_plan(query).await;
        assert!(
            plan.contains(&format!(
                "some_metric.timestamp AS Int64) + {expected_offset}"
            )),
            "{query}\n{plan}"
        );
    }
}

async fn native_histogram_plan(query: &str) -> String {
    let table_provider = build_test_native_histogram_table_provider("some_metric").await;
    let plan = PromPlanner::stmt_to_plan(
        table_provider,
        &build_eval_stmt(query),
        &build_query_engine_state(),
    )
    .await
    .unwrap();
    plan.display_indent_schema().to_string()
}

/// A histogram fold over a set operation or a collapsing rewrite runs natively.
///
/// A set operation hands its fold histograms of a kind its two sides agree on, so the fold binds
/// histogram state and runs once above the set's frames.
#[tokio::test]
async fn histogram_folds_over_sets_and_collected_rewrites() {
    for query in [
        "sum(some_metric or some_metric)",
        "sum(some_metric and some_metric)",
    ] {
        let table_provider =
            build_test_native_histogram_table_provider_with_stable_keys("some_metric").await;
        let plan = build_native_fused_plan_with_provider(query, true, table_provider).await;
        let display = plan.display_indent_schema().to_string();
        assert!(
            !display.contains("prom_native_histogram_agg_sum("),
            "{query} kept the legacy histogram aggregate: {display}"
        );
        let fused = find_fused_series(&plan)
            .unwrap_or_else(|| panic!("{query} left the native route: {display}"));
        assert!(
            matches!(fused.tree().root().expr, NativeExpr::Aggregate { .. }),
            "{query} does not fold natively: {display}"
        );
        assert_eq!(
            &native_histogram_value_type().as_arrow_type(),
            native_value_field(fused, query).data_type(),
            "{query} answers the histograms it folded: {display}"
        );
    }
    // A fold over a collapsing rewrite reads what the canonical merge collected from every
    // partition: the merge is a segment boundary, and the fold runs once above it natively.
    let table_provider =
        build_test_native_histogram_table_provider_with_stable_keys("some_metric").await;
    let plan = build_native_fused_plan_with_provider(
        "sum(label_replace(some_metric, \"tag_0\", \"x\", \"tag_0\", \".*\"))",
        true,
        table_provider,
    )
    .await;
    let display = plan.display_indent_schema().to_string();
    assert!(
        !display.contains("prom_native_histogram_agg_sum("),
        "the collected histogram fold kept the existing plan: {display}"
    );
    assert!(
        find_fused_series(&plan).is_some(),
        "the collected histogram fold left the route: {display}"
    );

    // A float-producing window still answers on the route: its count, not the input histogram,
    // reaches the fold. The name `count_over_time` drops is the one every series of a single-metric
    // scan shares, and these tables' key columns always decode a value, so the labels are the whole
    // proof and nothing collects the prefix - and a prefix nothing collects is exactly what the
    // split folds: the statement runs as a region-side partial aggregate and a final fold above it.
    let table_provider =
        build_test_native_histogram_table_provider_with_stable_keys("some_metric").await;
    let plan = build_native_fused_plan_with_provider(
        "sum(count_over_time(some_metric[5m]))",
        true,
        table_provider,
    )
    .await;
    let display = plan.display_indent_schema().to_string();
    let partial = find_fused_series(&plan)
        .unwrap_or_else(|| panic!("the float prefix left the native route: {display}"));
    assert!(
        find_final_split(&plan).is_some(),
        "the uncollected prefix did not split: {display}"
    );
    assert!(
        matches!(partial.tree().root().expr, NativeExpr::Aggregate { .. }),
        "the state-exporting producer folds: {}\n{display}",
        partial.tree()
    );
}

/// A label rewrite does not make a float answer fall back.
///
/// The canonicalization pass wraps a collapsed rewrite in a merge, which the kind walk used to
/// leave undescribed. "Cannot name it" then read as "possibly a histogram", so
/// `label_replace(histogram_count(h), ...)` kept the existing plan even though it answers floats.
/// The walk now names a merge (it concatenates samples of one field) and a set operation (its sides
/// agree on the kind), so that statement stays on the route - while a fold above the collection the
/// same rewrite's input needs, and a histogram that really does enter an aggregate or stand on a
/// canonical merge, still keep the existing plan.
#[tokio::test]
async fn a_label_rewrite_keeps_a_float_answer_on_the_route() {
    let query = "label_replace(histogram_count(some_metric), \"tag_0\", \"x\", \"tag_0\", \".*\")";
    let table_provider =
        build_test_native_histogram_table_provider_with_stable_keys("some_metric").await;
    let plan = build_native_fused_plan_with_provider(query, true, table_provider).await;
    let display = plan.display_indent_schema().to_string();
    let fused = find_fused_series(&plan)
        .unwrap_or_else(|| panic!("{query} left the route instead of answering: {display}"));
    // The value column is resolved by its type: the expression names it, so the compiled field
    // name is not what a reader can address.
    let field = native_value_field(fused, &format!("{query}: {display}"));
    assert_eq!(
        &ArrowDataType::Float64,
        field.data_type(),
        "{query} declared a histogram column for a float answer: {display}"
    );
    // A histogram answer standing on the same collection crosses it: the merge carries histogram
    // frames, and where the statement answers a float the map reducing them sits above the boundary.
    // Both orderings are admitted because the merge only concatenates one field's samples - what it
    // carries is its child's business - so each of these names the kind it publishes.
    for (query, histogram) in [
        (
            "label_replace(some_metric, \"tag_0\", \"x\", \"tag_0\", \".*\")",
            true,
        ),
        (
            "histogram_count(label_replace(some_metric, \"tag_0\", \"x\", \"tag_0\", \".*\"))",
            false,
        ),
        (
            "sum(histogram_count(label_replace(some_metric, \"tag_0\", \"x\", \"tag_0\", \".*\")))",
            false,
        ),
    ] {
        let table_provider =
            build_test_native_histogram_table_provider_with_stable_keys("some_metric").await;
        let plan = build_native_fused_plan_with_provider(query, true, table_provider).await;
        let display = plan.display_indent_schema().to_string();
        let fused = find_fused_series(&plan)
            .unwrap_or_else(|| panic!("{query} left the route instead of answering: {display}"));
        assert_eq!(
            if histogram {
                native_histogram_value_type().as_arrow_type()
            } else {
                ArrowDataType::Float64
            },
            *native_value_field(fused, &format!("{query}: {display}")).data_type(),
            "{query} declared the wrong column kind: {display}"
        );
        let trees = fused_trees(&plan);
        assert!(
            trees
                .iter()
                .any(|tree| tree.contains("Merge: canonical label-set merge")),
            "{query} answers without the merge the rewrite needs: {trees:?}"
        );
    }
    // The map inside the rewrite answers a float, so the one collection left is the rewrite's own,
    // and a fold above that merge does not carry a histogram: the name `histogram_count` drops is
    // the one every series of a single-metric scan shares, which the labels alone prove. The
    // statement therefore stays on the route, where it was collected twice before.
    let query =
        "sum(label_replace(histogram_count(some_metric), \"tag_0\", \"x\", \"tag_0\", \".*\"))";
    let table_provider =
        build_test_native_histogram_table_provider_with_stable_keys("some_metric").await;
    let plan = build_native_fused_plan_with_provider(query, true, table_provider).await;
    let display = plan.display_indent_schema().to_string();
    let fused = find_fused_series(&plan)
        .unwrap_or_else(|| panic!("{query} left the route instead of answering: {display}"));
    let field = native_value_field(fused, &format!("{query}: {display}"));
    assert_eq!(
        &ArrowDataType::Float64,
        field.data_type(),
        "{query} declared a histogram column for a float answer: {display}"
    );
}

#[tokio::test]
async fn a_segmented_parent_answers_the_kind_of_the_uncut_root() {
    // Both operands answer floats, so the parent's column is the float one whatever the segments
    // below it read: a kind taken from the scan's histogram field would declare the wrong column.
    for query in [
        "count_over_time(some_metric[5m]) + on (__name__) count_over_time(some_metric[5m])",
        "histogram_count(some_metric) + on (__name__) histogram_count(some_metric)",
    ] {
        let table_provider =
            build_test_native_histogram_table_provider_with_stable_keys("some_metric").await;
        let plan = build_native_fused_plan_with_provider(query, true, table_provider).await;
        let display = plan.display_indent_schema().to_string();
        let fused = find_fused_series(&plan).unwrap_or_else(|| {
            panic!("{query} left the native route instead of segmenting: {display}")
        });
        let field = native_value_field(fused, &format!("{query}: {display}"));
        assert_eq!(
            &ArrowDataType::Float64,
            field.data_type(),
            "{query} declared the wrong column kind: {display}"
        );
    }
    // A histogram answer through the same match stays on the route as long as nothing collects it:
    // `some_metric * 2` drops the metadata labels over one metric, which the labels prove, so no
    // merge carries histogram frames and the gate that refuses one is never reached.
    let query = "some_metric * 2 + on (__name__) some_metric * 2";
    let table_provider =
        build_test_native_histogram_table_provider_with_stable_keys("some_metric").await;
    let plan = build_native_fused_plan_with_provider(query, true, table_provider).await;
    let display = plan.display_indent_schema().to_string();
    assert!(
        find_fused_series(&plan).is_some(),
        "{query} left the native route although nothing collects it: {display}"
    );
    let mut pending = vec![&plan];
    while let Some(node) = pending.pop() {
        if let LogicalPlan::Extension(Extension { node }) = node
            && let Some(fused) = node.as_any().downcast_ref::<FusedSeries>()
        {
            assert!(
                !matches!(fused.tree().root().expr, NativeExpr::Merge { .. }),
                "{query} collects a histogram answer: {}\n{display}",
                fused.tree()
            );
        }
        pending.extend(node.inputs());
    }
}

#[tokio::test]
async fn native_histogram_selector_plans_a_native_producer() {
    let table_provider = build_test_native_histogram_table_provider("some_metric").await;
    let plan = build_native_fused_plan_with_provider("some_metric", true, table_provider).await;
    let display = plan.display_indent_schema().to_string();
    assert!(display.contains("Input: raw samples source=0"), "{display}");
    assert!(!display.contains("HistogramFold:"), "{display}");
    let fused = find_fused_series(&plan).expect("the statement plans to a native producer");
    // The output field column is the canonical native histogram struct.
    let field = native_value_field(fused, "some_metric");
    assert_eq!(
        &native_histogram_value_type().as_arrow_type(),
        field.data_type(),
        "{display}"
    );
}

/// A metadata tag in the binding collects a histogram statement onto a canonical boundary.
///
/// `__unit__` leaves with the metric name a kernel drops, and a scan that carries it can hold two
/// series that agree on everything else, so the drop is not proved and is collected - and for a
/// histogram answer that collection is a canonical merge carrying histogram frames. It is the
/// boundary a float answer gets: a producer running the statement's own tree per partition, the
/// router collecting one label set from every partition with the kernel that merges floats as it
/// merges histograms, and a consumer answering the histogram column above it. The same statement
/// over a table whose tags carry no metadata label is proved by its labels, so nothing is collected
/// and the histogram answer is one node.
#[tokio::test]
async fn a_metadata_tag_in_the_binding_answers_a_histogram_statement_over_a_canonical_boundary() {
    for query in ["rate(some_metric[5m])", "some_metric * 2"] {
        let table_provider =
            build_test_native_histogram_table_provider_with_metadata_tag("some_metric").await;
        let plan = build_native_fused_plan_with_provider(query, true, table_provider).await;
        let display = plan.display_indent_schema().to_string();
        let fused = find_fused_series(&plan)
            .unwrap_or_else(|| panic!("`{query}` left the route instead of answering: {display}"));
        assert_eq!(
            &native_histogram_value_type().as_arrow_type(),
            native_value_field(fused, &format!("`{query}`: {display}")).data_type(),
            "`{query}` declared something other than the histogram it answers: {display}"
        );
        // The merge is the collection the drop is paid for, and it answers what its child answers:
        // the statement's kind, histograms included.
        let trees = fused_trees(&plan);
        assert!(
            trees
                .iter()
                .any(|tree| tree.contains("Merge: canonical label-set merge")),
            "`{query}` answers without the merge its drop is collected into: {trees:?}"
        );
        // What crosses the boundary is the histogram payload itself: the merge that collected the
        // drop answers histograms, so the frames the producer hands over are histogram frames.
        assert!(
            fused_merges_answer_histograms(&plan),
            "`{query}` collected a field that is not the histogram it answers: {display}"
        );
    }
    // Over a table whose tags carry no metadata label the labels alone prove the drop, so the
    // answer is one node and nothing collects it.
    for query in ["rate(some_metric[5m])", "some_metric * 2"] {
        let table_provider =
            build_test_native_histogram_table_provider_with_stable_keys("some_metric").await;
        let plan = build_native_fused_plan_with_provider(query, true, table_provider).await;
        let display = plan.display_indent_schema().to_string();
        let trees = fused_trees(&plan);
        assert!(
            find_fused_series(&plan).is_some(),
            "`{query}`: the proved drop left the route: {display}"
        );
        assert!(
            !trees.iter().any(|tree| tree.starts_with("Merge")),
            "`{query}` collected a proved drop: {trees:?}"
        );
    }
}

/// A float answer reduces the histograms a boundary carried, and the boundary stays below it.
///
/// `histogram_count(rate(h[5m]))` answers a float, so nothing about its root kind says how the
/// window below it is carried: `rate` drops the metadata labels over a binding that carries
/// `__unit__`, so the window is collected into a canonical merge that hands histogram frames across
/// the boundary, and
/// `histogram_count` maps those histograms to floats above it. The frames the producer publishes are
/// still histogram frames - the payload struct is what says so - and the consumer answers the float
/// column.
#[tokio::test]
async fn a_float_answer_reduces_the_histograms_a_boundary_carried() {
    let query = "histogram_count(rate(some_metric[5m]))";
    let table_provider =
        build_test_native_histogram_table_provider_with_metadata_tag("some_metric").await;
    let plan = build_native_fused_plan_with_provider(query, true, table_provider).await;
    let display = plan.display_indent_schema().to_string();
    let fused = find_fused_series(&plan)
        .unwrap_or_else(|| panic!("`{query}` left the route instead of answering: {display}"));
    assert_eq!(
        &ArrowDataType::Float64,
        native_value_field(fused, &format!("`{query}`: {display}")).data_type(),
        "`{query}` declared a histogram column for a float answer: {display}"
    );
    let trees = fused_trees(&plan);
    let boundary = trees
        .iter()
        .find(|tree| tree.contains("Merge: canonical label-set merge"))
        .unwrap_or_else(|| panic!("`{query}` answers without the collected window: {trees:?}"));
    // What the merge collects is the window that dropped the name, and the field it hands over is
    // the histogram payload: the native frame schema carries the histogram struct's own columns.
    // The window runs below the boundary - in its tree when the segment holds both, in the segment
    // the boundary reads when the plan splits them - and either way this is the window it collects.
    assert!(
        boundary.contains("Window: rate ")
            || trees.iter().any(|tree| tree.contains("Window: rate ")),
        "`{query}`: the boundary collects something other than the window: {boundary} {trees:?}"
    );
    // The frames the boundary hands over hold histograms, which is what says the map above it reads
    // histograms rather than floats handed to it in their place.
    assert!(
        fused_merges_answer_histograms(&plan),
        "`{query}`: the boundary carries a field that is not a histogram: {display}"
    );
    // The map that answers the float reads the collected frames, so it sits above the boundary.
    let reducing = trees
        .iter()
        .position(|tree| tree.contains("histogram_count"))
        .unwrap_or_else(|| panic!("`{query}` has no map that reduces the histograms: {trees:?}"));
    let collecting = trees
        .iter()
        .position(|tree| tree.contains("Merge: canonical label-set merge"))
        .expect("the boundary was found above");
    assert!(
        reducing != collecting,
        "`{query}`: the reduction is the boundary itself: {trees:?}"
    );
}

/// A histogram answer that crosses a collected drop still segments.
///
/// The tree's two operands each drop the metadata labels over a binding that carries `__unit__`, so
/// each is collected, and the match above them reads a histogram from each side. Segmentation cuts the tree into
/// segments that run where their inputs are read and keeps the collected boundary as a frame stage,
/// exactly as it does for a float answer - so the histogram frames cross a boundary that is not the
/// statement's own root.
#[tokio::test]
async fn a_segmented_histogram_answer_crosses_its_collected_boundary() {
    let query = "some_metric * 2 + on (__name__) some_metric * 2";
    let table_provider =
        build_test_native_histogram_table_provider_with_metadata_tag("some_metric").await;
    let plan = build_native_fused_plan_with_provider(query, true, table_provider).await;
    let display = plan.display_indent_schema().to_string();
    let fused = find_fused_series(&plan)
        .unwrap_or_else(|| panic!("`{query}` left the route instead of answering: {display}"));
    assert_eq!(
        &native_histogram_value_type().as_arrow_type(),
        native_value_field(fused, &format!("`{query}`: {display}")).data_type(),
        "`{query}` declared something other than the histogram it answers: {display}"
    );
    let trees = fused_trees(&plan);
    assert!(
        trees.len() > 1,
        "`{query}` answers in one node, so nothing was segmented: {trees:?}"
    );
    let collected = trees
        .iter()
        .filter(|tree| tree.contains("Merge: canonical label-set merge"))
        .collect::<Vec<_>>();
    assert_eq!(
        2,
        collected.len(),
        "`{query}`: each operand pays for its own drop: {trees:?}"
    );
    assert!(
        fused_merges_answer_histograms(&plan),
        "`{query}` collected a field that is not a histogram: {display}"
    );
}

/// `sum` and `avg` over native histograms fold and merge their own state, so the statement is
/// admitted and its answer column is the canonical histogram struct.
///
/// The single-selector split answers them: the producer folds each partition's histograms into a
/// `Partial` state and the final node merges that state above the series router. The gate cannot
/// look at the root alone: `sum(h) * 2` has a binary root and the fold sits below it, so the value
/// entering each aggregate is what decides. A scalar multiple of a histogram - a negation included -
/// is a histogram, which this route's binary kernel answers. The shapes the split declines are
/// segmented instead, which `a_histogram_fold_the_split_declines_is_segmented` pins.
#[tokio::test]
async fn a_histogram_sum_or_avg_folds_natively() {
    for query in [
        "sum(some_metric)",
        "avg(some_metric)",
        "sum(rate(some_metric[5m]))",
        "avg by (tag_0) (some_metric)",
        "sum(some_metric) * 2",
        "sum(some_metric) / 2",
        "avg(some_metric) + 1",
        "-sum(some_metric)",
    ] {
        let table_provider = build_test_native_histogram_table_provider("some_metric").await;
        let plan = build_native_fused_plan_with_provider(query, true, table_provider).await;
        let display = plan.display_indent_schema().to_string();
        let final_node = find_final_split(&plan)
            .unwrap_or_else(|| panic!("{query} kept the existing plan: {display}"));
        assert!(
            partial_below(final_node).is_some(),
            "{query} lost the partial half of its split: {display}"
        );
        assert_eq!(
            &native_histogram_value_type().as_arrow_type(),
            native_value_field(final_node, query).data_type(),
            "{query} answered something other than the histogram it folded: {display}"
        );
    }
}

/// An aggregate over a float produced from histograms still runs natively.
///
/// `count_over_time` answers a count per window, so what the aggregate folds is floats even though
/// the series it reads are histograms.
#[tokio::test]
async fn a_float_prefix_over_histograms_aggregates_natively() {
    let table_provider = build_test_native_histogram_table_provider("some_metric").await;
    let plan = build_native_fused_plan_with_provider(
        "sum(count_over_time(some_metric[5m]))",
        true,
        table_provider,
    )
    .await;
    // A natively answered aggregate is the split: a partial producer exports state and the final
    // fused node above the state router folds it, so the plan holds a fused node and no legacy
    // histogram fold.
    assert!(
        find_fused_series(&plan).is_some(),
        "the statement left the native route: {}",
        plan.display_indent_schema()
    );
}

/// A histogram is counted by `count`/`group` and skipped by `min`/`max`/`stddev`/`stdvar`/`quantile`,
/// so all of them fold it natively into a float answer.
///
/// Prometheus counts every present sample whatever its type is, answers `1` for a non-empty group,
/// and ignores a histogram where it would have to order or average the values. The second half pins
/// that the statement still plans natively, without a recorded decline, when the split declines it.
#[tokio::test]
async fn presence_and_order_aggregates_fold_histograms_natively() {
    for query in [
        "count(some_metric)",
        "group(some_metric)",
        "min(some_metric)",
        "max(some_metric)",
        "stddev(some_metric)",
        "stdvar(some_metric)",
        "quantile(0.9, some_metric)",
    ] {
        let table_provider = build_test_native_histogram_table_provider("some_metric").await;
        let plan = build_native_fused_plan_with_provider(query, true, table_provider).await;
        let display = plan.display_indent_schema().to_string();
        let fused = find_fused_series(&plan)
            .unwrap_or_else(|| panic!("{query} left the route instead of counting: {display}"));
        // The published value column is named after the expression, not after the compiled field,
        // so the field is the plan's one value column.
        let field = native_value_field(fused, query);
        assert_eq!(
            &ArrowDataType::Float64,
            field.data_type(),
            "{query} answers a count or a `1`, not a histogram: {display}"
        );
    }
    // A skipping or counting aggregate above the payload-folding one is two cuts, which the split
    // declines; the statement is segmented and the outer aggregate reads the folded histograms.
    for query in ["count(sum(some_metric))", "min(sum(some_metric))"] {
        let table_provider = build_test_native_histogram_table_provider("some_metric").await;
        let plan = build_native_fused_plan_with_provider(query, true, table_provider).await;
        let display = plan.display_indent_schema().to_string();
        let fused =
            find_fused_series(&plan).unwrap_or_else(|| panic!("{query} left the route: {display}"));
        assert_eq!(None, take_reported_decline(), "{query}: {display}");
        assert_eq!(
            &ArrowDataType::Float64,
            native_value_field(fused, query).data_type(),
            "{query} answers a count or nothing, not a histogram: {display}"
        );
    }
}

/// The split a histogram fold needs is planned over a table whose keys always decode a value too.
#[tokio::test]
async fn a_histogram_sum_over_stable_keys_keeps_its_split() {
    for query in ["sum(some_metric)", "sum(rate(some_metric[5m]))"] {
        let table_provider =
            build_test_native_histogram_table_provider_with_stable_keys("some_metric").await;
        let plan = build_native_fused_plan_with_provider(query, true, table_provider).await;
        let display = plan.display_indent_schema().to_string();
        let final_node = find_final_split(&plan)
            .unwrap_or_else(|| panic!("{query} kept the existing plan: {display}"));
        assert!(
            partial_below(final_node).is_some(),
            "{query} lost the partial half of its split: {display}"
        );
        assert_eq!(
            None,
            take_reported_decline(),
            "{query} declined although its split is planned: {display}"
        );
    }
}

/// A float function above a split histogram fold publishes a float column: the state crossing the
/// boundary is a histogram, but the statement's value columns follow its root.
#[tokio::test]
async fn a_float_function_over_a_split_histogram_fold_publishes_floats() {
    for query in [
        "histogram_count(sum(some_metric))",
        "histogram_sum(sum(some_metric))",
        "histogram_avg(sum(some_metric))",
        "histogram_quantile(0.9, sum(rate(some_metric[2m])))",
        "histogram_fraction(0, 1, sum(some_metric))",
    ] {
        let table_provider =
            build_test_native_histogram_table_provider_with_stable_keys("some_metric").await;
        let plan = build_native_fused_plan_with_provider(query, true, table_provider).await;
        let display = plan.display_indent_schema().to_string();
        let final_node = find_final_split(&plan)
            .unwrap_or_else(|| panic!("{query} kept the existing plan: {display}"));
        assert!(
            partial_below(final_node).is_some(),
            "{query} lost the partial half of its split: {display}"
        );
        let field = native_value_field(final_node, query);
        assert_eq!(
            &ArrowDataType::Float64,
            field.data_type(),
            "{query}: {display}"
        );
    }
}

/// A histogram statement with no aggregate runs natively: the field's own type decides, so a
/// selector, a range function that answers histograms and scalar arithmetic over them all run here.
#[tokio::test]
async fn histogram_statements_without_an_aggregate_run_natively() {
    // A bare scan drops nothing, and `last_over_time` keeps the metric name, so neither hands out a
    // label set two of its series could meet under.
    for query in ["some_metric", "last_over_time(some_metric[5m])"] {
        let table_provider =
            build_test_native_histogram_table_provider_with_stable_keys("some_metric").await;
        let plan = build_native_fused_plan_with_provider(query, true, table_provider).await;
        assert!(
            find_fused_series(&plan).is_some(),
            "{query} left the native route: {}",
            plan.display_indent_schema()
        );
    }
    // `rate`, `sum_over_time` and `some_metric * 2` all answer a histogram, and each drops the
    // metadata labels over one metric - which the labels alone prove, whatever the scan's `le`
    // column can hold. Nothing collects them, so no merge carries a histogram frame and the gate
    // that refuses one is never reached: all three stay on the route.
    for query in [
        "rate(some_metric[5m])",
        "sum_over_time(some_metric[5m])",
        "some_metric * 2",
    ] {
        let table_provider =
            build_test_native_histogram_table_provider_with_stable_keys("some_metric").await;
        let plan = build_native_fused_plan_with_provider(query, true, table_provider).await;
        let display = plan.display_indent_schema().to_string();
        let fused = find_fused_series(&plan).unwrap_or_else(|| {
            panic!("{query} left the native route although nothing collects it: {display}")
        });
        assert!(
            !matches!(fused.tree().root().expr, NativeExpr::Merge { .. }),
            "{query} collects a histogram answer: {}\n{display}",
            fused.tree()
        );
    }
    // An aggregate over a histogram now folds it natively - `sum(some_metric)` and
    // `sum(rate(some_metric[5m]))` - which is what `a_histogram_sum_or_avg_folds_natively`
    // covers; the histogram shapes the split declines are pinned by
    // `a_histogram_fold_the_split_declines_is_segmented`.
}

/// An instant selection over a native histogram keeps the histogram, so its output column stays the
/// canonical struct rather than becoming a float.
#[tokio::test]
async fn native_histogram_instant_selection_keeps_the_histogram_column() {
    let table_provider = build_test_native_histogram_table_provider("some_metric").await;
    let plan =
        build_native_fused_plan_with_provider("some_metric offset 1m", true, table_provider).await;
    let display = plan.display_indent_schema().to_string();
    let fused = find_fused_series(&plan).expect("the statement plans to a native producer");
    let field = native_value_field(fused, "some_metric offset 1m");
    assert_eq!(
        &native_histogram_value_type().as_arrow_type(),
        field.data_type(),
        "{display}"
    );
}

#[tokio::test]
async fn native_histogram_count_uses_native_udf() {
    let plan = native_histogram_plan("histogram_count(some_metric)").await;

    assert!(plan.contains("prom_native_histogram_count"), "{plan}");
    assert!(!plan.contains("HistogramFold:"), "{plan}");
}

#[tokio::test]
async fn timestamp_filters_native_histogram_stale_marker_before_projection() {
    let mut stale = direct_or_histogram();
    stale.sum = f64::from_bits(PROMETHEUS_STALE_NAN_BITS);
    let table = operator_metric_table(
        "stale_histogram",
        2_100,
        "a",
        None,
        DirectOrValue::NativeHistogram(stale),
    );
    let catalog = MemoryCatalogManager::with_default_setup();
    catalog
        .register_table_sync(RegisterTableRequest {
            catalog: DEFAULT_CATALOG_NAME.to_string(),
            schema: DEFAULT_SCHEMA_NAME.to_string(),
            table_name: "stale_histogram".to_string(),
            table_id: 2_100,
            table,
        })
        .unwrap();
    let provider = DfTableSourceProvider::new(
        catalog,
        false,
        QueryContext::arc(),
        DummyDecoder::arc(),
        false,
    );
    let state = build_query_engine_state();
    let plan = PromPlanner::stmt_to_plan(
        provider,
        &operator_eval_stmt("timestamp(stale_histogram)"),
        &state,
    )
    .await
    .unwrap();
    let plan_text = plan.display_indent_schema().to_string();
    assert!(plan_text.contains(TIMESTAMP_VALUE_PREFIX), "{plan_text}");

    let (_, batches) = execute(plan, &state).await;
    assert_eq!(batch_rows(&batches), 0);
}

#[tokio::test]
async fn timestamp_filters_stale_marker_from_mixed_sample_companion() {
    let histograms = build_histogram_array(&[None]);
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new(
            "timestamp",
            ArrowDataType::Timestamp(ArrowTimeUnit::Millisecond, None),
            false,
        ),
        Field::new(
            greptime_native_histogram(),
            histograms.data_type().clone(),
            true,
        ),
        Field::new(greptime_value(), ArrowDataType::Float64, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(TimestampMillisecondArray::from(vec![1_000])),
            histograms,
            Arc::new(Float64Array::from(vec![f64::from_bits(
                PROMETHEUS_STALE_NAN_BITS,
            )])),
        ],
    )
    .unwrap();
    let table = Arc::new(MemTable::try_new(schema, vec![vec![batch]]).unwrap());
    let input = LogicalPlanBuilder::scan("mixed", provider_as_source(table), None)
        .unwrap()
        .build()
        .unwrap();
    let input = LogicalPlan::Extension(Extension {
        node: Arc::new(SeriesDivide::new(
            Vec::new(),
            "timestamp".to_string(),
            input,
        )),
    });
    let input = LogicalPlan::Extension(Extension {
        node: Arc::new(InstantManipulate::new(
            1_000,
            1_000,
            5_000,
            1_000,
            0,
            "timestamp".to_string(),
            Vec::new(),
            Some(greptime_native_histogram().to_string()),
            input,
        )),
    });
    // Match timestamp()'s parent projection, which otherwise prunes the companion lane.
    let plan = LogicalPlanBuilder::from(input)
        .project([col("timestamp")])
        .unwrap()
        .build()
        .unwrap();

    let (_, batches) = execute(plan, &build_query_engine_state()).await;
    assert_eq!(batch_rows(&batches), 0);
}

#[tokio::test]
async fn native_histogram_rate_can_feed_count() {
    let plan = native_histogram_plan("histogram_count(rate(some_metric[5m]))").await;

    assert!(plan.contains("prom_native_histogram_rate"), "{plan}");
    assert!(plan.contains("prom_native_histogram_count"), "{plan}");
}

#[tokio::test]
async fn native_histogram_quantile_skips_classic_fold() {
    let plan = native_histogram_plan("histogram_quantile(0.9, some_metric)").await;

    assert!(plan.contains("prom_native_histogram_quantile"), "{plan}");
    assert!(!plan.contains("HistogramFold:"), "{plan}");
    assert!(plan.contains("some_metric.le"), "{plan}");
    // The phi literal is threaded into the native quantile UDF as its second argument.
    assert!(plan.contains("Float64(0.9)"), "{plan}");
    // The empty-values filter drops NULL quantile results so the output is empty
    // when all native histogram samples are dropped.
    assert!(plan.contains("IS NOT NULL"), "{plan}");
}

#[tokio::test]
async fn mixed_native_histogram_quantile_uses_histogram_field() {
    let table_provider = build_test_mixed_native_histogram_table_provider("some_metric").await;
    let plan = PromPlanner::stmt_to_plan(
        table_provider,
        &build_eval_stmt("histogram_quantile(0.9, some_metric)"),
        &build_query_engine_state(),
    )
    .await
    .unwrap()
    .display_indent_schema()
    .to_string();

    assert!(
        plan.contains("prom_native_histogram_quantile(greptime_native_histogram"),
        "{plan}"
    );
    assert!(!plan.contains("EmptyRelation"), "{plan}");
}

#[tokio::test]
async fn mixed_histogram_helpers_execute_classic_and_native_samples() {
    let state = build_query_engine_state();
    for (query, expected) in [
        (
            "histogram_quantile(0.5, mixed_histogram)",
            vec![("classic", 1.0), ("native", 0.0)],
        ),
        (
            "histogram_fraction(-Inf, +Inf, mixed_histogram)",
            vec![("classic", 1.0), ("native", 1.0)],
        ),
    ] {
        let plan = PromPlanner::stmt_to_plan(
            classic_and_native_histogram_table_provider("native", None, direct_or_histogram()),
            &operator_eval_stmt(query),
            &state,
        )
        .await
        .unwrap();
        let plan_text = plan.display_indent_schema().to_string();
        assert!(plan_text.contains("HistogramFold:"), "{plan_text}");
        assert!(plan_text.contains("prom_native_histogram_"), "{plan_text}");
        let value_field = plan
            .schema()
            .fields()
            .iter()
            .find(|field| field.data_type() == &ArrowDataType::Float64)
            .unwrap()
            .name()
            .clone();

        let (_, batches) = execute(plan, &state).await;
        let mut actual = batches
            .iter()
            .flat_map(|batch| {
                let tags = batch
                    .column_by_name("service.name")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let values = batch
                    .column_by_name(&value_field)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                (0..batch.num_rows()).map(|row| (tags.value(row), values.value(row)))
            })
            .collect::<Vec<_>>();
        actual.sort_by_key(|(tag, _)| *tag);
        assert_eq!(actual, expected, "{query}");
    }
}

#[tokio::test]
async fn mixed_histogram_helpers_report_annotations() {
    let state = build_query_engine_state();
    let mut native_histogram = direct_or_histogram();
    native_histogram.count = 2.0;
    native_histogram.sum = f64::NAN;
    for (native_tag, expected_rows, expected_warnings, expected_infos) in [
        (
            "classic",
            0,
            vec!["vector contains a mix of classic and native histograms"],
            vec![],
        ),
        (
            "native",
            2,
            vec![],
            vec!["input to histogram_quantile has NaN observations, result is skewed higher"],
        ),
    ] {
        let collector = PromqlAnnotationCollector::default();
        let plan = PromPlanner::stmt_to_plan_with_annotations(
            classic_and_native_histogram_table_provider(native_tag, None, native_histogram.clone()),
            &operator_eval_stmt("histogram_quantile(0.5, mixed_histogram)"),
            &state,
            Some(collector.clone()),
            false,
        )
        .await
        .unwrap();

        let (_, batches) = execute(plan, &state).await;
        assert_eq!(batch_rows(&batches), expected_rows);
        let mut warnings = vec![];
        let mut infos = vec![];
        collector.append_to(&mut warnings, &mut infos);
        assert_eq!(warnings, expected_warnings);
        assert_eq!(infos, expected_infos);
    }
}

#[tokio::test]
async fn mixed_histogram_helper_preserves_native_le_and_scans_once() {
    let state = build_query_engine_state();
    let mut stmt = operator_eval_stmt("histogram_quantile(0.5, mixed_histogram)");
    stmt.end = UNIX_EPOCH.checked_add(Duration::from_secs(2)).unwrap();
    let plan = PromPlanner::stmt_to_plan(
        classic_and_native_histogram_table_provider(
            "classic",
            Some("native"),
            direct_or_histogram(),
        ),
        &stmt,
        &state,
    )
    .await
    .unwrap();
    let plan_text = plan.display_indent_schema().to_string();
    assert_eq!(
        plan_text.matches("TableScan: mixed_histogram").count(),
        1,
        "{plan_text}"
    );

    let value_field = plan
        .schema()
        .fields()
        .iter()
        .find(|field| field.data_type() == &ArrowDataType::Float64)
        .unwrap()
        .name()
        .clone();
    let (_, batches) = execute(plan, &state).await;
    let mut actual = batches
        .iter()
        .flat_map(|batch| {
            let le = batch
                .column_by_name(LE_COLUMN_NAME)
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let timestamps = batch
                .column_by_name("timestamp")
                .unwrap()
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .unwrap();
            let values = batch
                .column_by_name(&value_field)
                .unwrap()
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap();
            (0..batch.num_rows()).map(|row| {
                (
                    timestamps.value(row),
                    (!le.is_null(row)).then(|| le.value(row).to_string()),
                    values.value(row),
                )
            })
        })
        .collect::<Vec<_>>();
    actual.sort_by(|lhs, rhs| (lhs.0, &lhs.1).cmp(&(rhs.0, &rhs.1)));
    assert_eq!(
        actual,
        vec![
            (1_000, None, 1.0),
            (1_000, Some("native".to_string()), 0.0),
            (2_000, None, 1.0),
            (2_000, Some("native".to_string()), 0.0),
        ]
    );
}

#[tokio::test]
async fn nested_histogram_helpers_ignore_unparsable_bucket_labels() {
    let state = build_query_engine_state();
    for native_le in [None, Some("native")] {
        for query in [
            "histogram_quantile(0.5, histogram_quantile(0.5, mixed_histogram))",
            "histogram_fraction(-Inf, +Inf, histogram_fraction(-Inf, +Inf, mixed_histogram))",
        ] {
            let plan = PromPlanner::stmt_to_plan(
                classic_and_native_histogram_table_provider(
                    "native",
                    native_le,
                    direct_or_histogram(),
                ),
                &operator_eval_stmt(query),
                &state,
            )
            .await
            .unwrap();

            let (_, batches) = execute(plan, &state).await;
            assert_eq!(
                batch_rows(&batches),
                0,
                "native_le={native_le:?}, query={query}"
            );
        }
    }
}

#[tokio::test]
async fn native_histogram_quantile_rejects_multi_field_input() {
    let table_provider = build_test_multi_histogram_table_provider("some_metric").await;
    let result = PromPlanner::stmt_to_plan(
        table_provider,
        &build_eval_stmt("histogram_quantile(0.9, some_metric)"),
        &build_query_engine_state(),
    )
    .await;

    let err = result.expect_err("histogram_quantile on two native histogram fields must fail");
    assert!(
        err.to_string()
            .contains("Multi fields calculation is not supported in histogram_quantile"),
        "{err}"
    );
}

#[tokio::test]
async fn native_histogram_topk_uses_drop_udf() {
    let plan = native_histogram_plan("topk(1, some_metric)").await;

    assert!(plan.contains("prom_native_histogram_drop_float"), "{plan}");
    assert!(
        plan.contains("Filter: prom_native_histogram_drop_float") && plan.contains("IS NOT NULL"),
        "{plan}"
    );
}

#[tokio::test]
async fn mixed_or_topk_bottomk_ignore_native_histograms() {
    for op in ["topk", "bottomk"] {
        let collector = PromqlAnnotationCollector::default();
        let state = build_query_engine_state();
        let plan = PromPlanner::stmt_to_plan_with_annotations(
            operator_table_provider(),
            &operator_eval_stmt(&format!("{op}(1, lf or on(tag) lh)")),
            &state,
            Some(collector.clone()),
            false,
        )
        .await
        .unwrap();
        let float_field = plan
            .schema()
            .fields()
            .iter()
            .find(|field| field.data_type() == &ArrowDataType::Float64)
            .unwrap()
            .name()
            .clone();
        assert!(
            plan.schema()
                .fields()
                .iter()
                .all(|field| field.data_type() != &PromPlanner::native_histogram_arrow_type()),
            "{plan:?}"
        );

        let (_, batches) = execute(plan, &state).await;
        assert_eq!(values(&batches, &float_field), vec![2.0], "{op}");
        let mut warnings = vec![];
        let mut infos = vec![];
        collector.append_to(&mut warnings, &mut infos);
        assert!(warnings.is_empty());
        assert_eq!(
            infos,
            vec![format!(
                "{op}: dropped native histogram samples because this aggregation is not supported for native histograms"
            )]
        );
    }
}

#[tokio::test]
async fn native_histogram_scalar_is_ignored_before_scalar_calculate() {
    let plan = native_histogram_plan("scalar(some_metric)").await;

    assert!(plan.contains("ScalarCalculate"), "{plan}");
    assert!(plan.contains("Filter: Boolean(false)"), "{plan}");
    assert!(!plan.contains("prom_native_histogram_drop"), "{plan}");
}

#[tokio::test]
async fn native_histogram_value_sort_is_empty_but_label_sort_preserves_samples() {
    for function in ["sort", "sort_desc"] {
        let plan = native_histogram_plan(&format!("{function}(some_metric)")).await;

        assert!(plan.contains("Float64(NULL) IS NOT NULL"), "{plan}");
        assert!(
            !plan.contains(&format!("Sort: {}", greptime_native_histogram())),
            "{plan}"
        );
        assert!(!plan.contains("prom_native_histogram_drop"), "{plan}");
    }

    for (function, direction) in [("sort_by_label", "ASC"), ("sort_by_label_desc", "DESC")] {
        let plan = native_histogram_plan(&format!("{function}(some_metric, \"tag_0\")")).await;

        assert!(plan.contains(&format!("tag_0 {direction}")), "{plan}");
        assert!(plan.contains(greptime_native_histogram()), "{plan}");
        assert!(!plan.contains("Float64(NULL) IS NOT NULL"), "{plan}");
    }
}

#[tokio::test]
async fn date_functions_silently_ignore_histograms() {
    let state = build_query_engine_state();
    for function in [
        "minute",
        "hour",
        "month",
        "year",
        "day_of_month",
        "day_of_week",
        "day_of_year",
        "days_in_month",
    ] {
        let collector = PromqlAnnotationCollector::default();
        let plan = PromPlanner::stmt_to_plan_with_annotations(
            operator_table_provider(),
            &operator_eval_stmt(&format!("{function}(lh)")),
            &state,
            Some(collector.clone()),
            false,
        )
        .await
        .unwrap();
        let (_, batches) = execute(plan, &state).await;
        assert_eq!(batch_rows(&batches), 0, "{function}");
        let mut warnings = vec![];
        let mut infos = vec![];
        collector.append_to(&mut warnings, &mut infos);
        assert!(
            warnings.is_empty() && infos.is_empty(),
            "{function}: {warnings:?} {infos:?}"
        );
    }
}

#[tokio::test]
async fn date_functions_skip_native_histogram_columns_with_float_alternative() {
    // A table storing float and native histogram samples in alternative columns gives
    // every date function a float column to read. The native histogram column must be
    // skipped: converting it to a timestamp would read histogram bytes as a value.
    let (mut planner, input) = mixed_direct_or(false).await;
    let PromExpr::Call(call) = parser::parse("minute(lhs)").unwrap() else {
        unreachable!()
    };
    let state = build_query_engine_state();
    let (exprs, _) = planner
        .create_function_expr(&call.func, vec![], input.schema(), &state, None, true)
        .unwrap();

    assert_eq!(exprs.len(), 1, "{exprs:?}");
    let expr = exprs[0].to_string();
    assert!(expr.contains("minute("), "{expr}");
    assert!(expr.contains(OR_FLOAT_FIELD_PREFIX), "{expr}");
}

#[tokio::test]
async fn native_histogram_all_function_arms_route_correctly() {
    // Every native-histogram match arm in `create_function_expr` must route to the
    // expected UDF when all field columns are native histograms.
    let cases = [
        // Range functions routed to native histogram UDFs.
        (
            "increase(some_metric[5m])",
            "prom_native_histogram_increase",
        ),
        ("rate(some_metric[5m])", "prom_native_histogram_rate"),
        ("delta(some_metric[5m])", "prom_native_histogram_delta"),
        ("idelta(some_metric[5m])", "prom_native_histogram_idelta"),
        ("irate(some_metric[5m])", "prom_native_histogram_irate"),
        ("resets(some_metric[5m])", "prom_native_histogram_resets"),
        ("changes(some_metric[5m])", "prom_native_histogram_changes"),
        (
            "avg_over_time(some_metric[5m])",
            "prom_native_histogram_avg_over_time",
        ),
        (
            "sum_over_time(some_metric[5m])",
            "prom_native_histogram_sum_over_time",
        ),
        (
            "count_over_time(some_metric[5m])",
            "prom_native_histogram_count_over_time",
        ),
        (
            "last_over_time(some_metric[5m])",
            "prom_native_histogram_last_over_time",
        ),
        (
            "present_over_time(some_metric[5m])",
            "prom_native_histogram_present_over_time",
        ),
        (
            "absent_over_time(some_metric[5m])",
            "prom_native_histogram_absent_over_time",
        ),
        // Unsupported functions dropped with the float-null UDF.
        ("deriv(some_metric[5m])", "prom_native_histogram_drop_float"),
        (
            "min_over_time(some_metric[5m])",
            "prom_native_histogram_drop_float",
        ),
        (
            "max_over_time(some_metric[5m])",
            "prom_native_histogram_drop_float",
        ),
        (
            "stddev_over_time(some_metric[5m])",
            "prom_native_histogram_drop_float",
        ),
        (
            "stdvar_over_time(some_metric[5m])",
            "prom_native_histogram_drop_float",
        ),
        (
            "quantile_over_time(0.9, some_metric[5m])",
            "prom_native_histogram_drop_float",
        ),
        (
            "predict_linear(some_metric[5m], 60)",
            "prom_native_histogram_drop_float",
        ),
        (
            "double_exponential_smoothing(some_metric[5m], 0.5, 0.5)",
            "prom_native_histogram_drop_float",
        ),
        ("round(some_metric)", "prom_native_histogram_drop_float"),
        ("abs(some_metric)", "prom_native_histogram_drop_float"),
        ("rad(some_metric)", "prom_native_histogram_drop_float"),
        ("deg(some_metric)", "prom_native_histogram_drop_float"),
        ("sgn(some_metric)", "prom_native_histogram_drop_float"),
        // Instant helper functions routed to native histogram UDFs.
        (
            "histogram_count(some_metric)",
            "prom_native_histogram_count",
        ),
        ("histogram_sum(some_metric)", "prom_native_histogram_sum"),
        ("histogram_avg(some_metric)", "prom_native_histogram_avg"),
        (
            "histogram_stddev(some_metric)",
            "prom_native_histogram_stddev",
        ),
        (
            "histogram_stdvar(some_metric)",
            "prom_native_histogram_stdvar",
        ),
        (
            "histogram_fraction(-2 + 1, 2 / 2, some_metric)",
            "prom_native_histogram_fraction",
        ),
    ];

    for (query, expected_udf) in cases {
        let plan = native_histogram_plan(query).await;
        assert!(plan.contains(expected_udf), "{query}\n{plan}");
        if query.starts_with("histogram_fraction") {
            assert!(plan.contains("Float64(-1)"), "{query}\n{plan}");
        }
    }
}

#[tokio::test]
async fn mixed_native_histogram_ranges_use_coordinated_udfs() {
    let dual_output = [
        "increase(some_metric[5m])",
        "rate(some_metric[5m])",
        "delta(some_metric[5m])",
        "idelta(some_metric[5m])",
        "irate(some_metric[5m])",
        "avg_over_time(some_metric[5m])",
        "sum_over_time(some_metric[5m])",
        "last_over_time(some_metric[5m])",
    ];
    let float_output = [
        "resets(some_metric[5m])",
        "changes(some_metric[5m])",
        "deriv(some_metric[5m])",
        "min_over_time(some_metric[5m])",
        "max_over_time(some_metric[5m])",
        "count_over_time(some_metric[5m])",
        "absent_over_time(some_metric[5m])",
        "present_over_time(some_metric[5m])",
        "stddev_over_time(some_metric[5m])",
        "stdvar_over_time(some_metric[5m])",
        "quantile_over_time(0.9, some_metric[5m])",
        "predict_linear(some_metric[5m], 60)",
        "double_exponential_smoothing(some_metric[5m], 0.5, 0.5)",
    ];

    for query in dual_output.iter().chain(float_output.iter()) {
        let plan = PromPlanner::stmt_to_plan(
            build_test_mixed_native_histogram_table_provider("some_metric").await,
            &build_eval_stmt(query),
            &build_query_engine_state(),
        )
        .await
        .unwrap()
        .display_indent_schema()
        .to_string();
        assert!(plan.contains("prom_mixed_range_float"), "{query}\n{plan}");
        assert_eq!(
            plan.contains("prom_mixed_range_histogram"),
            dual_output.contains(query),
            "{query}\n{plan}"
        );
    }

    let plan = PromPlanner::stmt_to_plan(
        build_test_mixed_native_histogram_table_provider("some_metric").await,
        &build_eval_stmt("sum_over_time(rate(some_metric[5m])[10m:1m])"),
        &build_query_engine_state(),
    )
    .await
    .unwrap()
    .display_indent_schema()
    .to_string();
    let expected = r#"Filter: greptime_value IS NOT NULL OR greptime_native_histogram IS NOT NULL [timestamp:Timestamp(ms), greptime_value:Float64;N, greptime_native_histogram:Struct("schema": Int32, "zero_threshold": Float64, "sum": Float64, "reset_hint": Int32, "start_timestamp": Timestamp(ms), "custom_values": List(Float64), "positive_span_offsets": List(Int32), "positive_span_lengths": List(Int32), "negative_span_offsets": List(Int32), "negative_span_lengths": List(Int32), "count_i64": Int64, "zero_count_i64": Int64, "positive_buckets_i64": List(Int64), "negative_buckets_i64": List(Int64), "count_f64": Float64, "zero_count_f64": Float64, "positive_buckets_f64": List(Float64), "negative_buckets_f64": List(Float64));N, tag_0:Utf8]
  Projection: some_metric.timestamp, prom_mixed_range_float(Utf8("sum_over_time"), timestamp_range, greptime_value, greptime_native_histogram) AS greptime_value, prom_mixed_range_histogram(Utf8("sum_over_time"), timestamp_range, greptime_value, greptime_native_histogram) AS greptime_native_histogram, some_metric.tag_0 [timestamp:Timestamp(ms), greptime_value:Float64;N, greptime_native_histogram:Struct("schema": Int32, "zero_threshold": Float64, "sum": Float64, "reset_hint": Int32, "start_timestamp": Timestamp(ms), "custom_values": List(Float64), "positive_span_offsets": List(Int32), "positive_span_lengths": List(Int32), "negative_span_offsets": List(Int32), "negative_span_lengths": List(Int32), "count_i64": Int64, "zero_count_i64": Int64, "positive_buckets_i64": List(Int64), "negative_buckets_i64": List(Int64), "count_f64": Float64, "zero_count_f64": Float64, "positive_buckets_f64": List(Float64), "negative_buckets_f64": List(Float64));N, tag_0:Utf8]
    PromRangeManipulate: req range=[0..100000000], interval=[5000], eval range=[600000], time index=[timestamp], values=["greptime_value", "greptime_native_histogram"] [timestamp:Timestamp(ms), greptime_value:Dictionary(Int64, Float64);N, greptime_native_histogram:Dictionary(Int64, Struct("schema": Int32, "zero_threshold": Float64, "sum": Float64, "reset_hint": Int32, "start_timestamp": Timestamp(ms), "custom_values": List(Float64), "positive_span_offsets": List(Int32), "positive_span_lengths": List(Int32), "negative_span_offsets": List(Int32), "negative_span_lengths": List(Int32), "count_i64": Int64, "zero_count_i64": Int64, "positive_buckets_i64": List(Int64), "negative_buckets_i64": List(Int64), "count_f64": Float64, "zero_count_f64": Float64, "positive_buckets_f64": List(Float64), "negative_buckets_f64": List(Float64)));N, tag_0:Utf8, timestamp_range:Dictionary(Int64, Timestamp(ms))]
      PromSeriesDivide: tags=["tag_0"] [timestamp:Timestamp(ms), greptime_value:Float64;N, greptime_native_histogram:Struct("schema": Int32, "zero_threshold": Float64, "sum": Float64, "reset_hint": Int32, "start_timestamp": Timestamp(ms), "custom_values": List(Float64), "positive_span_offsets": List(Int32), "positive_span_lengths": List(Int32), "negative_span_offsets": List(Int32), "negative_span_lengths": List(Int32), "count_i64": Int64, "zero_count_i64": Int64, "positive_buckets_i64": List(Int64), "negative_buckets_i64": List(Int64), "count_f64": Float64, "zero_count_f64": Float64, "positive_buckets_f64": List(Float64), "negative_buckets_f64": List(Float64));N, tag_0:Utf8]
        Sort: some_metric.tag_0 ASC NULLS FIRST, some_metric.timestamp ASC NULLS FIRST [timestamp:Timestamp(ms), greptime_value:Float64;N, greptime_native_histogram:Struct("schema": Int32, "zero_threshold": Float64, "sum": Float64, "reset_hint": Int32, "start_timestamp": Timestamp(ms), "custom_values": List(Float64), "positive_span_offsets": List(Int32), "positive_span_lengths": List(Int32), "negative_span_offsets": List(Int32), "negative_span_lengths": List(Int32), "count_i64": Int64, "zero_count_i64": Int64, "positive_buckets_i64": List(Int64), "negative_buckets_i64": List(Int64), "count_f64": Float64, "zero_count_f64": Float64, "positive_buckets_f64": List(Float64), "negative_buckets_f64": List(Float64));N, tag_0:Utf8]
          Filter: greptime_value IS NOT NULL OR greptime_native_histogram IS NOT NULL [timestamp:Timestamp(ms), greptime_value:Float64;N, greptime_native_histogram:Struct("schema": Int32, "zero_threshold": Float64, "sum": Float64, "reset_hint": Int32, "start_timestamp": Timestamp(ms), "custom_values": List(Float64), "positive_span_offsets": List(Int32), "positive_span_lengths": List(Int32), "negative_span_offsets": List(Int32), "negative_span_lengths": List(Int32), "count_i64": Int64, "zero_count_i64": Int64, "positive_buckets_i64": List(Int64), "negative_buckets_i64": List(Int64), "count_f64": Float64, "zero_count_f64": Float64, "positive_buckets_f64": List(Float64), "negative_buckets_f64": List(Float64));N, tag_0:Utf8]
            Projection: some_metric.timestamp, prom_mixed_range_float(Utf8("rate"), timestamp_range, greptime_value, greptime_native_histogram, some_metric.timestamp, Int64(300000)) AS greptime_value, prom_mixed_range_histogram(Utf8("rate"), timestamp_range, greptime_value, greptime_native_histogram, some_metric.timestamp, Int64(300000)) AS greptime_native_histogram, some_metric.tag_0 [timestamp:Timestamp(ms), greptime_value:Float64;N, greptime_native_histogram:Struct("schema": Int32, "zero_threshold": Float64, "sum": Float64, "reset_hint": Int32, "start_timestamp": Timestamp(ms), "custom_values": List(Float64), "positive_span_offsets": List(Int32), "positive_span_lengths": List(Int32), "negative_span_offsets": List(Int32), "negative_span_lengths": List(Int32), "count_i64": Int64, "zero_count_i64": Int64, "positive_buckets_i64": List(Int64), "negative_buckets_i64": List(Int64), "count_f64": Float64, "zero_count_f64": Float64, "positive_buckets_f64": List(Float64), "negative_buckets_f64": List(Float64));N, tag_0:Utf8]
              PromRangeManipulate: req range=[-540000..100000000], interval=[60000], eval range=[300000], time index=[timestamp], values=["greptime_native_histogram", "greptime_value"] [tag_0:Utf8, timestamp:Timestamp(ms), greptime_native_histogram:Dictionary(Int64, Struct("schema": Int32, "zero_threshold": Float64, "sum": Float64, "reset_hint": Int32, "start_timestamp": Timestamp(ms), "custom_values": List(Float64), "positive_span_offsets": List(Int32), "positive_span_lengths": List(Int32), "negative_span_offsets": List(Int32), "negative_span_lengths": List(Int32), "count_i64": Int64, "zero_count_i64": Int64, "positive_buckets_i64": List(Int64), "negative_buckets_i64": List(Int64), "count_f64": Float64, "zero_count_f64": Float64, "positive_buckets_f64": List(Float64), "negative_buckets_f64": List(Float64)));N, greptime_value:Dictionary(Int64, Float64);N, timestamp_range:Dictionary(Int64, Timestamp(ms))]
                PromSeriesNormalize: offset=[0], time index=[timestamp], filter NaN: [true] [tag_0:Utf8, timestamp:Timestamp(ms), greptime_native_histogram:Struct("schema": Int32, "zero_threshold": Float64, "sum": Float64, "reset_hint": Int32, "start_timestamp": Timestamp(ms), "custom_values": List(Float64), "positive_span_offsets": List(Int32), "positive_span_lengths": List(Int32), "negative_span_offsets": List(Int32), "negative_span_lengths": List(Int32), "count_i64": Int64, "zero_count_i64": Int64, "positive_buckets_i64": List(Int64), "negative_buckets_i64": List(Int64), "count_f64": Float64, "zero_count_f64": Float64, "positive_buckets_f64": List(Float64), "negative_buckets_f64": List(Float64));N, greptime_value:Float64;N]
                  PromSeriesDivide: tags=["tag_0"] [tag_0:Utf8, timestamp:Timestamp(ms), greptime_native_histogram:Struct("schema": Int32, "zero_threshold": Float64, "sum": Float64, "reset_hint": Int32, "start_timestamp": Timestamp(ms), "custom_values": List(Float64), "positive_span_offsets": List(Int32), "positive_span_lengths": List(Int32), "negative_span_offsets": List(Int32), "negative_span_lengths": List(Int32), "count_i64": Int64, "zero_count_i64": Int64, "positive_buckets_i64": List(Int64), "negative_buckets_i64": List(Int64), "count_f64": Float64, "zero_count_f64": Float64, "positive_buckets_f64": List(Float64), "negative_buckets_f64": List(Float64));N, greptime_value:Float64;N]
                    Sort: some_metric.tag_0 ASC NULLS FIRST, some_metric.timestamp ASC NULLS FIRST [tag_0:Utf8, timestamp:Timestamp(ms), greptime_native_histogram:Struct("schema": Int32, "zero_threshold": Float64, "sum": Float64, "reset_hint": Int32, "start_timestamp": Timestamp(ms), "custom_values": List(Float64), "positive_span_offsets": List(Int32), "positive_span_lengths": List(Int32), "negative_span_offsets": List(Int32), "negative_span_lengths": List(Int32), "count_i64": Int64, "zero_count_i64": Int64, "positive_buckets_i64": List(Int64), "negative_buckets_i64": List(Int64), "count_f64": Float64, "zero_count_f64": Float64, "positive_buckets_f64": List(Float64), "negative_buckets_f64": List(Float64));N, greptime_value:Float64;N]
                      Filter: some_metric.timestamp >= TimestampMillisecond(-839999, None) AND some_metric.timestamp <= TimestampMillisecond(100000000, None) [tag_0:Utf8, timestamp:Timestamp(ms), greptime_native_histogram:Struct("schema": Int32, "zero_threshold": Float64, "sum": Float64, "reset_hint": Int32, "start_timestamp": Timestamp(ms), "custom_values": List(Float64), "positive_span_offsets": List(Int32), "positive_span_lengths": List(Int32), "negative_span_offsets": List(Int32), "negative_span_lengths": List(Int32), "count_i64": Int64, "zero_count_i64": Int64, "positive_buckets_i64": List(Int64), "negative_buckets_i64": List(Int64), "count_f64": Float64, "zero_count_f64": Float64, "positive_buckets_f64": List(Float64), "negative_buckets_f64": List(Float64));N, greptime_value:Float64;N]
                        TableScan: some_metric [tag_0:Utf8, timestamp:Timestamp(ms), greptime_native_histogram:Struct("schema": Int32, "zero_threshold": Float64, "sum": Float64, "reset_hint": Int32, "start_timestamp": Timestamp(ms), "custom_values": List(Float64), "positive_span_offsets": List(Int32), "positive_span_lengths": List(Int32), "negative_span_offsets": List(Int32), "negative_span_lengths": List(Int32), "count_i64": Int64, "zero_count_i64": Int64, "positive_buckets_i64": List(Int64), "negative_buckets_i64": List(Int64), "count_f64": Float64, "zero_count_f64": Float64, "positive_buckets_f64": List(Float64), "negative_buckets_f64": List(Float64));N, greptime_value:Float64;N]"#;
    assert_eq!(plan, expected);
}

#[tokio::test]
async fn mixed_native_histogram_predict_linear_forwards_the_eval_timestamp() {
    let query = "predict_linear(some_metric[5m], 60)";
    let plan = PromPlanner::stmt_to_plan(
        build_test_mixed_native_histogram_table_provider("some_metric").await,
        &build_eval_stmt(query),
        &build_query_engine_state(),
    )
    .await
    .unwrap()
    .display_indent_schema()
    .to_string();

    assert!(
        plan.contains(
            "prom_mixed_range_float(Utf8(\"predict_linear\"), timestamp_range, greptime_value, greptime_native_histogram, CAST(Float64(60) AS Int64), CAST(CAST(some_metric.timestamp AS Int64) + Int64(0) AS Timestamp(ms)))"
        ),
        "{query}\n{plan}"
    );
}

#[tokio::test]
async fn mixed_native_histogram_rate_executes_real_ranges() {
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new(
            "timestamp",
            ArrowDataType::Timestamp(ArrowTimeUnit::Millisecond, None),
            false,
        ),
        Field::new(greptime_value(), ArrowDataType::Float64, true),
        Field::new(
            greptime_native_histogram(),
            native_histogram_value_type().as_arrow_type(),
            true,
        ),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(TimestampMillisecondArray::from(vec![1000, 2000, 3000])),
            Arc::new(Float64Array::from(vec![Some(1.0), None, Some(3.0)])),
            build_histogram_array(&[None, Some(direct_or_histogram()), None]),
        ],
    )
    .unwrap();
    let table = Arc::new(MemTable::try_new(schema, vec![vec![batch]]).unwrap());
    let input = LogicalPlanBuilder::scan("mixed", provider_as_source(table), None)
        .unwrap()
        .build()
        .unwrap();
    let collector = PromqlAnnotationCollector::default();
    let mut planner = PromPlanner {
        table_provider: build_test_table_provider_with_fields(
            &[(DEFAULT_SCHEMA_NAME.to_string(), "dummy".to_string())],
            &[],
        )
        .await,
        ctx: PromPlannerContext {
            start: 3000,
            end: 3000,
            interval: 1000,
            range: Some(3000),
            time_index_column: Some("timestamp".to_string()),
            field_columns: vec![
                greptime_native_histogram().to_string(),
                greptime_value().to_string(),
            ],
            ..Default::default()
        },
        promql_annotations: Some(collector.clone()),
        native_fused: false,
        native_binary_offer: true,
    };
    let input = LogicalPlan::Extension(Extension {
        node: Arc::new(
            RangeManipulate::new(
                3000,
                3000,
                1000,
                0,
                3000,
                "timestamp".to_string(),
                planner.ctx.field_columns.clone(),
                input,
            )
            .unwrap(),
        ),
    });
    let PromExpr::Call(call) = parser::parse("rate(mixed[3s])").unwrap() else {
        unreachable!()
    };
    let preserve_any_value = PromPlanner::field_columns_are_alternative_samples(
        input.schema(),
        &planner.ctx.field_columns,
    );
    let state = build_query_engine_state();
    let (mut exprs, _) = planner
        .create_function_expr(&call.func, vec![], input.schema(), &state, None, true)
        .unwrap();
    exprs.insert(0, planner.create_time_index_column_expr().unwrap());
    let plan = LogicalPlanBuilder::from(input)
        .project(exprs)
        .unwrap()
        .filter(
            planner
                .create_empty_values_filter_expr(preserve_any_value)
                .unwrap(),
        )
        .unwrap()
        .build()
        .unwrap();
    let (_, batches) = execute(plan, &state).await;
    assert_eq!(batch_rows(&batches), 0);
    let mut warnings = Vec::new();
    collector.append_to(&mut warnings, &mut Vec::new());
    assert!(
        warnings
            .iter()
            .any(|warning| warning.contains("mix of float and native histogram"))
    );
}

#[tokio::test]
async fn native_histogram_mixed_field_table_behaves() {
    // Exercise function planning after float and histogram samples have already been
    // represented as alternative nullable fields. Histogram functions must select the
    // histogram field without adding a NULL float field that would reject every row.
    let table_provider = build_test_mixed_native_histogram_table_provider("some_metric").await;
    let plan = PromPlanner::stmt_to_plan(
        table_provider,
        &build_eval_stmt("histogram_count(some_metric)"),
        &build_query_engine_state(),
    )
    .await
    .unwrap();
    let plan_str = plan.display_indent_schema().to_string();
    assert!(
        plan_str.contains("prom_native_histogram_count"),
        "{plan_str}"
    );
    assert!(!plan_str.contains("Float64(NULL)"), "{plan_str}");
    assert!(
        plan_str.contains("prom_native_histogram_count(greptime_native_histogram) IS NOT NULL"),
        "{plan_str}"
    );

    // Value sorting keeps the float column and never sorts by the histogram column.
    let table_provider = build_test_mixed_native_histogram_table_provider("some_metric").await;
    let plan = PromPlanner::stmt_to_plan(
        table_provider,
        &build_eval_stmt("sort(some_metric)"),
        &build_query_engine_state(),
    )
    .await
    .unwrap();
    let plan_str = plan.display_indent_schema().to_string();
    assert!(
        plan_str.contains("greptime_value ASC NULLS FIRST"),
        "{plan_str}"
    );
    assert!(
        !plan_str.contains("greptime_native_histogram ASC"),
        "{plan_str}"
    );

    // scalar() ignores histogram samples and evaluates only the float field.
    let table_provider = build_test_mixed_native_histogram_table_provider("some_metric").await;
    let plan = PromPlanner::stmt_to_plan(
        table_provider,
        &build_eval_stmt("scalar(some_metric)"),
        &build_query_engine_state(),
    )
    .await
    .unwrap();
    let plan_str = plan.display_indent_schema().to_string();
    assert!(plan_str.contains("ScalarCalculate"), "{plan_str}");
    assert!(
        plan_str.contains("greptime_value IS NOT NULL"),
        "{plan_str}"
    );

    // Functions that preserve both alternative fields keep rows with either sample type.
    let table_provider = build_test_mixed_native_histogram_table_provider("some_metric").await;
    let plan = PromPlanner::stmt_to_plan(
        table_provider,
        &build_eval_stmt(r#"label_replace(some_metric, "copied", "$1", "tag_0", "(.*)")"#),
        &build_query_engine_state(),
    )
    .await
    .unwrap();
    let plan_str = plan.display_indent_schema().to_string();
    let filter = plan_str.lines().next().unwrap();
    assert!(
        filter.starts_with("Filter: ")
            && filter.contains("greptime_native_histogram IS NOT NULL")
            && filter.contains(" OR ")
            && filter.contains("greptime_value IS NOT NULL"),
        "{plan_str}"
    );
}

#[tokio::test]
async fn less_filter_on_value() {
    let query = "some_metric < 1.2345";
    let expected = String::from(
        "Filter: prom_lt(some_metric.field_0, Float64(1.2345)) [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n  PromInstantManipulate: range=[0..100000000], lookback=[1000], interval=[5000], time index=[timestamp] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n    PromSeriesDivide: tags=[\"tag_0\"] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n      Sort: some_metric.tag_0 ASC NULLS FIRST, some_metric.timestamp ASC NULLS FIRST [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n        Filter: some_metric.timestamp >= TimestampMillisecond(-999, None) AND some_metric.timestamp <= TimestampMillisecond(100000000, None) [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n          TableScan: some_metric [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]",
    );

    indie_query_plan_compare(query, expected).await;
}

#[tokio::test]
async fn count_over_time() {
    let query = "count_over_time(some_metric[5m])";
    let expected = String::from(
        "Filter: prom_count_over_time(timestamp_range,field_0) IS NOT NULL [timestamp:Timestamp(ms), prom_count_over_time(timestamp_range,field_0):Float64;N, tag_0:Utf8]\
            \n  Projection: some_metric.timestamp, prom_count_over_time(timestamp_range, field_0) AS prom_count_over_time(timestamp_range,field_0), some_metric.tag_0 [timestamp:Timestamp(ms), prom_count_over_time(timestamp_range,field_0):Float64;N, tag_0:Utf8]\
            \n    PromRangeManipulate: req range=[0..100000000], interval=[5000], eval range=[300000], time index=[timestamp], values=[\"field_0\"] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Dictionary(Int64, Float64);N, timestamp_range:Dictionary(Int64, Timestamp(ms))]\
            \n      PromSeriesNormalize: offset=[0], time index=[timestamp], filter NaN: [true] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n        PromSeriesDivide: tags=[\"tag_0\"] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n          Sort: some_metric.tag_0 ASC NULLS FIRST, some_metric.timestamp ASC NULLS FIRST [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n            Filter: some_metric.timestamp >= TimestampMillisecond(-299999, None) AND some_metric.timestamp <= TimestampMillisecond(100000000, None) [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n              TableScan: some_metric [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]",
    );

    indie_query_plan_compare(query, expected).await;
}

/// The outer `PromRangeManipulate` from a subquery must be preceded by
/// `Sort` + `PromSeriesDivide`.
#[tokio::test]
async fn count_over_time_subquery() {
    let query = "count_over_time(some_metric[10m:1m])";
    let expected = String::from(
        "Filter: prom_count_over_time(timestamp_range,field_0) IS NOT NULL [timestamp:Timestamp(ms), prom_count_over_time(timestamp_range,field_0):Float64;N, tag_0:Utf8]\
            \n  Projection: some_metric.timestamp, prom_count_over_time(timestamp_range, field_0) AS prom_count_over_time(timestamp_range,field_0), some_metric.tag_0 [timestamp:Timestamp(ms), prom_count_over_time(timestamp_range,field_0):Float64;N, tag_0:Utf8]\
            \n    PromRangeManipulate: req range=[0..100000000], interval=[5000], eval range=[600000], time index=[timestamp], values=[\"field_0\"] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Dictionary(Int64, Float64);N, timestamp_range:Dictionary(Int64, Timestamp(ms))]\
            \n      PromSeriesDivide: tags=[\"tag_0\"] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n        Sort: some_metric.tag_0 ASC NULLS FIRST, some_metric.timestamp ASC NULLS FIRST [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n          PromInstantManipulate: range=[-540000..100000000], lookback=[1000], interval=[60000], time index=[timestamp] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n            PromSeriesDivide: tags=[\"tag_0\"] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n              Sort: some_metric.tag_0 ASC NULLS FIRST, some_metric.timestamp ASC NULLS FIRST [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n                Filter: some_metric.timestamp >= TimestampMillisecond(-540999, None) AND some_metric.timestamp <= TimestampMillisecond(100000000, None) [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n                  TableScan: some_metric [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]",
    );
    indie_query_plan_compare(query, expected).await;
}

/// `offset` on a subquery must shift the inner evaluation window back and be
/// carried into the outer range manipulation. See
/// <https://github.com/GreptimeTeam/greptimedb/issues/9330>.
#[tokio::test]
async fn count_over_time_subquery_with_offset() {
    let query = "count_over_time(some_metric[10m:1m] offset 5m)";
    let expected = String::from(
        "Filter: prom_count_over_time(timestamp_range,field_0) IS NOT NULL [timestamp:Timestamp(ms), prom_count_over_time(timestamp_range,field_0):Float64;N, tag_0:Utf8]\
        \n  Projection: some_metric.timestamp, prom_count_over_time(timestamp_range, field_0) AS prom_count_over_time(timestamp_range,field_0), some_metric.tag_0 [timestamp:Timestamp(ms), prom_count_over_time(timestamp_range,field_0):Float64;N, tag_0:Utf8]\
        \n    PromRangeManipulate: req range=[0..100000000], interval=[5000], eval range=[600000], time index=[timestamp], values=[\"field_0\"] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Dictionary(Int64, Float64);N, timestamp_range:Dictionary(Int64, Timestamp(ms))]\
        \n      PromSeriesNormalize: offset=[300000], time index=[timestamp], filter NaN: [false] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
        \n        PromSeriesDivide: tags=[\"tag_0\"] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
        \n          Sort: some_metric.tag_0 ASC NULLS FIRST, some_metric.timestamp ASC NULLS FIRST [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
        \n            PromInstantManipulate: range=[-840000..99700000], lookback=[1000], interval=[60000], time index=[timestamp] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
        \n              PromSeriesDivide: tags=[\"tag_0\"] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
        \n                Sort: some_metric.tag_0 ASC NULLS FIRST, some_metric.timestamp ASC NULLS FIRST [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
        \n                  Filter: some_metric.timestamp >= TimestampMillisecond(-840999, None) AND some_metric.timestamp <= TimestampMillisecond(99700000, None) [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
        \n                    TableScan: some_metric [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]",
    );
    indie_query_plan_compare(query, expected).await;
}

/// Time-varying samples on and off the subquery step grid expose incorrect window folding.
async fn build_subquery_offset_probe_provider() -> DfTableSourceProvider {
    let catalog_list = MemoryCatalogManager::with_default_setup();
    let probe_rows = (0..=6_i64)
        .map(|step| (step * 10_000, (step + 1) as f64))
        .collect::<Vec<_>>();
    let offgrid_rows = (0..6_i64)
        .map(|step| (step * 10_000 + 5_000, (step + 1) as f64))
        .collect::<Vec<_>>();

    for (table_id, name, rows) in [
        (7_001_u32, "on_grid", &probe_rows),
        (7_002_u32, "off_grid", &offgrid_rows),
    ] {
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                "host".to_string(),
                ConcreteDataType::string_datatype(),
                false,
            ),
            ColumnSchema::new(
                "timestamp".to_string(),
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true),
            ColumnSchema::new(
                "val".to_string(),
                ConcreteDataType::float64_datatype(),
                true,
            ),
        ]));
        let batch = RecordBatch::try_new(
            schema.arrow_schema().clone(),
            vec![
                Arc::new(StringArray::from(vec!["a"; rows.len()])),
                Arc::new(TimestampMillisecondArray::from_iter_values(
                    rows.iter().map(|(ts, _)| *ts),
                )),
                Arc::new(Float64Array::from_iter_values(
                    rows.iter().map(|(_, value)| *value),
                )),
            ],
        )
        .unwrap();
        let backing = GreptimeMemTable::new_with_catalog(
            name,
            GreptimeRecordBatch::from_df_record_batch(schema.clone(), batch),
            table_id,
            DEFAULT_CATALOG_NAME.to_string(),
            DEFAULT_SCHEMA_NAME.to_string(),
        );
        let table_meta = TableMetaBuilder::empty()
            .schema(schema)
            .primary_key_indices(vec![0])
            .value_indices(vec![2])
            .next_column_id(3)
            .build()
            .unwrap();
        let table_info = Arc::new(
            TableInfoBuilder::default()
                .table_id(table_id)
                .name(name)
                .meta(table_meta)
                .build()
                .unwrap(),
        );
        let table = Arc::new(Table::new(
            table_info,
            FilterPushDownType::Unsupported,
            backing.data_source(),
        ));
        assert!(
            catalog_list
                .register_table_sync(RegisterTableRequest {
                    catalog: DEFAULT_CATALOG_NAME.to_string(),
                    schema: DEFAULT_SCHEMA_NAME.to_string(),
                    table_name: name.to_string(),
                    table_id,
                    table,
                })
                .is_ok()
        );
    }

    DfTableSourceProvider::new(
        catalog_list,
        false,
        QueryContext::arc(),
        DummyDecoder::arc(),
        false,
    )
}

/// Plans on a seconds-based evaluation grid.
async fn plan_subquery_offset_probe(
    query: &str,
    start: u64,
    end: u64,
    step: u64,
) -> Result<LogicalPlan> {
    let eval_stmt = EvalStmt {
        expr: parser::parse(query).unwrap(),
        start: UNIX_EPOCH + Duration::from_secs(start),
        end: UNIX_EPOCH + Duration::from_secs(end),
        interval: Duration::from_secs(step),
        lookback_delta: Duration::from_secs(300),
    };
    PromPlanner::stmt_to_plan(
        build_subquery_offset_probe_provider().await,
        &eval_stmt,
        &build_query_engine_state(),
    )
    .await
}

/// Evaluates seconds-based bounds and returns sorted `(timestamp_ms, value)` rows.
async fn run_subquery_offset_probe(
    query: &str,
    start: u64,
    end: u64,
    step: u64,
) -> Vec<(i64, f64)> {
    let state = build_query_engine_state();
    let plan = plan_subquery_offset_probe(query, start, end, step)
        .await
        .unwrap();

    let (_, batches) = execute(plan, &state).await;
    let mut rows = Vec::new();
    for batch in &batches {
        let timestamp_index = batch
            .schema()
            .fields()
            .iter()
            .position(|field| matches!(field.data_type(), ArrowDataType::Timestamp(..)))
            .expect("no timestamp column");
        let value_index = batch
            .schema()
            .fields()
            .iter()
            .position(|field| field.data_type() == &ArrowDataType::Float64)
            .expect("no Float64 value column");
        let timestamps = batch
            .column(timestamp_index)
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .expect("timestamp column is not a millisecond timestamp");
        let values = batch
            .column(value_index)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("value column is not Float64");
        rows.extend(
            timestamps
                .iter()
                .zip(values.iter())
                .map(|(timestamp, value)| (timestamp.unwrap(), value.unwrap())),
        );
    }
    rows.sort_by_key(|(timestamp, _)| *timestamp);
    rows
}

#[tokio::test]
async fn selector_alternatives_filter_instant_and_range_samples() {
    // Only host "a" is present. At 10s its value is 2.
    for query in [
        r#"on_grid{host="b" or host="c"}"#,
        r#"on_grid{host="b" or host="c"} @ 0"#,
        r#"on_grid{host="b" or host="c"}[15s]"#,
        r#"sum_over_time(on_grid{host="b" or host="c"}[15s])"#,
        r#"sum_over_time(on_grid{host="b" or host="c"}[15s] @ 0)"#,
        r#"on_grid{host="a", missing="x" or host="b"}"#,
    ] {
        let rows = run_subquery_offset_probe(query, 10, 10, 1).await;
        assert!(rows.is_empty(), "{query} returned {rows:?}");
    }

    for query in [
        r#"on_grid{host="b" or host="a"}"#,
        r#"on_grid{host="a" or host=~"a|b"}"#,
        r#"on_grid{host="b" or host=~".*"}"#,
        r#"on_grid{__field__="val", host="a" or __field__="val", host="b"}"#,
    ] {
        assert_eq!(
            run_subquery_offset_probe(query, 10, 10, 1).await,
            vec![(10_000, 2.0)],
            "{query}"
        );
    }

    let query = r#"on_grid{host="b" or host="a"}[15s]"#;
    assert_eq!(
        run_subquery_offset_probe(query, 10, 10, 1).await,
        vec![(0, 1.0), (10_000, 2.0)]
    );
}

#[tokio::test]
async fn absent_does_not_publish_branch_local_labels() {
    let query = r#"absent(on_grid{host="b" or host="c"})"#;
    let plan = plan_subquery_offset_probe(query, 10, 10, 1).await.unwrap();
    assert!(!plan.schema().has_column_with_unqualified_name("host"));
    assert_eq!(
        run_subquery_offset_probe(query, 10, 10, 1).await,
        vec![(10_000, 1.0)]
    );
}

#[tokio::test]
async fn selector_alternatives_must_agree_on_the_scan() {
    for query in [
        r#"on_grid{__field__="val", host="a" or host="b"}"#,
        r#"on_grid{__schema__="public", host="a" or host="b"}"#,
        r#"{__name__="on_grid" or __name__="off_grid"}"#,
    ] {
        let error = plan_subquery_offset_probe(query, 10, 10, 1)
            .await
            .unwrap_err();
        assert!(
            matches!(error, crate::promql::error::Error::UnsupportedExpr { .. }),
            "{query}: {error}"
        );
    }
}

/// Subquery windows that `subquery.sql` and `subquery_at_modifier.sql` do not pin.
#[tokio::test]
async fn subquery_inner_points_are_anchored_on_absolute_step_multiples() {
    let ramp = |values: [f64; 4]| -> Vec<(i64, f64)> {
        (0..4)
            .map(|step| (35_000 + step * 10_000, values[step as usize]))
            .collect()
    };
    // `(query, start, end, step, rows)`, bounds in seconds.
    let cases = [
        // An off-grid evaluation instant over on-grid samples, with and without an offset.
        (
            "sum_over_time(on_grid[20s:10s] offset 30s)",
            45,
            45,
            1,
            vec![(45_000, 3.0)],
        ),
        (
            "sum_over_time(on_grid[20s:10s])",
            15,
            15,
            1,
            vec![(15_000, 3.0)],
        ),
        // Negative offsets look ahead while retaining outer timestamps.
        (
            "sum_over_time(on_grid[20s:10s] offset -30s)",
            0,
            30,
            30,
            vec![(0, 7.0), (30_000, 13.0)],
        ),
        (
            "sum_over_time(off_grid[20s:10s])",
            45,
            45,
            1,
            vec![(45_000, 7.0)],
        ),
        // An off-grid offset distinguishes absolute anchoring from re-phasing.
        (
            "sum_over_time(off_grid[20s:10s] offset 5s)",
            45,
            45,
            1,
            vec![(45_000, 7.0)],
        ),
        (
            "sum_over_time(off_grid[20s:10s] offset 5s)",
            35,
            65,
            10,
            ramp([5.0, 7.0, 9.0, 11.0]),
        ),
        // The negative grid start exercises Euclidean alignment.
        (
            "sum_over_time(off_grid[40s:10s])",
            15,
            15,
            1,
            vec![(15_000, 1.0)],
        ),
        // A nonempty child grid can yield no parent rows; every step then falls back.
        ("sum_over_time(off_grid[5s:10s])", 35, 65, 10, vec![]),
        (
            "sum_over_time(off_grid[5s:10s]) or vector(1)",
            35,
            65,
            10,
            ramp([1.0; 4]),
        ),
        // An inner fallback does not fill an empty outer window.
        (
            "sum_over_time((sum_over_time(off_grid[5s:10s]) or vector(1))[5s:10s])",
            35,
            44,
            10,
            vec![],
        ),
        // `@ 0` folds `(-20s, 0s]`, where only the point 0s has a sample.
        (
            "sum_over_time(on_grid[20s:10s] @ 0)",
            30,
            60,
            30,
            vec![(30_000, 1.0), (60_000, 1.0)],
        ),
    ];
    for (query, start, end, step, expected) in cases {
        assert_eq!(
            run_subquery_offset_probe(query, start, end, step).await,
            expected,
            "{query}"
        );
    }

    // `predict_linear` is not promoted as a whole, so it consumes the window replayed by the
    // anchored subquery itself; that window holds the same points as the range selector form.
    let anchored =
        run_subquery_offset_probe("predict_linear(on_grid[20s:10s] @ 60, 0)", 30, 60, 30).await;
    assert_eq!(anchored.len(), 2, "{anchored:?}");
    assert_eq!(
        anchored,
        run_subquery_offset_probe("predict_linear(on_grid[20s] @ 60, 0)", 30, 60, 30).await,
    );
}

/// Plans `query` at one instant on the native route, over the metric-engine table.
async fn plan_native_at_instant(query: &str, at: u64) -> Result<LogicalPlan> {
    plan_native_at_instant_with_provider(query, at, build_native_fused_table_provider().await).await
}

/// Plans `query` at one instant on the native route, over `table_provider`.
async fn plan_native_at_instant_with_provider(
    query: &str,
    at: u64,
    table_provider: DfTableSourceProvider,
) -> Result<LogicalPlan> {
    let eval_stmt = EvalStmt {
        expr: parser::parse(query).unwrap(),
        start: UNIX_EPOCH + Duration::from_secs(at),
        end: UNIX_EPOCH + Duration::from_secs(at),
        interval: Duration::from_secs(60),
        lookback_delta: Duration::from_secs(300),
    };
    PromPlanner::stmt_to_plan_with_annotations(
        table_provider,
        &eval_stmt,
        &build_query_engine_state(),
        None,
        true,
    )
    .await
}

/// A subquery that names no evaluation point selects no sample, so a matrix root of one answers no
/// row on the native route.
#[tokio::test]
async fn empty_subquery_grid_root_answers_the_layout_without_rows() {
    // `(300s, 360s]` holds no multiple of the 5m step, so no evaluation point exists.
    for query in [
        "some_metric[1m:5m]",
        "vector(1)[1m:5m]",
        "sum(some_metric)[1m:5m]",
    ] {
        let plan = plan_native_at_instant(query, 360)
            .await
            .unwrap_or_else(|error| panic!("`{query}` was refused by the native route: {error}"));
        let LogicalPlan::EmptyRelation(empty) = &plan else {
            panic!("`{query}` is not answered by an empty relation: {plan:?}");
        };
        assert!(!empty.produce_one_row, "`{query}` produces a row");
        assert!(
            plan.schema().field_with_unqualified_name(query).is_ok(),
            "`{query}` does not publish its value under the statement: {}",
            plan.schema()
        );
        let state = build_query_engine_state();
        let (_optimized, physical) = optimize_and_create_physical_plan(&state, plan).await;
        let batches =
            datafusion::physical_plan::collect(physical, state.session_state().task_ctx())
                .await
                .unwrap_or_else(|error| panic!("`{query}` failed to execute: {error}"));
        let rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
        assert_eq!(0, rows, "`{query}` answered rows");
    }
}

/// A range function over a subquery that names no evaluation point does not plan or run its body:
/// its window reads one typed empty evaluated input, an `EmptyRelation` child.
#[tokio::test]
async fn empty_subquery_grid_window_reads_a_typed_empty_input() {
    let query = "sum_over_time(some_metric[1m:5m])";
    let plan = plan_native_at_instant(query, 360)
        .await
        .unwrap_or_else(|error| panic!("`{query}` was refused by the native route: {error}"));
    let fused =
        find_fused_series(&plan).unwrap_or_else(|| panic!("`{query}` did not plan natively"));
    let NativeExpr::Window { input, op } = &fused.tree().root().expr else {
        panic!("`{query}` is not a window: {:?}", fused.tree().root().expr);
    };
    let input_spec = op
        .input_grid
        .as_ref()
        .expect("the subquery's window declares its body's grid")
        .spec();
    assert_eq!(
        (input_spec.start_ms, input_spec.step_ms, input_spec.len),
        (600_000, 300_000, 0),
        "`{query}` evaluates its body where a window reads it"
    );
    let NativeExpr::Input(bound) = &input.expr else {
        panic!("`{query}` still plans a body: {:?}", input.expr);
    };
    assert_eq!(
        bound
            .output
            .samples()
            .and_then(|schema| schema.eval_grid.as_ref())
            .map(|grid| grid.spec()),
        Some(input_spec),
        "`{query}` did not type its empty input on the child grid"
    );
    let output = op.output_grid.spec();
    assert_eq!(
        (output.start_ms, output.step_ms, output.len),
        (360_000, 60_000, 1),
        "`{query}` left the statement's grid"
    );
    let [child] = fused.children() else {
        panic!("`{query}` planned children: {:?}", fused.children());
    };
    let LogicalPlan::EmptyRelation(empty) = child else {
        panic!("`{query}` did not read an empty relation: {child:?}");
    };
    assert!(!empty.produce_one_row, "`{query}` produces a row");
    let declaration = SeriesFrameDeclaration::parse(empty.schema.as_arrow())
        .expect("the typed empty input declares a frame");
    assert_eq!(
        declaration.content(),
        FrameContent::Evaluated,
        "`{query}` did not declare an evaluated empty input"
    );
    assert_eq!(
        declaration
            .series()
            .eval_grid
            .as_ref()
            .map(|grid| grid.spec()),
        Some(input_spec),
        "`{query}` moved the empty input off the child grid"
    );
}

/// An empty subquery body publishes the layout its compiled body answers with: the output kind and
/// columns match a named point, including `count` and `label_replace` bodies.
#[tokio::test]
async fn empty_subquery_grid_keeps_the_compiled_body_kind() {
    // `(30s, 35s]` holds no multiple of the 10s step; `(35s, 40s]` holds 40s.
    for (query, kind) in [
        (
            "sum_over_time(histogram_count(some_metric)[5s:10s])",
            FieldKind::Float,
        ),
        ("sum_over_time(some_metric[5s:10s])", FieldKind::Histogram),
    ] {
        for at in [35, 40] {
            let table_provider = build_test_native_histogram_table_provider("some_metric").await;
            let plan = plan_native_at_instant_with_provider(query, at, table_provider)
                .await
                .unwrap_or_else(|error| panic!("`{query}` at {at}s was refused: {error}"));
            let fused = find_fused_series(&plan)
                .unwrap_or_else(|| panic!("`{query}` at {at}s left the native route: {plan:?}"));
            let expected = match kind {
                FieldKind::Float => ArrowDataType::Float64,
                FieldKind::Histogram => native_histogram_value_type().as_arrow_type(),
            };
            assert_eq!(
                &expected,
                native_value_field(fused, query).data_type(),
                "`{query}` at {at}s declared the wrong kind: {plan:?}"
            );
        }
    }

    for (query, label) in [
        ("sum_over_time(count(some_metric)[5s:10s])", None),
        (
            r#"sum_over_time(label_replace(some_metric, "dst", "$1", "tag_0", "(.*)")[5s:10s])"#,
            Some("dst"),
        ),
        (
            r#"sum_over_time(label_replace(vector(1), "dst", "x", "src", ".*")[5s:10s])"#,
            Some("dst"),
        ),
    ] {
        let empty = plan_native_at_instant_with_provider(
            query,
            35,
            build_native_fused_table_provider().await,
        )
        .await
        .unwrap_or_else(|error| panic!("`{query}` at 35s was refused: {error}"));
        let named = plan_native_at_instant_with_provider(
            query,
            40,
            build_native_fused_table_provider().await,
        )
        .await
        .unwrap_or_else(|error| panic!("`{query}` at 40s was refused: {error}"));
        assert_eq!(
            empty.schema().as_arrow(),
            named.schema().as_arrow(),
            "`{query}` publishes a different layout at an empty child grid"
        );
        if let Some(label) = label {
            for (at, plan) in [(35, &empty), (40, &named)] {
                assert!(
                    plan.schema()
                        .as_arrow()
                        .fields()
                        .iter()
                        .any(|field| field.name().as_str() == label),
                    "`{query}` at {at}s does not publish `{label}`: {plan:?}"
                );
            }
        }
    }
}

#[test]
fn subquery_child_window_is_the_child_grid_window() {
    let child_window = PromPlanner::subquery_child_window;
    // Exclusive lower bound; upper bound is the last parent evaluation step.
    assert_eq!(
        child_window(30_000, 60_000, 10_000, 0, 20_000, 10_000).unwrap(),
        Some((20_000, 60_000))
    );
    assert_eq!(
        child_window(45_000, 60_000, 10_000, 0, 20_000, 10_000).unwrap(),
        Some((30_000, 55_000))
    );
    assert_eq!(
        child_window(25_000, 60_000, 10_000, 0, 20_000, 10_000).unwrap(),
        Some((10_000, 55_000))
    );
    assert_eq!(
        child_window(35_000, 65_000, 30_000, 0, 20_000, 10_000).unwrap(),
        Some((20_000, 65_000))
    );
    assert_eq!(
        child_window(0, 55_000, 30_000, 0, 20_000, 10_000).unwrap(),
        Some((-10_000, 30_000))
    );
    // A nonempty child window can contribute no parent rows.
    assert_eq!(
        child_window(35_000, 65_000, 10_000, 0, 5_000, 10_000).unwrap(),
        Some((40_000, 65_000))
    );
    // The first child point is past the parent’s last evaluation.
    assert_eq!(
        child_window(35_000, 44_000, 10_000, 0, 5_000, 10_000).unwrap(),
        None
    );
    assert_eq!(
        child_window(30_000, 30_000, 1_000, 5_000, 20_000, 10_000).unwrap(),
        Some((10_000, 25_000))
    );
    assert_eq!(
        child_window(15_000, 15_000, 1_000, -5_000, 20_000, 10_000).unwrap(),
        Some((10_000, 20_000))
    );
    // Boundaries before the epoch floor towards minus infinity.
    assert_eq!(
        child_window(-15_000, -15_000, 1_000, 0, 20_000, 10_000).unwrap(),
        Some((-30_000, -15_000))
    );
    assert_eq!(
        child_window(-45_000, -45_000, 1_000, -10_000, 20_000, 10_000).unwrap(),
        Some((-50_000, -35_000))
    );
    // A grid start before the first sample is not clamped to it.
    assert_eq!(
        child_window(0, 0, 1_000, 0, 20_000, 10_000).unwrap(),
        Some((-10_000, 0))
    );
    // A zero parent interval leaves the upper bound unaligned.
    assert_eq!(
        child_window(0, 55_000, 0, 0, 20_000, 10_000).unwrap(),
        Some((-10_000, 55_000))
    );

    // Only the derived start overflows.
    let err = child_window(i64::MIN + 1_000, i64::MIN + 1_000, 1_000, 0, 2_000, 10).unwrap_err();
    assert!(
        matches!(
            &err,
            crate::promql::error::Error::SubqueryTimestampOutOfRange { timestamp, .. }
                if timestamp.contains("grid start") && timestamp.contains("-9223372036854776800")
        ),
        "{err}"
    );
    assert_eq!(err.status_code(), StatusCode::InvalidArguments, "{err}");
    // Only the derived end overflows.
    let err = child_window(i64::MAX - 1_000, i64::MAX - 1_000, 1, -2_000, 3_000, 10).unwrap_err();
    assert!(
        matches!(
            &err,
            crate::promql::error::Error::SubqueryTimestampOutOfRange { timestamp, .. }
                if timestamp.contains("grid end") && timestamp.contains("9223372036854776807")
        ),
        "{err}"
    );
    assert_eq!(err.status_code(), StatusCode::InvalidArguments, "{err}");
    // The wide window is nonempty even though its start overflows.
    let err = child_window(i64::MIN, i64::MAX, 10_000, i64::MAX, i64::MAX, 1_000).unwrap_err();
    assert!(
        matches!(
            &err,
            crate::promql::error::Error::SubqueryTimestampOutOfRange { timestamp, .. }
                if timestamp.contains("grid start")
        ),
        "{err}"
    );
    // Both derived bounds overflow; report the exact start without clipping.
    let err = child_window(i64::MAX - 1_000, i64::MAX - 1_000, 1, i64::MIN, 10, 1).unwrap_err();
    assert!(
        matches!(
            &err,
            crate::promql::error::Error::SubqueryTimestampOutOfRange { timestamp, .. }
                if timestamp.contains("grid start")
                    && timestamp.contains("18446744073709550606")
        ),
        "{err}"
    );
    assert_eq!(err.status_code(), StatusCode::InvalidArguments, "{err}");
    // Check emptiness before converting overflowing bounds.
    assert_eq!(
        child_window(i64::MAX, i64::MAX, 1_000, i64::MIN, 0, 1_000).unwrap(),
        None
    );
}

#[tokio::test]
async fn subquery_rejects_an_invalid_range_around_a_nested_subquery() {
    let err = plan_subquery_offset_probe(
        "sum_over_time((sum_over_time(off_grid[5s:10s]))[5s:10s])",
        44,
        35,
        10,
    )
    .await
    .unwrap_err();
    assert_eq!(err.status_code(), StatusCode::InvalidArguments, "{err}");
}

/// Rejects nonempty child windows whose derived millisecond bounds are unrepresentable.
#[tokio::test]
async fn subquery_rejects_a_child_window_out_of_the_representable_range() {
    // Offset is i64::MAX milliseconds; only the derived start overflows.
    let err = plan_subquery_offset_probe(
        "sum_over_time(off_grid[21366776s:10s] offset 292471208y21366775s807ms)",
        0,
        60,
        10,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(
            &err,
            crate::promql::error::Error::SubqueryTimestampOutOfRange { timestamp, .. }
                if timestamp.contains("grid start = -9223372058221550000")
        ),
        "{err}"
    );
    assert_eq!(err.status_code(), StatusCode::InvalidArguments, "{err}");
    // Offset is -i64::MAX milliseconds; only the derived end overflows.
    let err = plan_subquery_offset_probe(
        "sum_over_time(off_grid[20s:10s] offset -292471208y21366775s807ms)",
        0,
        60,
        10,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(
            &err,
            crate::promql::error::Error::SubqueryTimestampOutOfRange { timestamp, .. }
                if timestamp.contains("grid end = 9223372036854835807")
        ),
        "{err}"
    );
    assert_eq!(err.status_code(), StatusCode::InvalidArguments, "{err}");
}

/// An anchored subquery evaluates its child over the anchored window only, not over the whole
/// outer evaluation range, and an anchor that cannot be represented in milliseconds is rejected.
#[tokio::test]
async fn subquery_at_modifier_scans_only_the_anchored_window() {
    let plan = plan_subquery_offset_probe("sum_over_time(on_grid[20s:10s] @ 60)", 0, 100_000, 30)
        .await
        .unwrap();
    let plan_str = plan.display_indent_schema().to_string();
    // The child grid is the points 50s and 60s of `(40s, 60s]`.
    assert!(
        plan_str.contains("PromInstantManipulate: range=[50000..60000]"),
        "{plan_str}"
    );
    // The subquery is folded once, at the start of the evaluation, and only the outer replay spans
    // the evaluation range.
    assert!(
        plan_str.contains("PromRangeManipulate: req range=[0..0]"),
        "{plan_str}"
    );
    assert!(
        plan_str.contains("on_grid.timestamp <= TimestampMillisecond(60000, None)"),
        "the child must not be evaluated over the outer range:\n{plan_str}"
    );

    #[cfg(not(windows))]
    {
        let err = plan_subquery_offset_probe("sum_over_time(on_grid[20s:10s] @ 1e16)", 0, 60, 30)
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("Timestamp out of range for the `@` modifier"),
            "{err}"
        );
        assert_eq!(err.status_code(), StatusCode::InvalidArguments);
    }
}

#[tokio::test]
async fn test_hash_join() {
    let mut eval_stmt = EvalStmt {
        expr: PromExpr::NumberLiteral(NumberLiteral { val: 1.0 }),
        start: UNIX_EPOCH,
        end: UNIX_EPOCH
            .checked_add(Duration::from_secs(100_000))
            .unwrap(),
        interval: Duration::from_secs(5),
        lookback_delta: Duration::from_secs(1),
    };

    let case = r#"http_server_requests_seconds_sum{uri="/accounts/login"} / ignoring(kubernetes_pod_name,kubernetes_namespace) http_server_requests_seconds_count{uri="/accounts/login"}"#;

    let prom_expr = parser::parse(case).unwrap();
    eval_stmt.expr = prom_expr;
    let table_provider = build_test_table_provider_with_fields(
        &[
            (
                DEFAULT_SCHEMA_NAME.to_string(),
                "http_server_requests_seconds_sum".to_string(),
            ),
            (
                DEFAULT_SCHEMA_NAME.to_string(),
                "http_server_requests_seconds_count".to_string(),
            ),
        ],
        &["uri", "kubernetes_namespace", "kubernetes_pod_name"],
    )
    .await;
    // Should be ok
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();
    let expected = "Projection: http_server_requests_seconds_sum.uri, http_server_requests_seconds_count.greptime_timestamp, CAST(http_server_requests_seconds_sum.greptime_value AS Float64) / CAST(http_server_requests_seconds_count.greptime_value AS Float64) AS http_server_requests_seconds_sum.greptime_value / http_server_requests_seconds_count.greptime_value\
            \n  Projection: http_server_requests_seconds_sum.uri, http_server_requests_seconds_sum.kubernetes_namespace, http_server_requests_seconds_sum.kubernetes_pod_name, http_server_requests_seconds_sum.greptime_timestamp, http_server_requests_seconds_sum.greptime_value, http_server_requests_seconds_count.uri, http_server_requests_seconds_count.kubernetes_namespace, http_server_requests_seconds_count.kubernetes_pod_name, http_server_requests_seconds_count.greptime_timestamp, http_server_requests_seconds_count.greptime_value\
            \n    Filter: prom_assert_unique_match_group(__promql_match_group_count, http_server_requests_seconds_sum.uri)\
            \n      WindowAggr: windowExpr=[[count(Int64(1)) PARTITION BY [http_server_requests_seconds_sum.uri, http_server_requests_seconds_sum.greptime_timestamp] ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING AS __promql_match_group_count]]\
            \n        Inner Join: http_server_requests_seconds_sum.greptime_timestamp = http_server_requests_seconds_count.greptime_timestamp, http_server_requests_seconds_sum.uri = http_server_requests_seconds_count.uri\
            \n          SubqueryAlias: http_server_requests_seconds_sum\
            \n            PromInstantManipulate: range=[0..100000000], lookback=[1000], interval=[5000], time index=[greptime_timestamp]\
            \n              PromSeriesDivide: tags=[\"uri\", \"kubernetes_namespace\", \"kubernetes_pod_name\"]\
            \n                Sort: http_server_requests_seconds_sum.uri ASC NULLS FIRST, http_server_requests_seconds_sum.kubernetes_namespace ASC NULLS FIRST, http_server_requests_seconds_sum.kubernetes_pod_name ASC NULLS FIRST, http_server_requests_seconds_sum.greptime_timestamp ASC NULLS FIRST\
            \n                  Filter: http_server_requests_seconds_sum.uri = Utf8(\"/accounts/login\") AND http_server_requests_seconds_sum.greptime_timestamp >= TimestampMillisecond(-999, None) AND http_server_requests_seconds_sum.greptime_timestamp <= TimestampMillisecond(100000000, None)\
            \n                    TableScan: http_server_requests_seconds_sum\
            \n          SubqueryAlias: http_server_requests_seconds_count\
            \n            Projection: http_server_requests_seconds_count.uri, http_server_requests_seconds_count.kubernetes_namespace, http_server_requests_seconds_count.kubernetes_pod_name, http_server_requests_seconds_count.greptime_timestamp, http_server_requests_seconds_count.greptime_value\
            \n              Filter: prom_assert_unique_match_group(__promql_match_group_count, http_server_requests_seconds_count.uri)\
            \n                WindowAggr: windowExpr=[[count(Int64(1)) PARTITION BY [http_server_requests_seconds_count.uri, http_server_requests_seconds_count.greptime_timestamp] ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING AS __promql_match_group_count]]\
            \n                  PromInstantManipulate: range=[0..100000000], lookback=[1000], interval=[5000], time index=[greptime_timestamp]\
            \n                    PromSeriesDivide: tags=[\"uri\", \"kubernetes_namespace\", \"kubernetes_pod_name\"]\
            \n                      Sort: http_server_requests_seconds_count.uri ASC NULLS FIRST, http_server_requests_seconds_count.kubernetes_namespace ASC NULLS FIRST, http_server_requests_seconds_count.kubernetes_pod_name ASC NULLS FIRST, http_server_requests_seconds_count.greptime_timestamp ASC NULLS FIRST\
            \n                        Filter: http_server_requests_seconds_count.uri = Utf8(\"/accounts/login\") AND http_server_requests_seconds_count.greptime_timestamp >= TimestampMillisecond(-999, None) AND http_server_requests_seconds_count.greptime_timestamp <= TimestampMillisecond(100000000, None)\
            \n                          TableScan: http_server_requests_seconds_count";
    assert_eq!(plan.to_string(), expected);
}

#[tokio::test]
async fn test_nested_histogram_quantile() {
    let mut eval_stmt = EvalStmt {
        expr: PromExpr::NumberLiteral(NumberLiteral { val: 1.0 }),
        start: UNIX_EPOCH,
        end: UNIX_EPOCH
            .checked_add(Duration::from_secs(100_000))
            .unwrap(),
        interval: Duration::from_secs(5),
        lookback_delta: Duration::from_secs(1),
    };

    let case = r#"label_replace(histogram_quantile(0.99, sum by(pod, le, path, code) (rate(greptime_servers_grpc_requests_elapsed_bucket{container="frontend"}[1m0s]))), "pod_new", "$1", "pod", "greptimedb-frontend-[0-9a-z]*-(.*)")"#;

    let prom_expr = parser::parse(case).unwrap();
    eval_stmt.expr = prom_expr;
    let table_provider = build_test_table_provider_with_fields(
        &[(
            DEFAULT_SCHEMA_NAME.to_string(),
            "greptime_servers_grpc_requests_elapsed_bucket".to_string(),
        )],
        &["pod", "le", "path", "code", "container"],
    )
    .await;
    // Should be ok
    let _ = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();
}

#[tokio::test]
async fn test_histogram_quantile_binary_op() {
    let mut eval_stmt = EvalStmt {
        expr: PromExpr::NumberLiteral(NumberLiteral { val: 1.0 }),
        start: UNIX_EPOCH,
        end: UNIX_EPOCH
            .checked_add(Duration::from_secs(100_000))
            .unwrap(),
        interval: Duration::from_secs(5),
        lookback_delta: Duration::from_secs(1),
    };

    // Arithmetic applied to a histogram_quantile() result. Regression for #8144:
    // HistogramFold used to drop the input column qualifiers, so the binary-op
    // projection failed to resolve the qualified tag column.
    let case = r#"histogram_quantile(0.5, sum by (le, pod) (rate(http_request_duration_seconds_bucket[5m]))) + 0"#;

    let prom_expr = parser::parse(case).unwrap();
    eval_stmt.expr = prom_expr;
    let table_provider = build_test_table_provider_with_fields(
        &[(
            DEFAULT_SCHEMA_NAME.to_string(),
            "http_request_duration_seconds_bucket".to_string(),
        )],
        &["pod", "le"],
    )
    .await;
    // Should plan without a "No field named ..." error.
    let _ = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();
}

#[tokio::test]
async fn test_parse_and_operator() {
    let mut eval_stmt = EvalStmt {
        expr: PromExpr::NumberLiteral(NumberLiteral { val: 1.0 }),
        start: UNIX_EPOCH,
        end: UNIX_EPOCH
            .checked_add(Duration::from_secs(100_000))
            .unwrap(),
        interval: Duration::from_secs(5),
        lookback_delta: Duration::from_secs(1),
    };

    let cases = [
        r#"count (max by (persistentvolumeclaim,namespace) (kubelet_volume_stats_used_bytes{namespace=~".+"} ) and (max by (persistentvolumeclaim,namespace) (kubelet_volume_stats_used_bytes{namespace=~".+"} )) / (max by (persistentvolumeclaim,namespace) (kubelet_volume_stats_capacity_bytes{namespace=~".+"} )) >= (80 / 100)) or vector (0)"#,
        r#"count (max by (persistentvolumeclaim,namespace) (kubelet_volume_stats_used_bytes{namespace=~".+"} ) unless (max by (persistentvolumeclaim,namespace) (kubelet_volume_stats_used_bytes{namespace=~".+"} )) / (max by (persistentvolumeclaim,namespace) (kubelet_volume_stats_capacity_bytes{namespace=~".+"} )) >= (80 / 100)) or vector (0)"#,
    ];

    for case in cases {
        let prom_expr = parser::parse(case).unwrap();
        eval_stmt.expr = prom_expr;
        let table_provider = build_test_table_provider_with_fields(
            &[
                (
                    DEFAULT_SCHEMA_NAME.to_string(),
                    "kubelet_volume_stats_used_bytes".to_string(),
                ),
                (
                    DEFAULT_SCHEMA_NAME.to_string(),
                    "kubelet_volume_stats_capacity_bytes".to_string(),
                ),
            ],
            &["namespace", "persistentvolumeclaim"],
        )
        .await;
        // Should be ok
        let _ = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn test_nested_binary_op() {
    let mut eval_stmt = EvalStmt {
        expr: PromExpr::NumberLiteral(NumberLiteral { val: 1.0 }),
        start: UNIX_EPOCH,
        end: UNIX_EPOCH
            .checked_add(Duration::from_secs(100_000))
            .unwrap(),
        interval: Duration::from_secs(5),
        lookback_delta: Duration::from_secs(1),
    };

    let case = r#"sum(rate(nginx_ingress_controller_requests{job=~".*"}[2m])) -
        (
            sum(rate(nginx_ingress_controller_requests{namespace=~".*"}[2m]))
            or
            vector(0)
        )"#;

    let prom_expr = parser::parse(case).unwrap();
    eval_stmt.expr = prom_expr;
    let table_provider = build_test_table_provider_with_fields(
        &[(
            DEFAULT_SCHEMA_NAME.to_string(),
            "nginx_ingress_controller_requests".to_string(),
        )],
        &["namespace", "job"],
    )
    .await;
    // Should be ok
    let _ = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();
}

#[tokio::test]
async fn test_parse_or_operator() {
    let mut eval_stmt = EvalStmt {
        expr: PromExpr::NumberLiteral(NumberLiteral { val: 1.0 }),
        start: UNIX_EPOCH,
        end: UNIX_EPOCH
            .checked_add(Duration::from_secs(100_000))
            .unwrap(),
        interval: Duration::from_secs(5),
        lookback_delta: Duration::from_secs(1),
    };

    let case = r#"
        sum(rate(sysstat{tenant_name=~"tenant1",cluster_name=~"cluster1"}[120s])) by (cluster_name,tenant_name) /
        (sum(sysstat{tenant_name=~"tenant1",cluster_name=~"cluster1"}) by (cluster_name,tenant_name) * 100)
            or
        200 * sum(sysstat{tenant_name=~"tenant1",cluster_name=~"cluster1"}) by (cluster_name,tenant_name) /
        sum(sysstat{tenant_name=~"tenant1",cluster_name=~"cluster1"}) by (cluster_name,tenant_name)"#;

    let table_provider = build_test_table_provider_with_fields(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "sysstat".to_string())],
        &["tenant_name", "cluster_name"],
    )
    .await;
    eval_stmt.expr = parser::parse(case).unwrap();
    let _ = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    let case = r#"sum(delta(sysstat{tenant_name=~"sys",cluster_name=~"cluster1"}[2m])/120) by (cluster_name,tenant_name) /
            (sum(delta(sysstat{tenant_name=~"sys",cluster_name=~"cluster1"}[2m])/120) by (cluster_name,tenant_name) *1000) +
            sum(delta(sysstat{tenant_name=~"sys",cluster_name=~"cluster1"}[2m])/120) by (cluster_name,tenant_name) /
            (sum(delta(sysstat{tenant_name=~"sys",cluster_name=~"cluster1"}[2m])/120) by (cluster_name,tenant_name) *1000) >= 0
            or
            sum(delta(sysstat{tenant_name=~"sys",cluster_name=~"cluster1"}[2m])/120) by (cluster_name,tenant_name) /
            (sum(delta(sysstat{tenant_name=~"sys",cluster_name=~"cluster1"}[2m])/120) by (cluster_name,tenant_name) *1000) >= 0
            or
            sum(delta(sysstat{tenant_name=~"sys",cluster_name=~"cluster1"}[2m])/120) by (cluster_name,tenant_name) /
            (sum(delta(sysstat{tenant_name=~"sys",cluster_name=~"cluster1"}[2m])/120) by (cluster_name,tenant_name) *1000) >= 0"#;
    let table_provider = build_test_table_provider_with_fields(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "sysstat".to_string())],
        &["tenant_name", "cluster_name"],
    )
    .await;
    eval_stmt.expr = parser::parse(case).unwrap();
    let _ = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    let case = r#"(sum(background_waitevent_cnt{tenant_name=~"sys",cluster_name=~"cluster1"}) by (cluster_name,tenant_name) +
            sum(foreground_waitevent_cnt{tenant_name=~"sys",cluster_name=~"cluster1"}) by (cluster_name,tenant_name)) or
            (sum(background_waitevent_cnt{tenant_name=~"sys",cluster_name=~"cluster1"}) by (cluster_name,tenant_name)) or
            (sum(foreground_waitevent_cnt{tenant_name=~"sys",cluster_name=~"cluster1"}) by (cluster_name,tenant_name))"#;
    let table_provider = build_test_table_provider_with_fields(
        &[
            (
                DEFAULT_SCHEMA_NAME.to_string(),
                "background_waitevent_cnt".to_string(),
            ),
            (
                DEFAULT_SCHEMA_NAME.to_string(),
                "foreground_waitevent_cnt".to_string(),
            ),
        ],
        &["tenant_name", "cluster_name"],
    )
    .await;
    eval_stmt.expr = parser::parse(case).unwrap();
    let _ = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    let case = r#"avg(node_load1{cluster_name=~"cluster1"}) by (cluster_name,host_name) or max(container_cpu_load_average_10s{cluster_name=~"cluster1"}) by (cluster_name,host_name) * 100 / max(container_spec_cpu_quota{cluster_name=~"cluster1"}) by (cluster_name,host_name)"#;
    let table_provider = build_test_table_provider_with_fields(
        &[
            (DEFAULT_SCHEMA_NAME.to_string(), "node_load1".to_string()),
            (
                DEFAULT_SCHEMA_NAME.to_string(),
                "container_cpu_load_average_10s".to_string(),
            ),
            (
                DEFAULT_SCHEMA_NAME.to_string(),
                "container_spec_cpu_quota".to_string(),
            ),
        ],
        &["cluster_name", "host_name"],
    )
    .await;
    eval_stmt.expr = parser::parse(case).unwrap();
    let _ = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();
}

#[tokio::test]
async fn value_matcher() {
    // template
    let mut eval_stmt = EvalStmt {
        expr: PromExpr::NumberLiteral(NumberLiteral { val: 1.0 }),
        start: UNIX_EPOCH,
        end: UNIX_EPOCH
            .checked_add(Duration::from_secs(100_000))
            .unwrap(),
        interval: Duration::from_secs(5),
        lookback_delta: Duration::from_secs(1),
    };

    let cases = [
        // single equal matcher
        (
            r#"some_metric{__field__="field_1"}"#,
            vec![
                "some_metric.field_1",
                "some_metric.tag_0",
                "some_metric.tag_1",
                "some_metric.tag_2",
                "some_metric.timestamp",
            ],
        ),
        // two equal matchers
        (
            r#"some_metric{__field__="field_1", __field__="field_0"}"#,
            vec![
                "some_metric.field_0",
                "some_metric.field_1",
                "some_metric.tag_0",
                "some_metric.tag_1",
                "some_metric.tag_2",
                "some_metric.timestamp",
            ],
        ),
        // single not_eq matcher
        (
            r#"some_metric{__field__!="field_1"}"#,
            vec![
                "some_metric.field_0",
                "some_metric.field_2",
                "some_metric.tag_0",
                "some_metric.tag_1",
                "some_metric.tag_2",
                "some_metric.timestamp",
            ],
        ),
        // two not_eq matchers
        (
            r#"some_metric{__field__!="field_1", __field__!="field_2"}"#,
            vec![
                "some_metric.field_0",
                "some_metric.tag_0",
                "some_metric.tag_1",
                "some_metric.tag_2",
                "some_metric.timestamp",
            ],
        ),
        // equal and not_eq matchers (no conflict)
        (
            r#"some_metric{__field__="field_1", __field__!="field_0"}"#,
            vec![
                "some_metric.field_1",
                "some_metric.tag_0",
                "some_metric.tag_1",
                "some_metric.tag_2",
                "some_metric.timestamp",
            ],
        ),
        // equal and not_eq matchers (conflict)
        (
            r#"some_metric{__field__="field_2", __field__!="field_2"}"#,
            vec![
                "some_metric.tag_0",
                "some_metric.tag_1",
                "some_metric.tag_2",
                "some_metric.timestamp",
            ],
        ),
        // single regex eq matcher
        (
            r#"some_metric{__field__=~"field_1|field_2"}"#,
            vec![
                "some_metric.field_1",
                "some_metric.field_2",
                "some_metric.tag_0",
                "some_metric.tag_1",
                "some_metric.tag_2",
                "some_metric.timestamp",
            ],
        ),
        // single regex not_eq matcher
        (
            r#"some_metric{__field__!~"field_1|field_2"}"#,
            vec![
                "some_metric.field_0",
                "some_metric.tag_0",
                "some_metric.tag_1",
                "some_metric.tag_2",
                "some_metric.timestamp",
            ],
        ),
    ];

    for case in cases {
        let prom_expr = parser::parse(case.0).unwrap();
        eval_stmt.expr = prom_expr;
        let table_provider = build_test_table_provider(
            &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
            3,
            3,
        )
        .await;
        let plan =
            PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
                .await
                .unwrap();
        let mut fields = plan.schema().field_names();
        let mut expected = case.1.into_iter().map(String::from).collect::<Vec<_>>();
        fields.sort();
        expected.sort();
        assert_eq!(fields, expected, "case: {:?}", case.0);
    }

    let bad_cases = [
        r#"some_metric{__field__="nonexistent"}"#,
        r#"some_metric{__field__!="nonexistent"}"#,
    ];

    for case in bad_cases {
        let prom_expr = parser::parse(case).unwrap();
        eval_stmt.expr = prom_expr;
        let table_provider = build_test_table_provider(
            &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
            3,
            3,
        )
        .await;
        let plan =
            PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
                .await;
        assert!(plan.is_err(), "case: {:?}", case);
    }
}

#[tokio::test]
async fn custom_schema() {
    let query = "some_alt_metric{__schema__=\"greptime_private\"}";
    let expected = String::from(
        "PromInstantManipulate: range=[0..100000000], lookback=[1000], interval=[5000], time index=[timestamp] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n  PromSeriesDivide: tags=[\"tag_0\"] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n    Sort: greptime_private.some_alt_metric.tag_0 ASC NULLS FIRST, greptime_private.some_alt_metric.timestamp ASC NULLS FIRST [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n      Filter: greptime_private.some_alt_metric.timestamp >= TimestampMillisecond(-999, None) AND greptime_private.some_alt_metric.timestamp <= TimestampMillisecond(100000000, None) [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n        TableScan: greptime_private.some_alt_metric [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]",
    );

    indie_query_plan_compare(query, expected).await;

    let query = "some_alt_metric{__database__=\"greptime_private\"}";
    let expected = String::from(
        "PromInstantManipulate: range=[0..100000000], lookback=[1000], interval=[5000], time index=[timestamp] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n  PromSeriesDivide: tags=[\"tag_0\"] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n    Sort: greptime_private.some_alt_metric.tag_0 ASC NULLS FIRST, greptime_private.some_alt_metric.timestamp ASC NULLS FIRST [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n      Filter: greptime_private.some_alt_metric.timestamp >= TimestampMillisecond(-999, None) AND greptime_private.some_alt_metric.timestamp <= TimestampMillisecond(100000000, None) [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n        TableScan: greptime_private.some_alt_metric [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]",
    );

    indie_query_plan_compare(query, expected).await;

    let query = "some_alt_metric{__schema__=\"greptime_private\"} / some_metric";
    let expected = String::from(
        "Projection: some_metric.tag_0, some_metric.timestamp, CAST(greptime_private.some_alt_metric.field_0 AS Float64) / CAST(some_metric.field_0 AS Float64) AS greptime_private.some_alt_metric.field_0 / some_metric.field_0 [tag_0:Utf8, timestamp:Timestamp(ms), greptime_private.some_alt_metric.field_0 / some_metric.field_0:Float64;N]\
            \n  Inner Join: greptime_private.some_alt_metric.tag_0 = some_metric.tag_0, greptime_private.some_alt_metric.timestamp = some_metric.timestamp [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n    SubqueryAlias: greptime_private.some_alt_metric [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n      PromInstantManipulate: range=[0..100000000], lookback=[1000], interval=[5000], time index=[timestamp] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n        PromSeriesDivide: tags=[\"tag_0\"] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n          Sort: greptime_private.some_alt_metric.tag_0 ASC NULLS FIRST, greptime_private.some_alt_metric.timestamp ASC NULLS FIRST [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n            Filter: greptime_private.some_alt_metric.timestamp >= TimestampMillisecond(-999, None) AND greptime_private.some_alt_metric.timestamp <= TimestampMillisecond(100000000, None) [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n              TableScan: greptime_private.some_alt_metric [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n    SubqueryAlias: some_metric [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n      PromInstantManipulate: range=[0..100000000], lookback=[1000], interval=[5000], time index=[timestamp] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n        PromSeriesDivide: tags=[\"tag_0\"] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n          Sort: some_metric.tag_0 ASC NULLS FIRST, some_metric.timestamp ASC NULLS FIRST [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n            Filter: some_metric.timestamp >= TimestampMillisecond(-999, None) AND some_metric.timestamp <= TimestampMillisecond(100000000, None) [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n              TableScan: some_metric [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]",
    );

    indie_query_plan_compare(query, expected).await;
}

#[tokio::test]
async fn only_equals_is_supported_for_special_matcher() {
    let queries = &[
        "some_alt_metric{__schema__!=\"greptime_private\"}",
        "some_alt_metric{__schema__=~\"lalala\"}",
        "some_alt_metric{__database__!=\"greptime_private\"}",
        "some_alt_metric{__database__=~\"lalala\"}",
    ];

    for query in queries {
        let prom_expr = parser::parse(query).unwrap();
        let eval_stmt = EvalStmt {
            expr: prom_expr,
            start: UNIX_EPOCH,
            end: UNIX_EPOCH
                .checked_add(Duration::from_secs(100_000))
                .unwrap(),
            interval: Duration::from_secs(5),
            lookback_delta: Duration::from_secs(1),
        };

        let table_provider = build_test_table_provider(
            &[
                (DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string()),
                (
                    "greptime_private".to_string(),
                    "some_alt_metric".to_string(),
                ),
            ],
            1,
            1,
        )
        .await;

        let plan =
            PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
                .await;
        assert!(plan.is_err(), "query: {:?}", query);
    }
}

#[tokio::test]
async fn native_scan_bounds_preserve_zero_lookback_and_overflow() {
    let table_provider = build_test_table_provider(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
        1,
        1,
    )
    .await;
    let mut planner = PromPlanner {
        table_provider,
        ctx: PromPlannerContext::from_eval_stmt(&build_eval_stmt("some_metric")).unwrap(),
        promql_annotations: None,
        native_fused: false,
        native_binary_offer: true,
    };
    planner.ctx.time_index_column = Some("timestamp".to_string());
    planner.ctx.start = 1_000;
    planner.ctx.lookback_delta = 0;
    let schema = Arc::new(
        DFSchema::try_from(ArrowSchema::new(vec![Field::new(
            "timestamp",
            ArrowDataType::Timestamp(ArrowTimeUnit::Nanosecond, None),
            false,
        )]))
        .unwrap(),
    );
    for (end, interval, windows) in [
        (1_000, 1_000, 1),
        (2_000, 1_000, 1),
        (7_201_000, 7_200_000, 2),
    ] {
        planner.ctx.end = end;
        planner.ctx.interval = interval;
        let filter = planner
            .build_time_index_filter(0, &schema)
            .unwrap()
            .unwrap()
            .to_string();
        assert_eq!(filter.matches(">=").count(), windows, "{filter}");
        assert!(
            filter.contains("TimestampNanosecond(1000000000, None)"),
            "{filter}"
        );
    }
    planner.ctx.end = i64::MAX;
    let filter = planner
        .build_time_index_filter(0, &schema)
        .unwrap()
        .unwrap()
        .to_string();
    assert!(
        filter.contains("timestamp >= TimestampNanosecond(1000000000, None)"),
        "{filter}"
    );

    // A lookback subtraction can underflow milliseconds while the upper bound remains
    // representable. Keep that upper bound so LastRow cannot select a future sample.
    let ms_schema = Arc::new(
        DFSchema::try_from(ArrowSchema::new(vec![Field::new(
            "timestamp",
            ArrowDataType::Timestamp(ArrowTimeUnit::Millisecond, None),
            false,
        )]))
        .unwrap(),
    );
    planner.ctx.start = i64::MIN + 100;
    planner.ctx.end = planner.ctx.start;
    planner.ctx.lookback_delta = 200;
    let filter = planner
        .build_time_index_filter(0, &ms_schema)
        .unwrap()
        .unwrap()
        .to_string();
    assert_eq!(
        filter,
        format!(
            "timestamp <= TimestampMillisecond({}, None)",
            i64::MIN + 100
        )
    );

    // The lower bound can also overflow while converting milliseconds to native nanoseconds.
    // Its representable upper bound still has to reach the scan.
    planner.ctx.start = 0;
    planner.ctx.end = 0;
    planner.ctx.lookback_delta = 300_000;
    let filter = planner
        .build_time_index_filter(9_223_372_036_854, &schema)
        .unwrap()
        .unwrap()
        .to_string();
    assert_eq!(
        filter,
        "timestamp <= TimestampNanosecond(-9223372036854000000, None)"
    );
}

#[tokio::test]
async fn test_non_ms_precision() {
    let catalog_list = MemoryCatalogManager::with_default_setup();
    let columns = vec![
        ColumnSchema::new(
            "tag".to_string(),
            ConcreteDataType::string_datatype(),
            false,
        ),
        ColumnSchema::new(
            "timestamp".to_string(),
            ConcreteDataType::timestamp_nanosecond_datatype(),
            false,
        )
        .with_time_index(true),
        ColumnSchema::new(
            "field".to_string(),
            ConcreteDataType::float64_datatype(),
            true,
        ),
    ];
    let schema = Arc::new(Schema::new(columns));
    let table_meta = TableMetaBuilder::empty()
        .schema(schema)
        .primary_key_indices(vec![0])
        .value_indices(vec![2])
        .next_column_id(1024)
        .build()
        .unwrap();
    let table_info = TableInfoBuilder::default()
        .name("metrics".to_string())
        .meta(table_meta)
        .build()
        .unwrap();
    let table = EmptyTable::from_table_info(&table_info);
    assert!(
        catalog_list
            .register_table_sync(RegisterTableRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: "metrics".to_string(),
                table_id: 1024,
                table,
            })
            .is_ok()
    );

    let plan = PromPlanner::stmt_to_plan(
        DfTableSourceProvider::new(
            catalog_list.clone(),
            false,
            QueryContext::arc(),
            DummyDecoder::arc(),
            true,
        ),
        &EvalStmt {
            expr: parser::parse("metrics{tag = \"1\"}").unwrap(),
            start: UNIX_EPOCH,
            end: UNIX_EPOCH
                .checked_add(Duration::from_secs(100_000))
                .unwrap(),
            interval: Duration::from_secs(5),
            lookback_delta: Duration::from_secs(1),
        },
        &build_query_engine_state(),
    )
    .await
    .unwrap();
    assert_eq!(
        plan.display_indent_schema().to_string(),
        "PromInstantManipulate: range=[0..100000000], lookback=[1000], interval=[5000], time index=[timestamp] [field:Float64;N, tag:Utf8, timestamp:Timestamp(ms)]\n  PromSeriesDivide: tags=[\"tag\"] [field:Float64;N, tag:Utf8, timestamp:Timestamp(ns)]\n    Sort: metrics.tag ASC NULLS FIRST, metrics.timestamp ASC NULLS FIRST [field:Float64;N, tag:Utf8, timestamp:Timestamp(ns)]\n      Filter: metrics.tag = Utf8(\"1\") AND metrics.timestamp > TimestampNanosecond(-1000000000, None) AND metrics.timestamp <= TimestampNanosecond(100000000000000, None) [field:Float64;N, tag:Utf8, timestamp:Timestamp(ns)]\n        Projection: metrics.field, metrics.tag, metrics.timestamp [field:Float64;N, tag:Utf8, timestamp:Timestamp(ns)]\n          TableScan: metrics [tag:Utf8, timestamp:Timestamp(ns), field:Float64;N]"
    );
    let plan = PromPlanner::stmt_to_plan(
        DfTableSourceProvider::new(
            catalog_list.clone(),
            false,
            QueryContext::arc(),
            DummyDecoder::arc(),
            true,
        ),
        &EvalStmt {
            expr: parser::parse("avg_over_time(metrics{tag = \"1\"}[5s])").unwrap(),
            start: UNIX_EPOCH,
            end: UNIX_EPOCH
                .checked_add(Duration::from_secs(100_000))
                .unwrap(),
            interval: Duration::from_secs(5),
            lookback_delta: Duration::from_secs(1),
        },
        &build_query_engine_state(),
    )
    .await
    .unwrap();
    assert_eq!(
        plan.display_indent_schema().to_string(),
        "Filter: prom_avg_over_time(timestamp_range,field) IS NOT NULL [timestamp:Timestamp(ms), prom_avg_over_time(timestamp_range,field):Float64;N, tag:Utf8]\n  Projection: metrics.timestamp, prom_avg_over_time(timestamp_range, field) AS prom_avg_over_time(timestamp_range,field), metrics.tag [timestamp:Timestamp(ms), prom_avg_over_time(timestamp_range,field):Float64;N, tag:Utf8]\n    PromRangeManipulate: req range=[0..100000000], interval=[5000], eval range=[5000], time index=[timestamp], values=[\"field\"] [field:Dictionary(Int64, Float64);N, tag:Utf8, timestamp:Timestamp(ms), timestamp_range:Dictionary(Int64, Timestamp(ms))]\n      PromSeriesNormalize: offset=[0], time index=[timestamp], filter NaN: [true] [field:Float64;N, tag:Utf8, timestamp:Timestamp(ns)]\n        PromSeriesDivide: tags=[\"tag\"] [field:Float64;N, tag:Utf8, timestamp:Timestamp(ns)]\n          Sort: metrics.tag ASC NULLS FIRST, metrics.timestamp ASC NULLS FIRST [field:Float64;N, tag:Utf8, timestamp:Timestamp(ns)]\n            Filter: metrics.tag = Utf8(\"1\") AND metrics.timestamp > TimestampNanosecond(-5000000000, None) AND metrics.timestamp <= TimestampNanosecond(100000000000000, None) [field:Float64;N, tag:Utf8, timestamp:Timestamp(ns)]\n              Projection: metrics.field, metrics.tag, metrics.timestamp [field:Float64;N, tag:Utf8, timestamp:Timestamp(ns)]\n                TableScan: metrics [tag:Utf8, timestamp:Timestamp(ns), field:Float64;N]"
    );
}

#[tokio::test]
async fn test_nonexistent_label() {
    // template
    let mut eval_stmt = EvalStmt {
        expr: PromExpr::NumberLiteral(NumberLiteral { val: 1.0 }),
        start: UNIX_EPOCH,
        end: UNIX_EPOCH
            .checked_add(Duration::from_secs(100_000))
            .unwrap(),
        interval: Duration::from_secs(5),
        lookback_delta: Duration::from_secs(1),
    };

    let case = r#"some_metric{nonexistent="hi"}"#;
    let prom_expr = parser::parse(case).unwrap();
    eval_stmt.expr = prom_expr;
    let table_provider = build_test_table_provider(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
        3,
        3,
    )
    .await;
    // Should be ok
    let _ = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();
}

#[tokio::test]
async fn test_label_join() {
    let prom_expr =
        parser::parse("label_join(up{tag_0='api-server'}, 'foo', ',', 'tag_1', 'tag_2', 'tag_3')")
            .unwrap();
    let eval_stmt = EvalStmt {
        expr: prom_expr,
        start: UNIX_EPOCH,
        end: UNIX_EPOCH
            .checked_add(Duration::from_secs(100_000))
            .unwrap(),
        interval: Duration::from_secs(5),
        lookback_delta: Duration::from_secs(1),
    };

    let table_provider =
        build_test_table_provider(&[(DEFAULT_SCHEMA_NAME.to_string(), "up".to_string())], 4, 1)
            .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    let expected = r#"
Filter: up.field_0 IS NOT NULL [timestamp:Timestamp(ms), field_0:Float64;N, foo:Utf8;N, tag_0:Utf8, tag_1:Utf8, tag_2:Utf8, tag_3:Utf8]
  Projection: up.timestamp, up.field_0, nullif(concat_ws(Utf8(","), coalesce(up.tag_1, Utf8("")), coalesce(up.tag_2, Utf8("")), coalesce(up.tag_3, Utf8(""))), Utf8("")) AS foo, up.tag_0, up.tag_1, up.tag_2, up.tag_3 [timestamp:Timestamp(ms), field_0:Float64;N, foo:Utf8;N, tag_0:Utf8, tag_1:Utf8, tag_2:Utf8, tag_3:Utf8]
    PromInstantManipulate: range=[0..100000000], lookback=[1000], interval=[5000], time index=[timestamp] [tag_0:Utf8, tag_1:Utf8, tag_2:Utf8, tag_3:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]
      PromSeriesDivide: tags=["tag_0", "tag_1", "tag_2", "tag_3"] [tag_0:Utf8, tag_1:Utf8, tag_2:Utf8, tag_3:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]
        Sort: up.tag_0 ASC NULLS FIRST, up.tag_1 ASC NULLS FIRST, up.tag_2 ASC NULLS FIRST, up.tag_3 ASC NULLS FIRST, up.timestamp ASC NULLS FIRST [tag_0:Utf8, tag_1:Utf8, tag_2:Utf8, tag_3:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]
          Filter: up.tag_0 = Utf8("api-server") AND up.timestamp >= TimestampMillisecond(-999, None) AND up.timestamp <= TimestampMillisecond(100000000, None) [tag_0:Utf8, tag_1:Utf8, tag_2:Utf8, tag_3:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]
            TableScan: up [tag_0:Utf8, tag_1:Utf8, tag_2:Utf8, tag_3:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]"#;

    let ret = plan.display_indent_schema().to_string();
    assert_eq!(format!("\n{ret}"), expected, "\n{}", ret);
}

#[tokio::test]
async fn test_label_replace() {
    let prom_expr =
        parser::parse("label_replace(up{tag_0=\"a:c\"}, \"foo\", \"$1\", \"tag_0\", \"(.*):.*\")")
            .unwrap();
    let eval_stmt = EvalStmt {
        expr: prom_expr,
        start: UNIX_EPOCH,
        end: UNIX_EPOCH
            .checked_add(Duration::from_secs(100_000))
            .unwrap(),
        interval: Duration::from_secs(5),
        lookback_delta: Duration::from_secs(1),
    };

    let table_provider =
        build_test_table_provider(&[(DEFAULT_SCHEMA_NAME.to_string(), "up".to_string())], 1, 1)
            .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();

    let expected = r#"
Filter: up.field_0 IS NOT NULL [timestamp:Timestamp(ms), field_0:Float64;N, foo:Utf8;N, tag_0:Utf8]
  Projection: up.timestamp, up.field_0, CASE WHEN regexp_like(coalesce(up.tag_0, Utf8("")), Utf8("^(?s:(.*):.*)$")) THEN nullif(regexp_replace(coalesce(up.tag_0, Utf8("")), Utf8("^(?s:(.*):.*)$"), Utf8("$1")), Utf8("")) ELSE Utf8(NULL) END AS foo, up.tag_0 [timestamp:Timestamp(ms), field_0:Float64;N, foo:Utf8;N, tag_0:Utf8]
    PromInstantManipulate: range=[0..100000000], lookback=[1000], interval=[5000], time index=[timestamp] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]
      PromSeriesDivide: tags=["tag_0"] [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]
        Sort: up.tag_0 ASC NULLS FIRST, up.timestamp ASC NULLS FIRST [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]
          Filter: up.tag_0 = Utf8("a:c") AND up.timestamp >= TimestampMillisecond(-999, None) AND up.timestamp <= TimestampMillisecond(100000000, None) [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]
            TableScan: up [tag_0:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]"#;

    let ret = plan.display_indent_schema().to_string();
    assert_eq!(format!("\n{ret}"), expected, "\n{}", ret);
}

#[tokio::test]
async fn label_replace_aggregation_queries_plan_successfully() {
    let aggregate = r#"sum by (foo) (label_replace(some_metric, "foo", "$1", "tag_0", "(.*)"))"#;
    let queries = [
        aggregate.to_string(),
        format!("{aggregate} <= 10"),
        format!("{aggregate} * 0.8"),
        format!("0.8 * {aggregate}"),
        format!("{aggregate} <= {aggregate} * 0.8"),
    ];
    let state = build_query_engine_state();
    let mut failures = Vec::new();

    for query in queries {
        let table_provider = build_test_table_provider(
            &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
            1,
            1,
        )
        .await;
        if let Err(error) =
            PromPlanner::stmt_to_plan(table_provider, &build_eval_stmt(&query), &state).await
        {
            failures.push(format!("{query}: {error:?}"));
        }
    }

    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[tokio::test]
async fn test_matchers_to_expr() {
    let mut eval_stmt = EvalStmt {
        expr: PromExpr::NumberLiteral(NumberLiteral { val: 1.0 }),
        start: UNIX_EPOCH,
        end: UNIX_EPOCH
            .checked_add(Duration::from_secs(100_000))
            .unwrap(),
        interval: Duration::from_secs(5),
        lookback_delta: Duration::from_secs(1),
    };
    let case =
        r#"sum(prometheus_tsdb_head_series{tag_1=~"(10.0.160.237:8080|10.0.160.237:9090)"})"#;

    let prom_expr = parser::parse(case).unwrap();
    eval_stmt.expr = prom_expr;
    let table_provider = build_test_table_provider(
        &[(
            DEFAULT_SCHEMA_NAME.to_string(),
            "prometheus_tsdb_head_series".to_string(),
        )],
        3,
        3,
    )
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();
    let expected = "Sort: prometheus_tsdb_head_series.timestamp ASC NULLS LAST [timestamp:Timestamp(ms), sum(prometheus_tsdb_head_series.field_0):Float64;N, sum(prometheus_tsdb_head_series.field_1):Float64;N, sum(prometheus_tsdb_head_series.field_2):Float64;N]\
        \n  Aggregate: groupBy=[[prometheus_tsdb_head_series.timestamp]], aggr=[[sum(prometheus_tsdb_head_series.field_0), sum(prometheus_tsdb_head_series.field_1), sum(prometheus_tsdb_head_series.field_2)]] [timestamp:Timestamp(ms), sum(prometheus_tsdb_head_series.field_0):Float64;N, sum(prometheus_tsdb_head_series.field_1):Float64;N, sum(prometheus_tsdb_head_series.field_2):Float64;N]\
        \n    PromInstantManipulate: range=[0..100000000], lookback=[1000], interval=[5000], time index=[timestamp] [tag_0:Utf8, tag_1:Utf8, tag_2:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, field_1:Float64;N, field_2:Float64;N]\
        \n      PromSeriesDivide: tags=[\"tag_0\", \"tag_1\", \"tag_2\"] [tag_0:Utf8, tag_1:Utf8, tag_2:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, field_1:Float64;N, field_2:Float64;N]\
        \n        Sort: prometheus_tsdb_head_series.tag_0 ASC NULLS FIRST, prometheus_tsdb_head_series.tag_1 ASC NULLS FIRST, prometheus_tsdb_head_series.tag_2 ASC NULLS FIRST, prometheus_tsdb_head_series.timestamp ASC NULLS FIRST [tag_0:Utf8, tag_1:Utf8, tag_2:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, field_1:Float64;N, field_2:Float64;N]\
        \n          Filter: prometheus_tsdb_head_series.tag_1 ~ Utf8(\"^(?:(10.0.160.237:8080|10.0.160.237:9090))$\") AND prometheus_tsdb_head_series.timestamp >= TimestampMillisecond(-999, None) AND prometheus_tsdb_head_series.timestamp <= TimestampMillisecond(100000000, None) [tag_0:Utf8, tag_1:Utf8, tag_2:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, field_1:Float64;N, field_2:Float64;N]\
        \n            TableScan: prometheus_tsdb_head_series [tag_0:Utf8, tag_1:Utf8, tag_2:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, field_1:Float64;N, field_2:Float64;N]";
    assert_eq!(plan.display_indent_schema().to_string(), expected);
}

#[tokio::test]
async fn test_matchers_to_expr_redundant_non_capturing_groups() {
    // Regression test for #10573: `.*` and `(?:.*)` match exactly the same
    // label values, so they must produce the same label predicate. The same
    // holds for `.+` / `(?:.+)` and the negated matchers.
    let state = build_query_engine_state();
    let table = [(DEFAULT_SCHEMA_NAME.to_string(), "regex_metric".to_string())];

    async fn plan(case: &str, table: &[(String, String)], state: &QueryEngineState) -> String {
        let provider = build_test_table_provider_with_fields(table, &["region"]).await;
        let stmt = build_eval_stmt(case);
        PromPlanner::stmt_to_plan(provider, &stmt, state)
            .await
            .unwrap()
            .display_indent_schema()
            .to_string()
    }

    // Match-all: the regex predicate is dropped entirely. The `.`/newline
    // caveat applies equally to every spelling.
    let plain = plan(r#"regex_metric{region=~".*"}"#, &table, &state).await;
    assert!(
        !plain.contains("region ~"),
        "match-all must drop the regex predicate: {plain}"
    );
    for grouped in [
        r#"regex_metric{region=~"(?:.*)"}"#,
        r#"regex_metric{region=~"(?:(?:.*))"}"#,
    ] {
        assert_eq!(
            plan(grouped, &table, &state).await,
            plain,
            "grouped match-all must plan like `.*`"
        );
    }

    // Match-nonempty: simplified to `region != ''`.
    let plus = plan(r#"regex_metric{region=~".+"}"#, &table, &state).await;
    assert!(
        plus.contains(r#"region != Utf8("")"#),
        "match-nonempty must become != '': {plus}"
    );
    assert_eq!(
        plan(r#"regex_metric{region=~"(?:.+)"}"#, &table, &state).await,
        plus
    );

    // Negated match-all: constant false.
    let not_all = plan(r#"regex_metric{region!~".*"}"#, &table, &state).await;
    assert!(
        not_all.contains("Boolean(false)"),
        "negated match-all must be false: {not_all}"
    );
    assert_eq!(
        plan(r#"regex_metric{region!~"(?:.*)"}"#, &table, &state).await,
        not_all
    );

    // Negated match-nonempty: `region = ''`.
    let not_plus = plan(r#"regex_metric{region!~".+"}"#, &table, &state).await;
    assert!(
        not_plus.contains(r#"region = Utf8("")"#),
        "negated match-nonempty must become = '': {not_plus}"
    );
    assert_eq!(
        plan(r#"regex_metric{region!~"(?:.+)"}"#, &table, &state).await,
        not_plus
    );

    // A group around a real pattern is not a match-all spelling: the regex
    // predicate must survive untouched.
    let real = plan(r#"regex_metric{region=~"(?:foo|bar)"}"#, &table, &state).await;
    assert!(
        real.contains(r#"region ~ Utf8("^(?:(?:foo|bar))$")"#),
        "real pattern must keep its regex: {real}"
    );

    // A flagged group can change what `.` matches, so it must not be peeled.
    let dotall = plan(r#"regex_metric{region=~"(?s:.*)"}"#, &table, &state).await;
    assert!(
        dotall.contains(r#"region ~ Utf8("^(?:(?s:.*))$")"#),
        "flagged group must keep its regex: {dotall}"
    );
}

#[tokio::test]
async fn test_topk_expr() {
    let mut eval_stmt = EvalStmt {
        expr: PromExpr::NumberLiteral(NumberLiteral { val: 1.0 }),
        start: UNIX_EPOCH,
        end: UNIX_EPOCH
            .checked_add(Duration::from_secs(100_000))
            .unwrap(),
        interval: Duration::from_secs(5),
        lookback_delta: Duration::from_secs(1),
    };
    let case = r#"topk(10, sum(prometheus_tsdb_head_series{ip=~"(10.0.160.237:8080|10.0.160.237:9090)"}) by (ip))"#;

    let prom_expr = parser::parse(case).unwrap();
    eval_stmt.expr = prom_expr;
    let table_provider = build_test_table_provider_with_fields(
        &[
            (
                DEFAULT_SCHEMA_NAME.to_string(),
                "prometheus_tsdb_head_series".to_string(),
            ),
            (
                DEFAULT_SCHEMA_NAME.to_string(),
                "http_server_requests_seconds_count".to_string(),
            ),
        ],
        &["ip"],
    )
    .await;

    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();
    let expected = "Projection: sum(prometheus_tsdb_head_series.greptime_value), prometheus_tsdb_head_series.ip, prometheus_tsdb_head_series.greptime_timestamp [sum(prometheus_tsdb_head_series.greptime_value):Float64;N, ip:Utf8, greptime_timestamp:Timestamp(ms)]\
        \n  Sort: prometheus_tsdb_head_series.greptime_timestamp ASC NULLS LAST, row_number() PARTITION BY [prometheus_tsdb_head_series.greptime_timestamp] ORDER BY [isnan(sum(prometheus_tsdb_head_series.greptime_value)) ASC NULLS FIRST, sum(prometheus_tsdb_head_series.greptime_value) DESC NULLS FIRST, prometheus_tsdb_head_series.ip DESC NULLS FIRST] ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW ASC NULLS LAST [ip:Utf8, greptime_timestamp:Timestamp(ms), sum(prometheus_tsdb_head_series.greptime_value):Float64;N, row_number() PARTITION BY [prometheus_tsdb_head_series.greptime_timestamp] ORDER BY [isnan(sum(prometheus_tsdb_head_series.greptime_value)) ASC NULLS FIRST, sum(prometheus_tsdb_head_series.greptime_value) DESC NULLS FIRST, prometheus_tsdb_head_series.ip DESC NULLS FIRST] ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW:UInt64]\
        \n    Filter: row_number() PARTITION BY [prometheus_tsdb_head_series.greptime_timestamp] ORDER BY [isnan(sum(prometheus_tsdb_head_series.greptime_value)) ASC NULLS FIRST, sum(prometheus_tsdb_head_series.greptime_value) DESC NULLS FIRST, prometheus_tsdb_head_series.ip DESC NULLS FIRST] ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW <= Float64(10) [ip:Utf8, greptime_timestamp:Timestamp(ms), sum(prometheus_tsdb_head_series.greptime_value):Float64;N, row_number() PARTITION BY [prometheus_tsdb_head_series.greptime_timestamp] ORDER BY [isnan(sum(prometheus_tsdb_head_series.greptime_value)) ASC NULLS FIRST, sum(prometheus_tsdb_head_series.greptime_value) DESC NULLS FIRST, prometheus_tsdb_head_series.ip DESC NULLS FIRST] ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW:UInt64]\
        \n      WindowAggr: windowExpr=[[row_number() PARTITION BY [prometheus_tsdb_head_series.greptime_timestamp] ORDER BY [isnan(sum(prometheus_tsdb_head_series.greptime_value)) ASC NULLS FIRST, sum(prometheus_tsdb_head_series.greptime_value) DESC NULLS FIRST, prometheus_tsdb_head_series.ip DESC NULLS FIRST] ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]] [ip:Utf8, greptime_timestamp:Timestamp(ms), sum(prometheus_tsdb_head_series.greptime_value):Float64;N, row_number() PARTITION BY [prometheus_tsdb_head_series.greptime_timestamp] ORDER BY [isnan(sum(prometheus_tsdb_head_series.greptime_value)) ASC NULLS FIRST, sum(prometheus_tsdb_head_series.greptime_value) DESC NULLS FIRST, prometheus_tsdb_head_series.ip DESC NULLS FIRST] ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW:UInt64]\
        \n        Sort: prometheus_tsdb_head_series.ip ASC NULLS LAST, prometheus_tsdb_head_series.greptime_timestamp ASC NULLS LAST [ip:Utf8, greptime_timestamp:Timestamp(ms), sum(prometheus_tsdb_head_series.greptime_value):Float64;N]\
        \n          Aggregate: groupBy=[[prometheus_tsdb_head_series.ip, prometheus_tsdb_head_series.greptime_timestamp]], aggr=[[sum(prometheus_tsdb_head_series.greptime_value)]] [ip:Utf8, greptime_timestamp:Timestamp(ms), sum(prometheus_tsdb_head_series.greptime_value):Float64;N]\
        \n            PromInstantManipulate: range=[0..100000000], lookback=[1000], interval=[5000], time index=[greptime_timestamp] [ip:Utf8, greptime_timestamp:Timestamp(ms), greptime_value:Float64;N]\
        \n              PromSeriesDivide: tags=[\"ip\"] [ip:Utf8, greptime_timestamp:Timestamp(ms), greptime_value:Float64;N]\
        \n                Sort: prometheus_tsdb_head_series.ip ASC NULLS FIRST, prometheus_tsdb_head_series.greptime_timestamp ASC NULLS FIRST [ip:Utf8, greptime_timestamp:Timestamp(ms), greptime_value:Float64;N]\
        \n                  Filter: prometheus_tsdb_head_series.ip ~ Utf8(\"^(?:(10.0.160.237:8080|10.0.160.237:9090))$\") AND prometheus_tsdb_head_series.greptime_timestamp >= TimestampMillisecond(-999, None) AND prometheus_tsdb_head_series.greptime_timestamp <= TimestampMillisecond(100000000, None) [ip:Utf8, greptime_timestamp:Timestamp(ms), greptime_value:Float64;N]\
        \n                    TableScan: prometheus_tsdb_head_series [ip:Utf8, greptime_timestamp:Timestamp(ms), greptime_value:Float64;N]";

    assert_eq!(plan.display_indent_schema().to_string(), expected);
}

#[tokio::test]
async fn test_count_values_expr() {
    let mut eval_stmt = EvalStmt {
        expr: PromExpr::NumberLiteral(NumberLiteral { val: 1.0 }),
        start: UNIX_EPOCH,
        end: UNIX_EPOCH
            .checked_add(Duration::from_secs(100_000))
            .unwrap(),
        interval: Duration::from_secs(5),
        lookback_delta: Duration::from_secs(1),
    };
    let case = r#"count_values('series', prometheus_tsdb_head_series{ip=~"(10.0.160.237:8080|10.0.160.237:9090)"}) by (ip)"#;

    let prom_expr = parser::parse(case).unwrap();
    eval_stmt.expr = prom_expr;
    let table_provider = build_test_table_provider_with_fields(
        &[
            (
                DEFAULT_SCHEMA_NAME.to_string(),
                "prometheus_tsdb_head_series".to_string(),
            ),
            (
                DEFAULT_SCHEMA_NAME.to_string(),
                "http_server_requests_seconds_count".to_string(),
            ),
        ],
        &["ip"],
    )
    .await;

    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();
    let expected = "Sort: prometheus_tsdb_head_series.ip ASC NULLS LAST, prometheus_tsdb_head_series.greptime_timestamp ASC NULLS LAST, prometheus_tsdb_head_series.series ASC NULLS LAST [count(prometheus_tsdb_head_series.greptime_value):Int64, ip:Utf8, greptime_timestamp:Timestamp(ms), series:Utf8;N]\
        \n  Projection: count(prometheus_tsdb_head_series.greptime_value), prometheus_tsdb_head_series.ip, prometheus_tsdb_head_series.greptime_timestamp, prom_float_to_string(prometheus_tsdb_head_series.greptime_value) AS series [count(prometheus_tsdb_head_series.greptime_value):Int64, ip:Utf8, greptime_timestamp:Timestamp(ms), series:Utf8;N]\
        \n    Aggregate: groupBy=[[prometheus_tsdb_head_series.ip, prometheus_tsdb_head_series.greptime_timestamp, prom_float_to_string(prometheus_tsdb_head_series.greptime_value)]], aggr=[[count(prometheus_tsdb_head_series.greptime_value)]] [ip:Utf8, greptime_timestamp:Timestamp(ms), prom_float_to_string(prometheus_tsdb_head_series.greptime_value):Utf8;N, count(prometheus_tsdb_head_series.greptime_value):Int64]\
        \n      PromInstantManipulate: range=[0..100000000], lookback=[1000], interval=[5000], time index=[greptime_timestamp] [ip:Utf8, greptime_timestamp:Timestamp(ms), greptime_value:Float64;N]\
        \n        PromSeriesDivide: tags=[\"ip\"] [ip:Utf8, greptime_timestamp:Timestamp(ms), greptime_value:Float64;N]\
        \n          Sort: prometheus_tsdb_head_series.ip ASC NULLS FIRST, prometheus_tsdb_head_series.greptime_timestamp ASC NULLS FIRST [ip:Utf8, greptime_timestamp:Timestamp(ms), greptime_value:Float64;N]\
        \n            Filter: prometheus_tsdb_head_series.ip ~ Utf8(\"^(?:(10.0.160.237:8080|10.0.160.237:9090))$\") AND prometheus_tsdb_head_series.greptime_timestamp >= TimestampMillisecond(-999, None) AND prometheus_tsdb_head_series.greptime_timestamp <= TimestampMillisecond(100000000, None) [ip:Utf8, greptime_timestamp:Timestamp(ms), greptime_value:Float64;N]\
        \n              TableScan: prometheus_tsdb_head_series [ip:Utf8, greptime_timestamp:Timestamp(ms), greptime_value:Float64;N]";

    assert_eq!(plan.display_indent_schema().to_string(), expected);
}

/// An alias may name an `Int64` value `__tsid`: only the internal identifier is stripped.
///
/// The series identifier is the internal `UInt64` key or the `Utf8` label synthesized from it, so
/// those two are the only `__tsid` columns the planner removes. `count(...)` answers `Int64`, and an
/// alias that publishes it as `__tsid` is the statement's own column: stripping it would answer the
/// statement with no value at all.
#[tokio::test]
async fn test_tsid_alias_keeps_an_int64_value() {
    let eval_stmt =
        QueryLanguageParser::apply_alias_extension(build_eval_stmt("count(some_metric)"), "__tsid");
    let table_provider = build_test_table_provider(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
        1,
        1,
    )
    .await;
    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();
    let display = plan.display_indent_schema().to_string();
    let field = plan
        .schema()
        .fields()
        .iter()
        .find(|field| field.name() == "__tsid")
        .unwrap_or_else(|| panic!("the aliased value keeps its column: {display}"));
    assert_eq!(&ArrowDataType::Int64, field.data_type(), "{display}");
}

#[tokio::test]
async fn test_value_alias() {
    let mut eval_stmt = EvalStmt {
        expr: PromExpr::NumberLiteral(NumberLiteral { val: 1.0 }),
        start: UNIX_EPOCH,
        end: UNIX_EPOCH
            .checked_add(Duration::from_secs(100_000))
            .unwrap(),
        interval: Duration::from_secs(5),
        lookback_delta: Duration::from_secs(1),
    };
    let case = r#"count_values('series', prometheus_tsdb_head_series{ip=~"(10.0.160.237:8080|10.0.160.237:9090)"}) by (ip)"#;

    let prom_expr = parser::parse(case).unwrap();
    eval_stmt.expr = prom_expr;
    eval_stmt = QueryLanguageParser::apply_alias_extension(eval_stmt, "my_series");
    let table_provider = build_test_table_provider_with_fields(
        &[
            (
                DEFAULT_SCHEMA_NAME.to_string(),
                "prometheus_tsdb_head_series".to_string(),
            ),
            (
                DEFAULT_SCHEMA_NAME.to_string(),
                "http_server_requests_seconds_count".to_string(),
            ),
        ],
        &["ip"],
    )
    .await;

    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();
    let expected = r#"
Projection: count(prometheus_tsdb_head_series.greptime_value) AS my_series, prometheus_tsdb_head_series.ip, prometheus_tsdb_head_series.series, prometheus_tsdb_head_series.greptime_timestamp [my_series:Int64, ip:Utf8, series:Utf8;N, greptime_timestamp:Timestamp(ms)]
  Sort: prometheus_tsdb_head_series.ip ASC NULLS LAST, prometheus_tsdb_head_series.greptime_timestamp ASC NULLS LAST, prometheus_tsdb_head_series.series ASC NULLS LAST [count(prometheus_tsdb_head_series.greptime_value):Int64, ip:Utf8, greptime_timestamp:Timestamp(ms), series:Utf8;N]
    Projection: count(prometheus_tsdb_head_series.greptime_value), prometheus_tsdb_head_series.ip, prometheus_tsdb_head_series.greptime_timestamp, prom_float_to_string(prometheus_tsdb_head_series.greptime_value) AS series [count(prometheus_tsdb_head_series.greptime_value):Int64, ip:Utf8, greptime_timestamp:Timestamp(ms), series:Utf8;N]
      Aggregate: groupBy=[[prometheus_tsdb_head_series.ip, prometheus_tsdb_head_series.greptime_timestamp, prom_float_to_string(prometheus_tsdb_head_series.greptime_value)]], aggr=[[count(prometheus_tsdb_head_series.greptime_value)]] [ip:Utf8, greptime_timestamp:Timestamp(ms), prom_float_to_string(prometheus_tsdb_head_series.greptime_value):Utf8;N, count(prometheus_tsdb_head_series.greptime_value):Int64]
        PromInstantManipulate: range=[0..100000000], lookback=[1000], interval=[5000], time index=[greptime_timestamp] [ip:Utf8, greptime_timestamp:Timestamp(ms), greptime_value:Float64;N]
          PromSeriesDivide: tags=["ip"] [ip:Utf8, greptime_timestamp:Timestamp(ms), greptime_value:Float64;N]
            Sort: prometheus_tsdb_head_series.ip ASC NULLS FIRST, prometheus_tsdb_head_series.greptime_timestamp ASC NULLS FIRST [ip:Utf8, greptime_timestamp:Timestamp(ms), greptime_value:Float64;N]
              Filter: prometheus_tsdb_head_series.ip ~ Utf8("^(?:(10.0.160.237:8080|10.0.160.237:9090))$") AND prometheus_tsdb_head_series.greptime_timestamp >= TimestampMillisecond(-999, None) AND prometheus_tsdb_head_series.greptime_timestamp <= TimestampMillisecond(100000000, None) [ip:Utf8, greptime_timestamp:Timestamp(ms), greptime_value:Float64;N]
                TableScan: prometheus_tsdb_head_series [ip:Utf8, greptime_timestamp:Timestamp(ms), greptime_value:Float64;N]"#;
    assert_eq!(format!("\n{}", plan.display_indent_schema()), expected);
}

#[tokio::test]
async fn test_quantile_expr() {
    let mut eval_stmt = EvalStmt {
        expr: PromExpr::NumberLiteral(NumberLiteral { val: 1.0 }),
        start: UNIX_EPOCH,
        end: UNIX_EPOCH
            .checked_add(Duration::from_secs(100_000))
            .unwrap(),
        interval: Duration::from_secs(5),
        lookback_delta: Duration::from_secs(1),
    };
    let case = r#"quantile(0.3, sum(prometheus_tsdb_head_series{ip=~"(10.0.160.237:8080|10.0.160.237:9090)"}) by (ip))"#;

    let prom_expr = parser::parse(case).unwrap();
    eval_stmt.expr = prom_expr;
    let table_provider = build_test_table_provider_with_fields(
        &[
            (
                DEFAULT_SCHEMA_NAME.to_string(),
                "prometheus_tsdb_head_series".to_string(),
            ),
            (
                DEFAULT_SCHEMA_NAME.to_string(),
                "http_server_requests_seconds_count".to_string(),
            ),
        ],
        &["ip"],
    )
    .await;

    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();
    let expected = "Sort: prometheus_tsdb_head_series.greptime_timestamp ASC NULLS LAST [greptime_timestamp:Timestamp(ms), quantile(Float64(0.3),sum(prometheus_tsdb_head_series.greptime_value)):Float64;N]\
        \n  Aggregate: groupBy=[[prometheus_tsdb_head_series.greptime_timestamp]], aggr=[[quantile(Float64(0.3), sum(prometheus_tsdb_head_series.greptime_value))]] [greptime_timestamp:Timestamp(ms), quantile(Float64(0.3),sum(prometheus_tsdb_head_series.greptime_value)):Float64;N]\
        \n    Sort: prometheus_tsdb_head_series.ip ASC NULLS LAST, prometheus_tsdb_head_series.greptime_timestamp ASC NULLS LAST [ip:Utf8, greptime_timestamp:Timestamp(ms), sum(prometheus_tsdb_head_series.greptime_value):Float64;N]\
        \n      Aggregate: groupBy=[[prometheus_tsdb_head_series.ip, prometheus_tsdb_head_series.greptime_timestamp]], aggr=[[sum(prometheus_tsdb_head_series.greptime_value)]] [ip:Utf8, greptime_timestamp:Timestamp(ms), sum(prometheus_tsdb_head_series.greptime_value):Float64;N]\
        \n        PromInstantManipulate: range=[0..100000000], lookback=[1000], interval=[5000], time index=[greptime_timestamp] [ip:Utf8, greptime_timestamp:Timestamp(ms), greptime_value:Float64;N]\
        \n          PromSeriesDivide: tags=[\"ip\"] [ip:Utf8, greptime_timestamp:Timestamp(ms), greptime_value:Float64;N]\
        \n            Sort: prometheus_tsdb_head_series.ip ASC NULLS FIRST, prometheus_tsdb_head_series.greptime_timestamp ASC NULLS FIRST [ip:Utf8, greptime_timestamp:Timestamp(ms), greptime_value:Float64;N]\
        \n              Filter: prometheus_tsdb_head_series.ip ~ Utf8(\"^(?:(10.0.160.237:8080|10.0.160.237:9090))$\") AND prometheus_tsdb_head_series.greptime_timestamp >= TimestampMillisecond(-999, None) AND prometheus_tsdb_head_series.greptime_timestamp <= TimestampMillisecond(100000000, None) [ip:Utf8, greptime_timestamp:Timestamp(ms), greptime_value:Float64;N]\
        \n                TableScan: prometheus_tsdb_head_series [ip:Utf8, greptime_timestamp:Timestamp(ms), greptime_value:Float64;N]";

    assert_eq!(plan.display_indent_schema().to_string(), expected);
}

#[tokio::test]
async fn test_or_not_exists_table_label() {
    let state = build_query_engine_state();
    let provider = build_test_table_provider_with_fields(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "normal_metric".to_string())],
        &["job"],
    )
    .await;
    let raw = PromPlanner::stmt_to_plan(
        provider,
        &build_eval_stmt(r#"missing_metric or on(absent_label) normal_metric"#),
        &state,
    )
    .await
    .unwrap();
    assert!(
        raw.display_indent_schema()
            .to_string()
            .contains("__promql_or_match_0@")
    );
    let (optimized, batches) = execute(raw, &state).await;
    assert_no_internal_or_keys(optimized.schema());
    assert!(batches.iter().all(|batch| {
        batch
            .schema()
            .fields()
            .iter()
            .all(|field| !field.name().starts_with("__promql_or_match_"))
    }));
}

#[tokio::test]
async fn test_histogram_quantile_missing_le_column() {
    let mut eval_stmt = EvalStmt {
        expr: PromExpr::NumberLiteral(NumberLiteral { val: 1.0 }),
        start: UNIX_EPOCH,
        end: UNIX_EPOCH
            .checked_add(Duration::from_secs(100_000))
            .unwrap(),
        interval: Duration::from_secs(5),
        lookback_delta: Duration::from_secs(1),
    };

    // Test case: histogram_quantile with a table that doesn't have 'le' column
    let case = r#"histogram_quantile(0.99, sum by(pod,instance,le) (rate(non_existent_histogram_bucket{instance=~"xxx"}[1m])))"#;

    let prom_expr = parser::parse(case).unwrap();
    eval_stmt.expr = prom_expr;

    // Create a table provider with a table that doesn't have 'le' column
    let table_provider = build_test_table_provider_with_fields(
        &[(
            DEFAULT_SCHEMA_NAME.to_string(),
            "non_existent_histogram_bucket".to_string(),
        )],
        &["pod", "instance"], // Note: no 'le' column
    )
    .await;

    // Should return empty result instead of error
    let result =
        PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state()).await;

    // This should succeed now (returning empty result) instead of failing with "Cannot find column le"
    assert!(
        result.is_ok(),
        "Expected successful plan creation with empty result, but got error: {:?}",
        result.err()
    );

    // Verify that the result is an EmptyRelation
    let plan = result.unwrap();
    match plan {
        LogicalPlan::EmptyRelation(_) => {
            // This is what we expect
        }
        _ => panic!("Expected EmptyRelation, but got: {:?}", plan),
    }
}

#[tokio::test]
async fn test_direct_or_normalizes_missing_match_labels() {
    type Case<'a> = (
        Option<Option<&'a str>>,
        Option<Option<&'a str>>,
        i64,
        i64,
        &'a [(f64, Option<&'a str>)],
    );

    let modifier = or_modifier("lhs or on(k) rhs");
    #[rustfmt::skip]
    let cases: &[Case<'_>] = &[
        (None, None, 1, 1, &[(1.0, None)]),
        (None, Some(Some("")), 1, 1, &[(1.0, None)]),
        (Some(Some("")), None, 1, 1, &[(1.0, Some(""))]),
        (None, Some(Some("r")), 1, 1, &[(1.0, None), (2.0, Some("r"))]),
        (Some(Some("l")), None, 1, 1, &[(1.0, Some("l")), (2.0, None)]),
        (Some(None), Some(Some("")), 1, 1, &[(1.0, None)]),
        (Some(None), Some(Some("r")), 1, 1, &[(1.0, None), (2.0, Some("r"))]),
        (Some(Some("same")), Some(Some("same")), 1, 2, &[(1.0, Some("same")), (2.0, Some("same"))]),
    ];
    for &(left, right, left_ts, right_ts, expected) in cases {
        let (optimized, batches) = run(
            &matrix_source("lhs", left, left_ts, 1.0),
            &matrix_source("rhs", right, right_ts, 2.0),
            matrix_context("lhs", left),
            matrix_context("rhs", right),
            &modifier,
        )
        .await;
        assert_no_internal_or_keys(optimized.schema());
        assert_eq!(
            rows(&batches),
            expected
                .iter()
                .map(|(value, label)| (*value, label.map(str::to_string)))
                .collect::<Vec<_>>()
        );
    }
}

#[tokio::test]
async fn test_direct_or_match_modifiers() {
    for (modifier, left, right, expected) in [
        (None, "left", "right", 2),
        (or_modifier("lhs or on(k) rhs"), "same", "same", 1),
        (or_modifier("lhs or on() rhs"), "left", "right", 1),
        (or_modifier("lhs or ignoring(k) rhs"), "left", "right", 1),
    ] {
        let (_, batches) = run(
            &matrix_source("lhs", Some(Some(left)), 1, 1.0),
            &matrix_source("rhs", Some(Some(right)), 1, 2.0),
            direct_or_context("lhs", &["job", "k"], "v"),
            direct_or_context("rhs", &["job", "k"], "v"),
            &modifier,
        )
        .await;
        assert_eq!(batch_rows(&batches), expected);
    }
}

#[tokio::test]
async fn test_direct_or_nested_projection_uses_left_context() {
    let left = matrix_source("lhs", Some(Some("k")), 1, 1.0);
    let right = matrix_source("rhs", Some(Some("k")), 1, 2.0);
    let raw = plan_direct_or(
        scan(&left),
        scan(&right),
        direct_or_context("lhs", &["job", "k"], "v"),
        direct_or_context("rhs", &["job", "k"], "v"),
        &or_modifier("lhs or on(k) rhs"),
    )
    .await;
    assert!(raw.schema().iter().any(|(qualifier, field)| {
        qualifier.as_ref().is_some_and(|q| q.to_string() == "lhs") && field.name() == "v"
    }));
    let nested = LogicalPlanBuilder::from(raw)
        .project(vec![
            DfExpr::BinaryExpr(BinaryExpr {
                left: Box::new(DfExpr::Column(Column::new(
                    Some(TableReference::bare("lhs")),
                    "v",
                ))),
                op: Operator::Plus,
                right: Box::new(lit(1.0)),
            })
            .alias("v_plus"),
        ])
        .unwrap()
        .build()
        .unwrap();
    let (_, batches) = execute(nested, &build_query_engine_state()).await;
    assert_eq!(values(&batches, "v_plus"), vec![2.0]);
}

#[tokio::test]
async fn test_direct_or_skips_user_internal_key_name() {
    const USER_TAG: &str = "__promql_or_match_0";
    let left = tagged_source(
        "lhs",
        false,
        (USER_TAG, Some("left")),
        DirectOrValue::Float64(1.0),
    );
    let right = tagged_source(
        "rhs",
        false,
        (USER_TAG, Some("right")),
        DirectOrValue::Float64(2.0),
    );
    let raw = plan_direct_or(
        scan(&left),
        scan(&right),
        direct_or_context("lhs", &["job", USER_TAG], "v"),
        direct_or_context("rhs", &["job", USER_TAG], "v"),
        &or_modifier("lhs or on(missing_label) rhs"),
    )
    .await;
    assert!(
        raw.display_indent_schema()
            .to_string()
            .contains("__promql_or_match_1@")
    );
    let (_, batches) = execute(raw, &build_query_engine_state()).await;
    assert!(
        batches
            .iter()
            .all(|batch| batch.column_by_name(USER_TAG).is_some())
    );
}

#[tokio::test]
async fn test_direct_or_substrait_round_trip_with_normalized_key() {
    let state = build_query_engine_state();
    let ctx = SessionContext::new_with_state(state.session_state());
    let catalog = Arc::new(MemoryCatalogProvider::new());
    catalog
        .register_schema("public", Arc::new(MemorySchemaProvider::new()))
        .unwrap();
    ctx.register_catalog("datafusion", catalog);
    let left = matrix_source("lhs", Some(Some("")), 1, 1.0);
    let right = matrix_source("rhs", None, 1, 2.0);
    ctx.register_table(
        TableReference::full("datafusion", "public", "lhs"),
        table(&left),
    )
    .unwrap();
    ctx.register_table(
        TableReference::full("datafusion", "public", "rhs"),
        table(&right),
    )
    .unwrap();
    let raw = plan_direct_or(
        ctx.table("datafusion.public.lhs")
            .await
            .unwrap()
            .into_unoptimized_plan(),
        ctx.table("datafusion.public.rhs")
            .await
            .unwrap()
            .into_unoptimized_plan(),
        direct_or_context("lhs", &["job", "k"], "v"),
        direct_or_context("rhs", &["job"], "v"),
        &or_modifier("lhs or on(k) rhs"),
    )
    .await;
    let decoded = DFLogicalSubstraitConvertor
        .decode(
            DFLogicalSubstraitConvertor
                .encode(&raw, DefaultSerializer)
                .unwrap(),
            ctx.state(),
        )
        .await
        .unwrap();
    let (optimized, batches) = execute(decoded, &state).await;
    assert_no_internal_or_keys(optimized.schema());
    assert!(batches.iter().all(|batch| {
        batch
            .schema()
            .fields()
            .iter()
            .all(|field| !field.name().starts_with("__promql_or_match_"))
    }));
    assert_eq!(values(&batches, "v"), vec![1.0]);
}

#[tokio::test]
async fn test_direct_or_numeric_value_types() {
    let left = tagged_source("lhs", true, ("k", Some("lhs")), DirectOrValue::Int64(0));
    let right = tagged_source(
        "rhs",
        false,
        ("k", Some("rhs")),
        DirectOrValue::Float64(0.5),
    );
    let (optimized, batches) = run(
        &left,
        &right,
        direct_or_context("lhs", &["job", "k"], "v"),
        direct_or_context("rhs", &["job", "k"], "v"),
        &or_modifier("lhs or on(k) rhs"),
    )
    .await;
    assert_eq!(
        optimized
            .schema()
            .field_with_name(None, "v")
            .unwrap()
            .data_type(),
        &ArrowDataType::Float64
    );
    assert_eq!(values(&batches, "v"), vec![0.5]);
    let provider = build_test_table_provider_with_fields(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "dummy".to_string())],
        &[],
    )
    .await;
    let mut planner = PromPlanner {
        table_provider: provider,
        ctx: PromPlannerContext::default(),
        promql_annotations: None,
        native_fused: false,
        native_binary_offer: true,
    };
    let left_context = direct_or_context("lhs", &["job"], "v");
    let right_context = direct_or_context("rhs", &["job"], "v");
    let error = planner
        .or_operator(
            scan(&job_source("lhs", DirectOrValue::Utf8("x"))),
            scan(&job_source("rhs", DirectOrValue::Float64(1.0))),
            left_context.tag_columns.iter().cloned().collect(),
            right_context.tag_columns.iter().cloned().collect(),
            left_context,
            right_context,
            &or_modifier("lhs or on() rhs"),
        )
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("OR value fields have incompatible types")
    );
}

#[tokio::test]
async fn test_or_with_histogram_quantile_missing_le_column() {
    let case = r#"histogram_quantile(0.99, non_existent_histogram_bucket) or normal_metric"#;
    let eval_stmt = build_eval_stmt(case);
    let table_provider = build_missing_le_or_normal_metric_table_provider().await;

    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();
    assert_normal_metric_schema(&plan);
}

#[tokio::test]
async fn test_or_with_right_empty_histogram_restores_left_context() {
    let eval_stmt = build_eval_stmt(
        r#"abs(sum by(instance) (normal_metric) or histogram_quantile(0.99, sum by(pod) (non_existent_histogram_bucket)))"#,
    );
    let table_provider = build_missing_le_or_normal_metric_table_provider().await;

    PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();
}

#[tokio::test]
async fn test_or_with_both_empty_histograms() {
    let eval_stmt = build_eval_stmt(
        r#"histogram_quantile(0.99, sum by(pod) (left_histogram_bucket)) or histogram_quantile(0.99, sum by(instance) (right_histogram_bucket))"#,
    );
    let table_provider = build_test_table_provider_with_fields(
        &[
            (
                DEFAULT_SCHEMA_NAME.to_string(),
                "left_histogram_bucket".to_string(),
            ),
            (
                DEFAULT_SCHEMA_NAME.to_string(),
                "right_histogram_bucket".to_string(),
            ),
        ],
        &["pod", "instance"],
    )
    .await;

    let plan = PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
        .await
        .unwrap();
    match plan {
        LogicalPlan::EmptyRelation(relation) => {
            assert!(!relation.produce_one_row);
            assert!(!relation.schema.fields().is_empty());
            assert!(
                relation
                    .schema
                    .fields()
                    .iter()
                    .any(|field| field.data_type() == &ArrowDataType::Float64)
            );
            assert!(
                relation
                    .schema
                    .fields()
                    .iter()
                    .any(|field| field.name() == "pod")
            );
            assert!(
                !relation
                    .schema
                    .fields()
                    .iter()
                    .any(|field| field.name() == "instance")
            );
        }
        _ => panic!("Expected EmptyRelation, but got: {plan:?}"),
    }
}

#[tokio::test]
async fn test_nested_or_with_both_empty_histograms() {
    for case in [
        r#"abs(histogram_quantile(0.99, left_histogram_bucket) or histogram_quantile(0.99, right_histogram_bucket))"#,
        r#"(histogram_quantile(0.99, left_histogram_bucket) or histogram_quantile(0.99, right_histogram_bucket)) + 1"#,
    ] {
        let eval_stmt = build_eval_stmt(case);
        let table_provider = build_test_table_provider_with_fields(
            &[
                (
                    DEFAULT_SCHEMA_NAME.to_string(),
                    "left_histogram_bucket".to_string(),
                ),
                (
                    DEFAULT_SCHEMA_NAME.to_string(),
                    "right_histogram_bucket".to_string(),
                ),
            ],
            &["pod", "instance"],
        )
        .await;

        PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn test_or_with_empty_histogram_modifiers() {
    for case in [
        r#"histogram_quantile(0.99, non_existent_histogram_bucket) or on(pod) normal_metric"#,
        r#"normal_metric or ignoring(instance) histogram_quantile(0.99, non_existent_histogram_bucket)"#,
    ] {
        let eval_stmt = build_eval_stmt(case);
        let table_provider = build_missing_le_or_normal_metric_table_provider().await;

        let plan =
            PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state())
                .await
                .unwrap();
        assert_normal_metric_schema(&plan);
    }
}

#[tokio::test]
async fn test_unless_preserves_left_context_for_histogram() {
    let eval_stmt = build_eval_stmt(
        r#"histogram_quantile(0.99, bucket_metric unless on(job) normal_metric) or fallback_metric"#,
    );
    let state = build_query_engine_state();
    let plan = PromPlanner::stmt_to_plan(
        build_set_op_context_table_provider().await,
        &eval_stmt,
        &state,
    )
    .await
    .unwrap();
    assert!(contains_histogram_fold(&plan), "{plan:?}");
    let (optimized, physical) = optimize_and_create_physical_plan(&state, plan).await;
    assert!(contains_histogram_fold(&optimized), "{optimized:?}");
    let batches = datafusion::physical_plan::collect(physical, state.session_state().task_ctx())
        .await
        .unwrap();
    assert!(batches.iter().all(|batch| batch.num_rows() == 0));
}

#[tokio::test]
async fn test_and_preserves_left_context_for_histogram() {
    let eval_stmt = build_eval_stmt(
        r#"histogram_quantile(0.99, bucket_metric and on(job) normal_metric) or fallback_metric"#,
    );
    let plan = PromPlanner::stmt_to_plan(
        build_set_op_context_table_provider().await,
        &eval_stmt,
        &build_query_engine_state(),
    )
    .await
    .unwrap();
    assert!(contains_histogram_fold(&plan), "{plan:?}");
}

#[tokio::test]
async fn test_and_preserves_left_context_when_le_is_missing() {
    let eval_stmt =
        build_eval_stmt(r#"histogram_quantile(0.99, normal_metric and on(job) bucket_metric)"#);
    let plan = PromPlanner::stmt_to_plan(
        build_set_op_context_table_provider().await,
        &eval_stmt,
        &build_query_engine_state(),
    )
    .await
    .unwrap();
    assert!(matches!(&plan, LogicalPlan::EmptyRelation(_)), "{plan:?}");
    assert!(!plan.schema().fields().is_empty());
    assert!(!contains_histogram_fold(&plan), "{plan:?}");
}

async fn build_matching_filter_plan(query: &str) -> String {
    let table_provider = build_test_table_provider_with_distinct_tags(&[
        ("metric_a", &["host", "device"]),
        ("metric_b", &["host", "device"]),
    ])
    .await;
    let plan = PromPlanner::stmt_to_plan(
        table_provider,
        &build_eval_stmt(query),
        &build_query_engine_state(),
    )
    .await
    .unwrap();
    plan.display_indent().to_string()
}

/// [`build_test_table_provider_with_distinct_tags`] plus a `status` string column: a value
/// field that is neither a primary key nor a value column of the metric, so
/// `count by(status) (...)` still reports it among the aggregation's tag columns.
async fn build_test_table_provider_with_string_field(
    table_tags: &[(&str, &[&str])],
) -> DfTableSourceProvider {
    let catalog_list = MemoryCatalogManager::with_default_setup();
    for (table_name, tags) in table_tags {
        let mut columns = tags
            .iter()
            .map(|tag| {
                ColumnSchema::new(
                    (*tag).to_string(),
                    ConcreteDataType::string_datatype(),
                    false,
                )
            })
            .collect::<Vec<_>>();
        columns.push(
            ColumnSchema::new(
                greptime_timestamp().to_string(),
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true),
        );
        columns.push(ColumnSchema::new(
            greptime_value().to_string(),
            ConcreteDataType::float64_datatype(),
            true,
        ));
        columns.push(ColumnSchema::new(
            "status".to_string(),
            ConcreteDataType::string_datatype(),
            true,
        ));
        let table_meta = TableMetaBuilder::empty()
            .schema(Arc::new(Schema::new(columns)))
            .primary_key_indices((0..tags.len()).collect())
            .next_column_id(1024)
            .build()
            .unwrap();
        let table_info = TableInfoBuilder::default()
            .name((*table_name).to_string())
            .meta(table_meta)
            .build()
            .unwrap();

        assert!(
            catalog_list
                .register_table_sync(RegisterTableRequest {
                    catalog: DEFAULT_CATALOG_NAME.to_string(),
                    schema: DEFAULT_SCHEMA_NAME.to_string(),
                    table_name: (*table_name).to_string(),
                    table_id: 1024,
                    table: EmptyTable::from_table_info(&table_info),
                })
                .is_ok()
        );
    }

    DfTableSourceProvider::new(
        catalog_list,
        false,
        QueryContext::arc(),
        DummyDecoder::arc(),
        false,
    )
}

async fn build_matching_filter_plan_with_string_field(query: &str) -> String {
    let table_provider = build_test_table_provider_with_string_field(&[
        ("metric_a", &["host", "device"]),
        ("metric_b", &["host", "device"]),
    ])
    .await;
    let plan = PromPlanner::stmt_to_plan(
        table_provider,
        &build_eval_stmt(query),
        &build_query_engine_state(),
    )
    .await
    .unwrap();
    plan.display_indent().to_string()
}

#[tokio::test]
async fn binary_matching_label_filter_reaches_both_operands() {
    for query in [
        r#"metric_a / metric_b{host="foo"}"#,
        r#"metric_a / on(host, device) metric_b{host="foo"}"#,
        r#"count_over_time(metric_a[1m]) / on(host) count_over_time(metric_b{host="foo"}[1m])"#,
        r#"metric_a / ignoring(device) metric_b{host="foo"}"#,
        r#"sum by(host) (metric_a) / on(host) sum by(host) (metric_b{host="foo"})"#,
        r#"metric_a / on(host) avg without(device) (metric_b{host="foo"})"#,
    ] {
        let plan = build_matching_filter_plan(query).await;
        assert_eq!(
            plan.matches(r#"host = Utf8("foo")"#).count(),
            2,
            "{query}\n{plan}"
        );
    }
}

#[tokio::test]
async fn binary_matching_label_filter_reaches_scalar_ranking_and_grouped_operands() {
    for query in [
        r#"(8 * metric_a{host="foo"}) / on(host) metric_b"#,
        r#"topk(1, metric_a{host="foo"}) / on(host, device) metric_b"#,
        r#"(8 * metric_a{host="foo"}) / on(host) group_left topk by(host)(1, max by(host)(metric_b))"#,
    ] {
        let plan = build_matching_filter_plan(query).await;
        assert_eq!(
            plan.matches(r#"host = Utf8("foo")"#).count(),
            2,
            "{query}\n{plan}"
        );
    }
    // A global ranking one-side must see every host, so the matcher stays put.
    let query = r#"metric_a{host="foo"} / on(host) group_left topk(1, max by(host)(metric_b))"#;
    let plan = build_matching_filter_plan(query).await;
    assert_eq!(
        plan.matches(r#"host = Utf8("foo")"#).count(),
        1,
        "{query}\n{plan}"
    );
}

#[tokio::test]
async fn native_grouped_join_copies_regex_only_to_string_tag_scan() {
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};

    let query = r#"a{host=~"[12][0-9]"} / on (host) group_left max by (host) (b)"#;
    let tables: &[(&str, &[&str], &str, &str)] = &[
        ("a", &["host"], "timestamp", "field_0"),
        ("b", &["host"], "timestamp", "field_0"),
    ];
    for (right_type, expected_right_regexes) in [
        (ConcreteDataType::string_datatype(), 1),
        (ConcreteDataType::int64_datatype(), 0),
    ] {
        let provider = native_tables_provider_with_tag_types(tables, |table, _| {
            if table == "b" {
                right_type.clone()
            } else {
                ConcreteDataType::string_datatype()
            }
        });
        let plan = build_native_fused_plan_with_provider(query, true, provider).await;
        assert!(has_pair_node(&plan), "{right_type:?}: {plan}");

        let mut scans = Vec::new();
        plan.apply(|node| {
            if let LogicalPlan::TableScan(scan) = node {
                let regexes = scan
                    .filters
                    .iter()
                    .filter(|filter| {
                        matches!(
                            filter,
                            DfExpr::BinaryExpr(binary)
                                if binary.op == Operator::RegexMatch
                                    && binary.left.as_ref() == &col("host")
                        )
                    })
                    .count();
                scans.push((scan.table_name.table().to_string(), regexes));
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        scans.sort();
        assert_eq!(
            scans,
            [
                ("a".to_string(), 1),
                ("b".to_string(), expected_right_regexes)
            ],
            "{right_type:?}: {}",
            plan.display_indent()
        );
    }
}

#[tokio::test]
async fn binary_matching_label_filter_skips_selecting_aggregations() {
    // `topk` ranks its input, so filtering before it changes the candidate set.
    let query = r#"topk(1, metric_a) / on(host, device) metric_b{host="foo"}"#;
    let plan = build_matching_filter_plan(query).await;
    assert_eq!(plan.matches("foo").count(), 1, "{query}\n{plan}");
}

#[tokio::test]
async fn binary_value_field_matcher_stays_on_its_own_operand() {
    let value = greptime_value();
    for query in [
        format!(r#"metric_a / metric_b{{{value}="2"}}"#),
        format!(r#"metric_a / on(host, device, {value}) metric_b{{{value}="2"}}"#),
    ] {
        let plan = build_matching_filter_plan(&query).await;
        assert_eq!(plan.matches(r#"Utf8("2")"#).count(), 1, "{query}\n{plan}");
    }
}

#[tokio::test]
async fn binary_value_field_matcher_is_not_copied_across_aggregations() {
    // `status` varies between the samples of one series, so filtering the other operand by it
    // would drop the newest sample before sample selection (#9242).
    for query in [
        r#"count by(status) (metric_a) / on(status) count by(status) (metric_b{status="ready"})"#,
        r#"(8 * count by(status)(metric_a{__field__="status"})) / on(status) topk by(status)(1, count by(status)(metric_b{__field__="status",status="ready"}))"#,
        r#"count by(status)(metric_a{__field__="status"}) / on(status) group_left topk by(status)(1, count by(status)(metric_b{__field__="status",status="ready"}))"#,
    ] {
        let plan = build_matching_filter_plan_with_string_field(query).await;
        assert_eq!(
            plan.matches(r#"Utf8("ready")"#).count(),
            1,
            "{query}\n{plan}"
        );
    }
}

#[tokio::test]
async fn binary_matching_label_filter_reaches_aggregations_grouping_by_tags() {
    // `count`, not `sum`: the string value field is not summable.
    let query = r#"count by(host) (metric_a) / on(host) count by(host) (metric_b{host="foo"})"#;
    let plan = build_matching_filter_plan_with_string_field(query).await;
    assert_eq!(plan.matches(r#"Utf8("foo")"#).count(), 2, "{query}\n{plan}");
}

#[tokio::test]
async fn binary_matching_label_filter_skips_unproven_expressions() {
    for query in [
        r#"metric_a > on(host, device) metric_b{host="foo"}"#,
        r#"metric_a / on(host) group_left metric_b{host="foo"}"#,
        r#"metric_a / on(host) label_replace(metric_b{host="foo"},"extra","e","host",".*")"#,
        r#"metric_a / on(device) metric_b{host="foo"}"#,
    ] {
        let plan = build_matching_filter_plan(query).await;
        assert_eq!(plan.matches("foo").count(), 1, "{query}\n{plan}");
    }
}

#[tokio::test]
async fn test_or_context_uses_left_qualified_output() {
    let case = r#"(normal_metric or other_metric) + 1"#;
    let eval_stmt = build_eval_stmt(case);
    let state = build_query_engine_state();
    let plan =
        PromPlanner::stmt_to_plan(build_or_context_table_provider().await, &eval_stmt, &state)
            .await
            .unwrap();
    assert!(
        plan.schema()
            .fields()
            .iter()
            .any(|field| field.data_type() == &ArrowDataType::Float64),
        "{plan:?}"
    );
    let (_optimized, _physical) = optimize_and_create_physical_plan(&state, plan).await;
}

#[tokio::test]
async fn test_or_context_uses_left_qualified_empty_histogram_output() {
    let case = r#"(abs(histogram_quantile(0.99, non_hist_metric)) or normal_metric) + 1"#;
    let eval_stmt = build_eval_stmt(case);
    let plan = PromPlanner::stmt_to_plan(
        build_or_context_table_provider().await,
        &eval_stmt,
        &build_query_engine_state(),
    )
    .await
    .unwrap();
    assert!(
        plan.schema()
            .fields()
            .iter()
            .any(|field| field.data_type() == &ArrowDataType::Float64),
        "{plan:?}"
    );
}

#[tokio::test]
async fn test_direct_or_preserves_float_and_native_histogram_samples() {
    for histogram_on_left in [false, true] {
        let (planner, plan) = mixed_direct_or(histogram_on_left).await;

        let float_field = &planner.ctx.field_columns[0];
        let histogram_field = &planner.ctx.field_columns[1];
        assert!(float_field.starts_with(OR_FLOAT_FIELD_PREFIX));
        assert!(histogram_field.starts_with(OR_HISTOGRAM_FIELD_PREFIX));
        assert_eq!(
            plan.schema()
                .field_with_name(None, float_field)
                .unwrap()
                .data_type(),
            &ArrowDataType::Float64
        );
        assert_eq!(
            plan.schema()
                .field_with_name(None, histogram_field)
                .unwrap()
                .data_type(),
            &native_histogram_value_type().as_arrow_type()
        );

        let (optimized, batches) = execute(plan, &build_query_engine_state()).await;
        assert_no_internal_or_keys(optimized.schema());
        let mut sample_kinds = batches
            .iter()
            .flat_map(|batch| {
                let values = batch.column_by_name(float_field).unwrap();
                let histograms = batch.column_by_name(histogram_field).unwrap();
                (0..batch.num_rows()).map(|row| (values.is_valid(row), histograms.is_valid(row)))
            })
            .collect::<Vec<_>>();
        sample_kinds.sort_unstable();
        assert_eq!(sample_kinds, vec![(false, true), (true, false)]);
    }
}

#[tokio::test]
async fn malformed_classic_bucket_does_not_drop_native_histogram() {
    let state = build_query_engine_state();
    let collector = PromqlAnnotationCollector::default();
    let plan = PromPlanner::stmt_to_plan_with_annotations(
        operator_table_provider(),
        &operator_eval_stmt("histogram_quantile(0.5, bad_classic or bad_native)"),
        &state,
        Some(collector.clone()),
        false,
    )
    .await
    .unwrap();
    let value_field = plan
        .schema()
        .fields()
        .iter()
        .find(|field| field.data_type() == &ArrowDataType::Float64)
        .unwrap()
        .name()
        .clone();

    let (_, batches) = execute(plan, &state).await;
    assert_eq!(batch_rows(&batches), 1);
    assert_eq!(values(&batches, &value_field), vec![0.0]);
    let mut warnings = vec![];
    let mut infos = vec![];
    collector.append_to(&mut warnings, &mut infos);
    assert!(warnings.is_empty());
    assert!(infos.is_empty());
}

#[tokio::test]
async fn test_mixed_binary_operator_aligns_both_alternative_inputs() {
    let state = build_query_engine_state();
    let plan = PromPlanner::stmt_to_plan(
        operator_table_provider(),
        &operator_eval_stmt("(lf or on(tag) lh) * on(tag) (rf or on(tag) rh)"),
        &state,
    )
    .await
    .unwrap();
    let plan_text = plan.display_indent_schema().to_string();
    assert!(
        plan_text.contains("prom_native_histogram_mul_scalar"),
        "{plan_text}"
    );
    assert!(
        plan_text.contains("prom_native_histogram_scalar_mul"),
        "{plan_text}"
    );
    let float_field = plan
        .schema()
        .fields()
        .iter()
        .find(|field| field.name().starts_with(OR_FLOAT_FIELD_PREFIX))
        .unwrap()
        .name()
        .clone();
    let histogram_field = plan
        .schema()
        .fields()
        .iter()
        .find(|field| field.name().starts_with(OR_HISTOGRAM_FIELD_PREFIX))
        .unwrap()
        .name()
        .clone();

    let (_, batches) = execute(plan, &state).await;
    assert_eq!(batch_rows(&batches), 2);
    assert!(values(&batches, &float_field).is_empty());
    let mut sums = histograms(&batches, &histogram_field)
        .into_iter()
        .map(|histogram| histogram.sum)
        .collect::<Vec<_>>();
    sums.sort_by(f64::total_cmp);
    assert_eq!(sums, vec![2.0, 3.0]);
}

#[tokio::test]
async fn test_mixed_binary_operator_reports_only_dropped_samples() {
    for (query, expected_rows, expected_infos) in [
        ("(lf or on(tag) lh) + on(tag) (rf or on(tag) rh)", 0, 1),
        ("(lf or on(tag) lh) + on(tag) (lf or on(tag) lh)", 2, 0),
        ("(lf or on(tag) lh) % on(tag) lh", 0, 1),
    ] {
        let state = build_query_engine_state();
        let annotations = PromqlAnnotationCollector::default();
        let plan = PromPlanner::stmt_to_plan_with_annotations(
            operator_table_provider(),
            &operator_eval_stmt(query),
            &state,
            Some(annotations.clone()),
            false,
        )
        .await
        .unwrap();

        let (_, batches) = execute(plan, &state).await;
        assert_eq!(batch_rows(&batches), expected_rows, "{query}");
        let mut warnings = vec![];
        let mut infos = vec![];
        annotations.append_to(&mut warnings, &mut infos);
        assert!(warnings.is_empty(), "{query}: {warnings:?}");
        assert_eq!(infos.len(), expected_infos, "{query}: {infos:?}");
    }
}

#[tokio::test]
async fn test_histogram_only_min_drops_empty_aggregate_group() {
    // `min` over native-histogram-only input drops every sample in the group, so the
    // NULL-valued aggregate row must be filtered out. Otherwise an outer expression
    // like `group()` resurrects the group Prometheus considers unseen.
    let state = build_query_engine_state();
    for query in ["min(lh)", "group(min(lh))"] {
        let plan = PromPlanner::stmt_to_plan(
            operator_table_provider(),
            &operator_eval_stmt(query),
            &state,
        )
        .await
        .unwrap();
        let (_, batches) = execute(plan, &state).await;
        assert_eq!(batch_rows(&batches), 0, "{query}");
    }
}

#[tokio::test]
async fn test_mixed_min_drops_histogram_only_group() {
    // With alternative float/histogram fields, `min by (tag)` keeps float-only groups
    // (tag=a from `lf`) and drops histogram-only groups (tag=b from `lh`) instead of
    // emitting a NULL-valued row for them.
    let state = build_query_engine_state();
    let plan = PromPlanner::stmt_to_plan(
        operator_table_provider(),
        &operator_eval_stmt("min by (tag) (lf or on(tag) lh)"),
        &state,
    )
    .await
    .unwrap();
    let float_field = plan
        .schema()
        .fields()
        .iter()
        .find(|field| field.data_type() == &ArrowDataType::Float64)
        .unwrap()
        .name()
        .clone();
    let (_, batches) = execute(plan, &state).await;
    assert_eq!(batch_rows(&batches), 1);
    assert_eq!(values(&batches, &float_field), vec![2.0]);
}

#[tokio::test]
async fn test_mixed_or_can_feed_another_or() {
    let state = build_query_engine_state();
    let plan = PromPlanner::stmt_to_plan(
        operator_table_provider(),
        &operator_eval_stmt("lf or on(tag) lh or on(tag) fallback"),
        &state,
    )
    .await
    .unwrap();
    let float_field = plan
        .schema()
        .fields()
        .iter()
        .find(|field| field.name().starts_with(OR_FLOAT_FIELD_PREFIX))
        .unwrap()
        .name()
        .clone();
    let histogram_field = plan
        .schema()
        .fields()
        .iter()
        .find(|field| field.name().starts_with(OR_HISTOGRAM_FIELD_PREFIX))
        .unwrap()
        .name()
        .clone();

    let (_, batches) = execute(plan, &state).await;
    assert_eq!(batch_rows(&batches), 3);
    let mut float_values = values(&batches, &float_field);
    float_values.sort_by(f64::total_cmp);
    assert_eq!(float_values, vec![2.0, 7.0]);
    assert_eq!(histograms(&batches, &histogram_field).len(), 1);
}

#[tokio::test]
async fn test_mixed_fields_align_with_single_float_vector() {
    let (planner, mixed) = mixed_direct_or(false).await;
    let scale = tagged_source(
        "scale",
        false,
        ("k", Some("float")),
        DirectOrValue::Float64(2.0),
    );
    let scale = scan(&scale);
    let scale_fields = vec!["v".to_string()];
    let PromExpr::Binary(binary) = parser::parse("lhs * rhs").unwrap() else {
        unreachable!()
    };

    let (groups, invalid_pairs) = PromPlanner::align_binary_field_columns(
        mixed.schema(),
        scale.schema(),
        &planner.ctx.field_columns,
        &scale_fields,
        binary.op,
        false,
        false,
    );
    assert!(invalid_pairs.is_empty());
    assert_eq!(
        groups
            .iter()
            .map(|(output, _)| output.clone())
            .collect::<Vec<_>>(),
        planner.ctx.field_columns
    );
    assert_eq!(groups.len(), 2);
    assert!(
        groups
            .iter()
            .flat_map(|(_, pairs)| pairs)
            .all(|(_, right)| *right == &scale_fields[0])
    );

    let (groups, invalid_pairs) = PromPlanner::align_binary_field_columns(
        scale.schema(),
        mixed.schema(),
        &scale_fields,
        &planner.ctx.field_columns,
        binary.op,
        false,
        false,
    );
    assert!(invalid_pairs.is_empty());
    assert_eq!(
        groups
            .iter()
            .map(|(output, _)| output.clone())
            .collect::<Vec<_>>(),
        planner.ctx.field_columns
    );
    assert_eq!(groups.len(), 2);
    assert!(
        groups
            .iter()
            .flat_map(|(_, pairs)| pairs)
            .all(|(left, _)| *left == &scale_fields[0])
    );
}

#[tokio::test]
async fn test_non_bool_comparison_filters_mixed_sample_lanes() {
    let (planner, input) = mixed_direct_or(false).await;
    let input_schema = input.schema().clone();
    let plan = planner
        .filter_on_field_column(input, |field| {
            if PromPlanner::field_column_is_native_histogram(&input_schema, field) {
                Ok(lit(false))
            } else {
                Ok(col(field).gt(lit(0.0)))
            }
        })
        .unwrap();
    let float_field = planner.ctx.field_columns[0].clone();

    let (_, batches) = execute(plan, &build_query_engine_state()).await;
    assert_eq!(values(&batches, &float_field), vec![1.25]);
    assert_eq!(batch_rows(&batches), 1);
}

#[tokio::test]
async fn test_and_unless_match_full_label_sets_and_preserve_left_samples() {
    async fn evaluate(
        expression: &str,
        left: DirectOrSource,
        right: DirectOrSource,
    ) -> Vec<(Option<String>, Option<String>, f64)> {
        let PromExpr::Binary(binary) = parser::parse(expression).unwrap() else {
            unreachable!()
        };
        let mut planner = build_set_operator_test_planner().await;
        let left_context = direct_or_context(
            "lhs",
            &left.tags.iter().map(|(name, _)| *name).collect::<Vec<_>>(),
            "v",
        );
        let right_context = direct_or_context(
            "rhs",
            &right.tags.iter().map(|(name, _)| *name).collect::<Vec<_>>(),
            "v",
        );
        let plan = planner
            .set_op_on_non_field_columns(
                scan(&left),
                scan(&right),
                left_context,
                right_context,
                binary.op,
                &binary.modifier,
            )
            .unwrap();
        let (_, batches) = execute(plan, &build_query_engine_state()).await;
        batches
            .iter()
            .flat_map(|batch| {
                let jobs = batch
                    .column_by_name("job")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let keys = batch
                    .column_by_name("k")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let samples = batch
                    .column_by_name("v")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                (0..batch.num_rows()).map(|row| {
                    (
                        (!jobs.is_null(row)).then(|| jobs.value(row).to_string()),
                        (!keys.is_null(row)).then(|| keys.value(row).to_string()),
                        samples.value(row),
                    )
                })
            })
            .collect()
    }

    let left = tagged_source(
        "lhs",
        false,
        ("k", Some("left")),
        DirectOrValue::Float64(10.0),
    );
    let absent = tagged_source(
        "rhs",
        true,
        ("k", Some("right")),
        DirectOrValue::Float64(1.0),
    );
    assert_eq!(
        evaluate("lhs and rhs", left, absent).await,
        Vec::<(Option<String>, Option<String>, f64)>::new()
    );

    // An empty LHS remains empty regardless of a populated RHS.
    let absent = tagged_source(
        "lhs",
        true,
        ("k", Some("left")),
        DirectOrValue::Float64(10.0),
    );
    let right = tagged_source(
        "rhs",
        false,
        ("k", Some("left")),
        DirectOrValue::Float64(1.0),
    );
    assert_eq!(
        evaluate("lhs unless rhs", absent, right).await,
        Vec::<(Option<String>, Option<String>, f64)>::new()
    );

    let left = tagged_source(
        "lhs",
        false,
        ("k", Some("left")),
        DirectOrValue::Float64(10.0),
    );
    let absent = tagged_source(
        "rhs",
        true,
        ("k", Some("right")),
        DirectOrValue::Float64(1.0),
    );
    assert_eq!(
        evaluate("lhs unless rhs", left, absent).await,
        vec![(Some("job".to_string()), Some("left".to_string()), 10.0)]
    );

    let left = tagged_source(
        "lhs",
        false,
        ("k", Some("left")),
        DirectOrValue::Float64(10.0),
    );
    let empty_window = tagged_source(
        "rhs",
        true,
        ("k", Some("left")),
        DirectOrValue::Float64(1.0),
    );
    assert_eq!(
        evaluate("lhs and rhs", left, empty_window).await,
        Vec::<(Option<String>, Option<String>, f64)>::new()
    );

    // With unequal source schemas, default matching treats the absent RHS k label as empty.
    let left = tagged_source(
        "lhs",
        false,
        ("k", Some("left")),
        DirectOrValue::Float64(10.0),
    );
    let right = source(
        "rhs",
        false,
        1,
        vec![("job", Some("job"))],
        DirectOrValue::Float64(1.0),
    );
    assert_eq!(
        evaluate("lhs and rhs", left, right).await,
        Vec::<(Option<String>, Option<String>, f64)>::new()
    );

    let left = tagged_source(
        "lhs",
        false,
        ("k", Some("left")),
        DirectOrValue::Float64(10.0),
    );
    let right = source(
        "rhs",
        false,
        1,
        vec![("job", Some("job"))],
        DirectOrValue::Float64(1.0),
    );
    assert_eq!(
        evaluate("lhs unless rhs", left, right).await,
        vec![(Some("job".to_string()), Some("left".to_string()), 10.0)]
    );

    // on(job) ignores k and accepts a key absent from one operand; ignoring(k) retains job.
    let left = tagged_source(
        "lhs",
        false,
        ("k", Some("left")),
        DirectOrValue::Float64(10.0),
    );
    let right = tagged_source(
        "rhs",
        false,
        ("k", Some("right")),
        DirectOrValue::Float64(1.0),
    );
    assert_eq!(
        evaluate("lhs and on(job) rhs", left, right).await,
        vec![(Some("job".to_string()), Some("left".to_string()), 10.0)]
    );

    let left = tagged_source(
        "lhs",
        false,
        ("k", Some("left")),
        DirectOrValue::Float64(10.0),
    );
    let right = source(
        "rhs",
        false,
        1,
        vec![("job", Some("job"))],
        DirectOrValue::Float64(1.0),
    );
    assert_eq!(
        evaluate("lhs unless on(k) rhs", left, right).await,
        vec![(Some("job".to_string()), Some("left".to_string()), 10.0)]
    );

    let left = tagged_source(
        "lhs",
        false,
        ("k", Some("left")),
        DirectOrValue::Float64(10.0),
    );
    let right = tagged_source(
        "rhs",
        false,
        ("k", Some("right")),
        DirectOrValue::Float64(1.0),
    );
    assert_eq!(
        evaluate("lhs unless ignoring(k) rhs", left, right).await,
        Vec::<(Option<String>, Option<String>, f64)>::new()
    );

    // Internal match-key names skip user labels without retrying a colliding name forever.
    let left = source(
        "lhs",
        false,
        1,
        vec![
            ("job", Some("job")),
            ("k", Some("left")),
            ("__promql_set_match_0", Some("x")),
        ],
        DirectOrValue::Float64(10.0),
    );
    let right = source(
        "rhs",
        false,
        1,
        vec![
            ("job", Some("job")),
            ("k", Some("left")),
            ("__promql_set_match_0", Some("x")),
        ],
        DirectOrValue::Float64(1.0),
    );
    assert_eq!(
        evaluate("lhs and rhs", left, right).await,
        vec![(Some("job".to_string()), Some("left".to_string()), 10.0)]
    );

    // Null and empty-string label values normalize to the same PromQL match key.
    let left = tagged_source("lhs", false, ("k", None), DirectOrValue::Float64(10.0));
    let right = tagged_source("rhs", false, ("k", Some("")), DirectOrValue::Float64(1.0));
    assert_eq!(
        evaluate("lhs and on(k) rhs", left, right).await,
        vec![(Some("job".to_string()), None, 10.0)]
    );
}

#[tokio::test]
async fn test_set_operator_numeric_and_incompatible_label_types() {
    async fn plan(
        expression: &str,
        left_key_type: ArrowDataType,
        right_key_type: ArrowDataType,
        left_key: Option<i64>,
        right_key: Option<i64>,
    ) -> std::result::Result<LogicalPlan, String> {
        let make_source = |name: &str, key_type: ArrowDataType, key_value: Option<i64>| {
            let schema = Arc::new(ArrowSchema::new(vec![
                Field::new(
                    "ts",
                    ArrowDataType::Timestamp(ArrowTimeUnit::Millisecond, None),
                    false,
                ),
                Field::new("n", key_type.clone(), true),
                Field::new("v", ArrowDataType::Float64, true),
            ]));
            let key: ArrayRef = match key_type {
                ArrowDataType::Int32 => {
                    Arc::new(Int32Array::from(vec![key_value.map(|value| value as i32)]))
                }
                ArrowDataType::Int64 => Arc::new(Int64Array::from(vec![key_value])),
                ArrowDataType::Utf8 => Arc::new(StringArray::from(vec![
                    key_value.map(|value| value.to_string()),
                ])),
                ArrowDataType::Boolean => {
                    Arc::new(BooleanArray::from(vec![key_value.map(|value| value != 0)]))
                }
                _ => unreachable!(),
            };
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(TimestampMillisecondArray::from(vec![1])) as ArrayRef,
                    key,
                    Arc::new(Float64Array::from(vec![10.0])) as ArrayRef,
                ],
            )
            .unwrap();
            let provider = Arc::new(MemTable::try_new(schema, vec![vec![batch]]).unwrap());
            LogicalPlanBuilder::scan(name, provider_as_source(provider), None)
                .unwrap()
                .build()
                .unwrap()
        };
        let left = make_source("lhs", left_key_type, left_key);
        let right = make_source("rhs", right_key_type, right_key);
        let PromExpr::Binary(binary) = parser::parse(expression).unwrap() else {
            unreachable!()
        };
        let mut planner = build_set_operator_test_planner().await;
        planner
            .set_op_on_non_field_columns(
                left,
                right,
                direct_or_context("lhs", &["n"], "v"),
                direct_or_context("rhs", &["n"], "v"),
                binary.op,
                &binary.modifier,
            )
            .map_err(|error| error.to_string())
    }

    for (left_key_type, right_key_type) in [
        (ArrowDataType::Int64, ArrowDataType::Int64),
        (ArrowDataType::Int32, ArrowDataType::Int64),
    ] {
        for expression in ["lhs and on(n) rhs", "lhs unless on(n) rhs"] {
            for (left_key, right_key, expected_values) in [
                (
                    Some(7),
                    Some(7),
                    if expression.contains("unless") {
                        vec![]
                    } else {
                        vec![10.0]
                    },
                ),
                (
                    Some(7),
                    Some(8),
                    if expression.contains("unless") {
                        vec![10.0]
                    } else {
                        vec![]
                    },
                ),
                (
                    Some(7),
                    None,
                    if expression.contains("unless") {
                        vec![10.0]
                    } else {
                        vec![]
                    },
                ),
                (
                    None,
                    None,
                    if expression.contains("unless") {
                        vec![]
                    } else {
                        vec![10.0]
                    },
                ),
                (
                    None,
                    Some(7),
                    if expression.contains("unless") {
                        vec![10.0]
                    } else {
                        vec![]
                    },
                ),
            ] {
                let plan = plan(
                    expression,
                    left_key_type.clone(),
                    right_key_type.clone(),
                    left_key,
                    right_key,
                )
                .await
                .unwrap();
                let (_, batches) = execute(plan, &build_query_engine_state()).await;
                assert_eq!(
                    values(&batches, "v"),
                    expected_values,
                    "{expression}, {left_key_type:?}, {right_key_type:?}, {left_key:?}, {right_key:?}"
                );
            }
        }
    }

    // The LHS keeps its own label column type and values; DataFusion's join
    // analyzer coerces the two sides' join keys (Int32/Int64) instead of the
    // planner reconciling them or widening the visible LHS column.
    let coerced = plan(
        "lhs unless on(n) rhs",
        ArrowDataType::Int32,
        ArrowDataType::Int64,
        Some(7),
        Some(8),
    )
    .await
    .unwrap();
    assert_eq!(
        coerced
            .schema()
            .field_with_unqualified_name("n")
            .unwrap()
            .data_type(),
        &ArrowDataType::Int32
    );
    let (optimized, batches) = execute(coerced, &build_query_engine_state()).await;
    assert_eq!(
        optimized
            .schema()
            .field_with_unqualified_name("n")
            .unwrap()
            .data_type(),
        &ArrowDataType::Int32
    );
    assert_eq!(
        batches[0].column_by_name("n").unwrap().data_type(),
        &ArrowDataType::Int32
    );
    assert_eq!(values(&batches, "v"), vec![10.0]);

    // DataFusion's join analyzer coerces a string match key to the numeric side,
    // so numeric label strings match as they did before the match keys were aligned.
    let coerced = plan(
        "lhs and on(n) rhs",
        ArrowDataType::Int64,
        ArrowDataType::Utf8,
        Some(7),
        Some(7),
    )
    .await
    .unwrap();
    let (_, batches) = execute(coerced, &build_query_engine_state()).await;
    assert_eq!(values(&batches, "v"), vec![10.0]);

    let coerced = plan(
        "lhs unless on(n) rhs",
        ArrowDataType::Int64,
        ArrowDataType::Utf8,
        Some(7),
        Some(8),
    )
    .await
    .unwrap();
    let (_, batches) = execute(coerced, &build_query_engine_state()).await;
    assert_eq!(values(&batches, "v"), vec![10.0]);

    // Types DataFusion's join coercion cannot compare still fail the plan
    // instead of panicking.
    let uncoercible = plan(
        "lhs and on(n) rhs",
        ArrowDataType::Int64,
        ArrowDataType::Boolean,
        Some(7),
        Some(1),
    )
    .await
    .unwrap();
    let state = build_query_engine_state();
    let context = QueryEngineContext::new(state.session_state(), QueryContext::arc());
    let optimized = state
        .optimize_by_extension_rules(uncoercible, &context)
        .unwrap();
    let error = state
        .session_state()
        .create_physical_plan(&optimized)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("Cannot infer common argument type"),
        "{error}"
    );
}

#[tokio::test]
async fn test_set_operator_distinct_follows_output_projection() {
    fn build_table_plan(name: &'static str, keys: Vec<Option<&'static str>>) -> LogicalPlan {
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new(
                "ts",
                ArrowDataType::Timestamp(ArrowTimeUnit::Millisecond, None),
                false,
            ),
            Field::new("job", ArrowDataType::Utf8, true),
            Field::new("k", ArrowDataType::Utf8, true),
            Field::new("v", ArrowDataType::Float64, true),
        ]));
        let count = keys.len();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(TimestampMillisecondArray::from(vec![1; count])) as ArrayRef,
                Arc::new(StringArray::from(vec![Some("api"); count])) as ArrayRef,
                Arc::new(StringArray::from(keys)) as ArrayRef,
                Arc::new(Float64Array::from(vec![10.0; count])) as ArrayRef,
            ],
        )
        .unwrap();
        let provider = Arc::new(MemTable::try_new(schema, vec![vec![batch]]).unwrap());
        LogicalPlanBuilder::scan(name, provider_as_source(provider), None)
            .unwrap()
            .build()
            .unwrap()
    }

    for (expression, right_keys) in [
        ("lhs and on(k) rhs", vec![Some("")]),
        ("lhs unless on(k) rhs", vec![]),
    ] {
        let left = build_table_plan("lhs", vec![None, None, Some(""), Some("")]);
        let left_schema = left.schema().clone();
        let right = build_table_plan("rhs", right_keys);
        let PromExpr::Binary(binary) = parser::parse(expression).unwrap() else {
            unreachable!()
        };
        let mut planner = build_set_operator_test_planner().await;
        let left_context = direct_or_context("lhs", &["job", "k"], "v");
        let plan = planner
            .set_op_on_non_field_columns(
                left,
                right,
                left_context.clone(),
                direct_or_context("rhs", &["job", "k"], "v"),
                binary.op,
                &binary.modifier,
            )
            .unwrap();
        assert_eq!(plan.schema(), &left_schema);
        assert_eq!(
            planner.ctx.time_index_column,
            left_context.time_index_column
        );
        assert_eq!(planner.ctx.tag_columns, left_context.tag_columns);
        assert_eq!(planner.ctx.field_columns, left_context.field_columns);

        let LogicalPlan::Distinct(Distinct::All(distinct)) = &plan else {
            panic!("expected distinct over the output projection, got {plan:?}");
        };
        assert_eq!(distinct.schema(), &left_schema);
        let LogicalPlan::Projection(output) = distinct.as_ref() else {
            panic!("expected output projection, got {distinct:?}");
        };
        let LogicalPlan::Join(join) = output.input.as_ref() else {
            panic!("expected set-operation join, got {:?}", output.input);
        };
        assert_eq!(
            join.join_type,
            if expression.contains("unless") {
                JoinType::LeftAnti
            } else {
                JoinType::LeftSemi
            }
        );
        let LogicalPlan::Projection(left_projection) = join.left.as_ref() else {
            panic!("expected LHS match-key projection, got {:?}", join.left);
        };
        assert!(matches!(
            left_projection.input.as_ref(),
            LogicalPlan::TableScan(_)
        ));
        let LogicalPlan::Projection(right_projection) = join.right.as_ref() else {
            panic!("expected RHS match-key projection, got {:?}", join.right);
        };
        assert!(matches!(
            right_projection.input.as_ref(),
            LogicalPlan::TableScan(_)
        ));

        let (_, batches) = execute(plan, &build_query_engine_state()).await;
        let keys = batches
            .iter()
            .flat_map(|batch| {
                let keys = batch
                    .column_by_name("k")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                (0..batch.num_rows())
                    .map(|row| (!keys.is_null(row)).then(|| keys.value(row).to_string()))
            })
            .collect::<Vec<_>>();
        let mut keys = keys;
        keys.sort();
        assert_eq!(keys, vec![None, Some(String::new())], "{expression}");
        assert_eq!(values(&batches, "v"), vec![10.0, 10.0]);
        assert!(batches.iter().all(|batch| {
            batch
                .column_by_name("job")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .iter()
                .all(|job| job == Some("api"))
        }));
        let timestamps = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column_by_name("ts")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<TimestampMillisecondArray>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect::<Vec<_>>();
        assert_eq!(timestamps, vec![1, 1]);
    }
}

#[tokio::test]
async fn test_set_operator_distinct_time_index_names() {
    let right_plan = |empty: bool| {
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new(
                "event_ts",
                ArrowDataType::Timestamp(ArrowTimeUnit::Millisecond, None),
                false,
            ),
            Field::new("job", ArrowDataType::Utf8, true),
            Field::new("ts", ArrowDataType::Utf8, true),
            Field::new("v", ArrowDataType::Float64, true),
        ]));
        let partitions = if empty {
            vec![vec![]]
        } else {
            vec![vec![
                RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(TimestampMillisecondArray::from(vec![1])) as ArrayRef,
                        Arc::new(StringArray::from(vec![Some("api")])) as ArrayRef,
                        Arc::new(StringArray::from(vec![Some("worker")])) as ArrayRef,
                        Arc::new(Float64Array::from(vec![1.0])) as ArrayRef,
                    ],
                )
                .unwrap(),
            ]]
        };
        let provider = Arc::new(MemTable::try_new(schema, partitions).unwrap());
        LogicalPlanBuilder::scan("rhs", provider_as_source(provider), None)
            .unwrap()
            .build()
            .unwrap()
    };

    async fn evaluate(expression: &str, right: LogicalPlan) -> (LogicalPlan, Vec<RecordBatch>) {
        let left = source(
            "lhs",
            false,
            1,
            vec![("job", Some("api"))],
            DirectOrValue::Float64(10.0),
        );
        let PromExpr::Binary(binary) = parser::parse(expression).unwrap() else {
            unreachable!()
        };
        let mut right_context = direct_or_context("rhs", &["job", "ts"], "v");
        right_context.time_index_column = Some("event_ts".to_string());
        let mut planner = build_set_operator_test_planner().await;
        let plan = planner
            .set_op_on_non_field_columns(
                scan(&left),
                right,
                direct_or_context("lhs", &["job"], "v"),
                right_context,
                binary.op,
                &binary.modifier,
            )
            .unwrap();
        let (_, batches) = execute(plan.clone(), &build_query_engine_state()).await;
        (plan, batches)
    }

    // The RHS time index keeps its own name while the RHS also carries a `ts`
    // label. Default matching must treat the LHS `ts` as its time index, not as a
    // label, so the missing LHS `ts` label does not match the RHS `ts` label.
    let (plan, batches) = evaluate("lhs unless rhs", right_plan(false)).await;
    assert_eq!(
        plan.schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect::<Vec<_>>(),
        vec!["ts".to_string(), "job".to_string(), "v".to_string()]
    );
    assert_eq!(values(&batches, "v"), vec![10.0]);
    let time = batches[0]
        .column_by_name("ts")
        .unwrap()
        .as_any()
        .downcast_ref::<TimestampMillisecondArray>()
        .unwrap();
    assert_eq!(time.value(0), 1);

    // An empty RHS leaves the LHS untouched.
    let (_, batches) = evaluate("lhs unless rhs", right_plan(true)).await;
    assert_eq!(values(&batches, "v"), vec![10.0]);

    // `on(job)` matches across the differently named time columns, so the sample is dropped.
    let (_, batches) = evaluate("lhs unless on(job) rhs", right_plan(false)).await;
    assert_eq!(values(&batches, "v"), Vec::<f64>::new());
}

#[tokio::test]
async fn test_set_operator_preserves_literal_time_index_names() {
    fn build_table_plan(table_name: &'static str, time_index: &str, left: bool) -> LogicalPlan {
        let mut fields = vec![Field::new(
            time_index,
            ArrowDataType::Timestamp(ArrowTimeUnit::Millisecond, None),
            false,
        )];
        fields.extend([
            Field::new("service.name", ArrowDataType::Utf8, true),
            Field::new("Host", ArrowDataType::Utf8, true),
            Field::new("host", ArrowDataType::Utf8, true),
            Field::new("v.val", ArrowDataType::Float64, true),
        ]);
        let schema = Arc::new(ArrowSchema::new(fields));
        let (times, services, hosts, lowercase_hosts, values) = if left {
            (
                vec![1, 2],
                vec!["api", "api"],
                vec!["H1", "H2"],
                vec!["x", "y"],
                vec![10.0, 20.0],
            )
        } else {
            (vec![1], vec!["api"], vec!["H1"], vec!["x"], vec![100.0])
        };
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(TimestampMillisecondArray::from(times)) as ArrayRef,
                Arc::new(StringArray::from(services)) as ArrayRef,
                Arc::new(StringArray::from(hosts)) as ArrayRef,
                Arc::new(StringArray::from(lowercase_hosts)) as ArrayRef,
                Arc::new(Float64Array::from(values)) as ArrayRef,
            ],
        )
        .unwrap();
        let provider = Arc::new(MemTable::try_new(schema, vec![vec![batch]]).unwrap());
        LogicalPlanBuilder::scan(
            TableReference::bare(table_name),
            provider_as_source(provider),
            None,
        )
        .unwrap()
        .build()
        .unwrap()
    }

    for right_time_index in ["ts.time", "event.ts", "EventTs"] {
        for (expression, expected_values) in
            [("lhs and rhs", vec![10.0]), ("lhs unless rhs", vec![20.0])]
        {
            let left = build_table_plan("otel.m", "ts.time", true);
            let left_schema = left.schema().clone();
            let right = build_table_plan("otel.r", right_time_index, false);
            let PromExpr::Binary(binary) = parser::parse(expression).unwrap() else {
                unreachable!()
            };
            let mut planner = build_set_operator_test_planner().await;
            let mut left_context =
                direct_or_context("otel.m", &["service.name", "Host", "host"], "v.val");
            left_context.time_index_column = Some("ts.time".to_string());
            let mut right_context =
                direct_or_context("otel.r", &["service.name", "Host", "host"], "v.val");
            right_context.time_index_column = Some(right_time_index.to_string());
            let plan = planner
                .set_op_on_non_field_columns(
                    left,
                    right,
                    left_context.clone(),
                    right_context,
                    binary.op,
                    &binary.modifier,
                )
                .unwrap();

            assert_eq!(plan.schema(), &left_schema);
            assert_eq!(
                planner.ctx.time_index_column,
                left_context.time_index_column
            );
            assert_eq!(planner.ctx.tag_columns, left_context.tag_columns);
            assert_eq!(planner.ctx.table_name, left_context.table_name);
            assert_eq!(planner.ctx.field_columns, left_context.field_columns);
            let (_, batches) = execute(plan, &build_query_engine_state()).await;
            let times = batches
                .iter()
                .flat_map(|batch| {
                    batch
                        .column_by_name("ts.time")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<TimestampMillisecondArray>()
                        .unwrap()
                        .values()
                        .iter()
                        .copied()
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>();
            assert_eq!(
                times,
                if expression.contains("unless") {
                    vec![2]
                } else {
                    vec![1]
                }
            );
            assert!(batches.iter().all(|batch| {
                batch
                    .column_by_name("service.name")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .iter()
                    .all(|service| service == Some("api"))
            }));
            assert_eq!(
                values(&batches, "v.val"),
                expected_values,
                "{expression}, {right_time_index}"
            );
            let tags = batches
                .iter()
                .flat_map(|batch| {
                    let hosts = batch
                        .column_by_name("Host")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap();
                    let lowercase_hosts = batch
                        .column_by_name("host")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap();
                    (0..batch.num_rows()).map(|row| {
                        (
                            hosts.value(row).to_string(),
                            lowercase_hosts.value(row).to_string(),
                        )
                    })
                })
                .collect::<Vec<_>>();
            assert_eq!(
                tags,
                if expression.contains("unless") {
                    vec![("H2".to_string(), "y".to_string())]
                } else {
                    vec![("H1".to_string(), "x".to_string())]
                }
            );
        }
    }
}

#[tokio::test]
async fn test_mixed_left_and_unless_preserve_sample_lanes() {
    for (expression, expected_sample_kind) in [
        ("lhs and on(k) mask", (false, true)),
        ("lhs unless on(k) mask", (true, false)),
    ] {
        let (mut planner, left) = mixed_direct_or(false).await;
        let left_context = planner.ctx.clone();
        let float_field = left_context.field_columns[0].clone();
        let histogram_field = left_context.field_columns[1].clone();
        let mask = tagged_source(
            "mask",
            false,
            ("k", Some("histogram")),
            DirectOrValue::Float64(1.0),
        );
        let PromExpr::Binary(binary) = parser::parse(expression).unwrap() else {
            unreachable!()
        };
        let plan = planner
            .set_op_on_non_field_columns(
                left,
                scan(&mask),
                left_context,
                direct_or_context("mask", &["job", "k"], "v"),
                binary.op,
                &binary.modifier,
            )
            .unwrap();

        let (_, batches) = execute(plan, &build_query_engine_state()).await;
        let sample_kinds = batches
            .iter()
            .flat_map(|batch| {
                let floats = batch.column_by_name(&float_field).unwrap();
                let histograms = batch.column_by_name(&histogram_field).unwrap();
                (0..batch.num_rows()).map(|row| (floats.is_valid(row), histograms.is_valid(row)))
            })
            .collect::<Vec<_>>();
        assert_eq!(sample_kinds, vec![expected_sample_kind], "{expression}");
    }
}

#[tokio::test]
async fn test_mixed_fields_arithmetic_broadcasts_computed_scalar() {
    let plan = PromPlanner::stmt_to_plan(
        build_test_mixed_native_histogram_table_provider("some_metric").await,
        &build_eval_stmt("some_metric * scalar(vector(2))"),
        &build_query_engine_state(),
    )
    .await
    .unwrap();
    let schema = plan.schema();
    assert_eq!(
        schema
            .field_with_unqualified_name(greptime_value())
            .unwrap()
            .data_type(),
        &ArrowDataType::Float64
    );
    assert_eq!(
        schema
            .field_with_unqualified_name(greptime_native_histogram())
            .unwrap()
            .data_type(),
        &native_histogram_value_type().as_arrow_type()
    );
    assert!(
        plan.display_indent_schema()
            .to_string()
            .contains("prom_native_histogram_mul_scalar"),
        "{plan:?}"
    );
}

#[tokio::test]
async fn test_unsupported_histogram_binary_does_not_block_or_fallback() {
    let state = build_query_engine_state();
    let plan = PromPlanner::stmt_to_plan(
        operator_table_provider(),
        &operator_eval_stmt("((lf or on(tag) lh) % 2) or on(tag) lh"),
        &state,
    )
    .await
    .unwrap();
    let float_field = plan
        .schema()
        .fields()
        .iter()
        .find(|field| field.data_type() == &ArrowDataType::Float64)
        .unwrap()
        .name()
        .clone();
    let histogram_field = plan
        .schema()
        .fields()
        .iter()
        .find(|field| field.data_type() == &native_histogram_value_type().as_arrow_type())
        .unwrap()
        .name()
        .clone();

    let (_, batches) = execute(plan, &state).await;
    assert_eq!(values(&batches, &float_field), vec![0.0]);
    assert_eq!(histograms(&batches, &histogram_field).len(), 1);
}

#[tokio::test]
async fn test_unary_negates_mixed_float_and_native_histogram_samples() {
    for histogram_on_left in [false, true] {
        let (mut planner, input) = mixed_direct_or(histogram_on_left).await;
        let plan = planner.negate_field_columns(input).unwrap();
        assert!(PromPlanner::field_columns_are_alternative_samples(
            plan.schema(),
            &planner.ctx.field_columns
        ));
        let float_field = planner
            .ctx
            .field_columns
            .iter()
            .find(|field| field.starts_with(OR_FLOAT_FIELD_PREFIX))
            .unwrap();
        let histogram_field = planner
            .ctx
            .field_columns
            .iter()
            .find(|field| field.starts_with(OR_HISTOGRAM_FIELD_PREFIX))
            .unwrap();

        let (_, batches) = execute(plan, &build_query_engine_state()).await;
        assert_eq!(values(&batches, float_field), vec![-1.25]);
        let histogram = batches
            .iter()
            .find_map(|batch| {
                let values = batch
                    .column_by_name(histogram_field)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::StructArray>()
                    .unwrap();
                (0..values.len()).find_map(|row| {
                    common_query::native_histogram::read_histogram(values, row).unwrap()
                })
            })
            .unwrap();
        assert_eq!(histogram.count, -1.0);
        assert_eq!(histogram.sum, -1.0);
        assert_eq!(histogram.reset_hint, CounterResetHint::Gauge);
    }
}

#[tokio::test]
async fn test_native_histogram_sum_and_avg_execute_real_batches() {
    for op_name in ["sum", "avg"] {
        for incompatible in [false, true] {
            let mut second = direct_or_histogram();
            if incompatible {
                second.schema = CUSTOM_BUCKETS_SCHEMA;
                second.custom_values = vec![1.0];
            }
            let collector = PromqlAnnotationCollector::default();
            let (mut planner, input) =
                mixed_aggregate_input(vec![direct_or_histogram(), second]).await;
            planner.promql_annotations = Some(collector.clone());
            let histogram_column = planner.ctx.field_columns[1].clone();
            planner.ctx.field_columns = vec![histogram_column.clone()];
            let input = LogicalPlanBuilder::from(input)
                .project([col("ts"), col(&histogram_column)])
                .unwrap()
                .build()
                .unwrap();
            let PromExpr::Aggregate(AggregateExpr { op, param, .. }) =
                parser::parse(&format!("{op_name}(mixed)")).unwrap()
            else {
                unreachable!()
            };
            let (aggregate_exprs, _) = planner.create_aggregate_exprs(op, &param, &input).unwrap();
            let plan = LogicalPlanBuilder::from(input)
                .aggregate(vec![col("ts")], aggregate_exprs)
                .unwrap()
                .filter(planner.create_empty_values_filter_expr(false).unwrap())
                .unwrap()
                .build()
                .unwrap();

            let (_, batches) = execute(plan, &build_query_engine_state()).await;
            let mut warnings = vec![];
            let mut infos = vec![];
            collector.append_to(&mut warnings, &mut infos);
            assert!(infos.is_empty());
            if incompatible {
                assert_eq!(batch_rows(&batches), 0);
                assert!(warnings.iter().any(|warning| {
                    warning
                        == &format!(
                            "prom_native_histogram_agg_{op_name}: dropped native histogram aggregate with incompatible schemas"
                        )
                }));
            } else {
                let histograms = histograms(&batches, &histogram_column);
                assert_eq!(histograms.len(), 1);
                let expected = if op_name == "sum" { 2.0 } else { 1.0 };
                assert_eq!(histograms[0].count, expected);
                assert_eq!(histograms[0].sum, expected);
                assert!(warnings.is_empty());
            }
        }
    }
}

#[tokio::test]
async fn test_canonical_mixed_count_group_and_count_values_execute() {
    let state = build_query_engine_state();
    for (query, expected) in [
        ("count(some_metric)", vec![2.0]),
        ("group(some_metric)", vec![1.0]),
        (r#"count_values("sample", some_metric)"#, vec![1.0, 1.0]),
    ] {
        let plan = PromPlanner::stmt_to_plan(
            build_test_mixed_native_histogram_table_provider("some_metric").await,
            &operator_eval_stmt(query),
            &state,
        )
        .await
        .unwrap();
        assert!(
            plan.schema()
                .fields()
                .iter()
                .all(|field| !field.name().starts_with("__promql_sample_count")),
            "{query}: {plan:?}"
        );
        let value_fields = plan
            .schema()
            .fields()
            .iter()
            .filter(|field| {
                matches!(
                    field.data_type(),
                    ArrowDataType::Float64 | ArrowDataType::Int64 | ArrowDataType::UInt64
                ) || field.data_type() == &native_histogram_value_type().as_arrow_type()
            })
            .collect::<Vec<_>>();
        assert_eq!(value_fields.len(), 1, "{query}: {plan:?}");
        assert_ne!(
            value_fields[0].data_type(),
            &native_histogram_value_type().as_arrow_type(),
            "{query}: {plan:?}"
        );
        let value_column = value_fields[0].name().clone();

        let (_, batches) = execute(plan, &state).await;
        let mut actual = numeric_values(&batches, &value_column);
        actual.sort_by(f64::total_cmp);
        assert_eq!(actual, expected, "{query}");

        if query.starts_with("count_values") {
            let mut sample_labels = batches
                .iter()
                .flat_map(|batch| {
                    batch
                        .column_by_name("sample")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap()
                        .iter()
                        .flatten()
                        .map(str::to_string)
                })
                .collect::<Vec<_>>();
            sample_labels.sort();
            let mut expected_labels = vec!["2".to_string(), direct_or_histogram().promql_string()];
            expected_labels.sort();
            assert_eq!(sample_labels, expected_labels);
        }
    }
}

#[tokio::test]
async fn test_mixed_or_sum_aggregates_each_sample_type() {
    let PromExpr::Aggregate(AggregateExpr { op, param, .. }) = parser::parse("sum(lhs)").unwrap()
    else {
        unreachable!()
    };

    let collector = PromqlAnnotationCollector::default();
    let (mut planner, input) = mixed_direct_or(false).await;
    planner.promql_annotations = Some(collector.clone());
    let float_column = planner.ctx.field_columns[0].clone();
    let histogram_column = planner.ctx.field_columns[1].clone();
    let (aggregate_exprs, _) = planner.create_aggregate_exprs(op, &param, &input).unwrap();
    let plan = LogicalPlanBuilder::from(input)
        .aggregate(vec![col("ts"), col("k")], aggregate_exprs)
        .unwrap()
        .filter(
            planner
                .mixed_aggregate_filter_expr(op, &float_column, &histogram_column)
                .unwrap(),
        )
        .unwrap()
        .project([
            col(&float_column),
            col(&histogram_column),
            col("ts"),
            col("k"),
        ])
        .unwrap()
        .build()
        .unwrap();

    let (_, batches) = execute(plan, &build_query_engine_state()).await;
    assert_eq!(values(&batches, &float_column), vec![1.25]);
    let histogram = batches
        .iter()
        .find_map(|batch| {
            let values = batch
                .column_by_name(&histogram_column)?
                .as_any()
                .downcast_ref::<datafusion::arrow::array::StructArray>()?;
            (0..values.len()).find_map(|row| {
                common_query::native_histogram::read_histogram(values, row).unwrap()
            })
        })
        .unwrap();
    assert_eq!(histogram.count, 1.0);
    let mut warnings = vec![];
    let mut infos = vec![];
    collector.append_to(&mut warnings, &mut infos);
    assert!(warnings.is_empty());

    let collector = PromqlAnnotationCollector::default();
    let (mut planner, input) = mixed_direct_or(false).await;
    planner.promql_annotations = Some(collector.clone());
    let float_column = planner.ctx.field_columns[0].clone();
    let histogram_column = planner.ctx.field_columns[1].clone();
    let (aggregate_exprs, _) = planner.create_aggregate_exprs(op, &param, &input).unwrap();
    let plan = LogicalPlanBuilder::from(input)
        .aggregate(vec![col("ts")], aggregate_exprs)
        .unwrap()
        .filter(
            planner
                .mixed_aggregate_filter_expr(op, &float_column, &histogram_column)
                .unwrap(),
        )
        .unwrap()
        .project([col(&float_column), col(&histogram_column), col("ts")])
        .unwrap()
        .build()
        .unwrap();

    let (_, batches) = execute(plan, &build_query_engine_state()).await;
    assert_eq!(batch_rows(&batches), 0);
    let mut warnings = vec![];
    let mut infos = vec![];
    collector.append_to(&mut warnings, &mut infos);
    assert_eq!(
        warnings,
        vec!["sum: dropped aggregation result containing both float and native histogram samples"]
    );
}

#[tokio::test]
async fn test_mixed_or_sum_drops_incompatible_mixed_group() {
    let PromExpr::Aggregate(AggregateExpr { op, param, .. }) = parser::parse("sum(lhs)").unwrap()
    else {
        unreachable!()
    };
    let mut custom = direct_or_histogram();
    custom.schema = CUSTOM_BUCKETS_SCHEMA;
    custom.custom_values = vec![1.0];
    let collector = PromqlAnnotationCollector::default();
    let (mut planner, input) = mixed_aggregate_input(vec![direct_or_histogram(), custom]).await;
    planner.promql_annotations = Some(collector.clone());
    let float_column = planner.ctx.field_columns[0].clone();
    let histogram_column = planner.ctx.field_columns[1].clone();
    let (aggregate_exprs, _) = planner.create_aggregate_exprs(op, &param, &input).unwrap();
    let plan = LogicalPlanBuilder::from(input)
        .aggregate(vec![col("ts")], aggregate_exprs)
        .unwrap()
        .filter(
            planner
                .mixed_aggregate_filter_expr(op, &float_column, &histogram_column)
                .unwrap(),
        )
        .unwrap()
        .project([col(&float_column), col(&histogram_column), col("ts")])
        .unwrap()
        .build()
        .unwrap();

    let (_, batches) = execute(plan, &build_query_engine_state()).await;
    assert_eq!(batch_rows(&batches), 0);
    let mut warnings = vec![];
    let mut infos = vec![];
    collector.append_to(&mut warnings, &mut infos);
    assert!(warnings.iter().any(|warning| {
        warning
            == "sum: dropped aggregation result containing both float and native histogram samples"
    }));
}

#[tokio::test]
async fn test_mixed_or_min_records_only_present_histograms() {
    let PromExpr::Aggregate(AggregateExpr { op, param, .. }) = parser::parse("min(lhs)").unwrap()
    else {
        unreachable!()
    };
    let expected_info = "min: dropped native histogram samples because this aggregation is not supported for native histograms";

    for (histograms, expected_infos) in [
        (vec![], vec![]),
        (vec![direct_or_histogram()], vec![expected_info]),
    ] {
        let collector = PromqlAnnotationCollector::default();
        let (mut planner, input) = mixed_aggregate_input(histograms).await;
        planner.promql_annotations = Some(collector.clone());
        let float_column = planner.ctx.field_columns[0].clone();
        let histogram_column = planner.ctx.field_columns[1].clone();
        let (aggregate_exprs, _) = planner.create_aggregate_exprs(op, &param, &input).unwrap();
        let plan = LogicalPlanBuilder::from(input)
            .aggregate(vec![col("ts")], aggregate_exprs)
            .unwrap()
            .filter(
                planner
                    .mixed_ignored_histogram_filter_expr(op, &histogram_column)
                    .unwrap(),
            )
            .unwrap()
            .project([col(&float_column), col("ts")])
            .unwrap()
            .build()
            .unwrap();

        let (_, batches) = execute(plan, &build_query_engine_state()).await;
        assert_eq!(values(&batches, &float_column), vec![1.25]);
        let mut warnings = vec![];
        let mut infos = vec![];
        collector.append_to(&mut warnings, &mut infos);
        assert!(warnings.is_empty());
        assert_eq!(infos, expected_infos);
    }
}

#[tokio::test]
async fn test_mixed_or_value_aliases_do_not_replace_labels() {
    let left = source(
        "lhs",
        false,
        1,
        vec![("job", Some("job")), ("k", Some("float"))],
        DirectOrValue::Float64(1.0),
    );
    let right = source(
        "rhs",
        false,
        1,
        vec![
            ("job", Some("job")),
            ("k", Some("histogram")),
            (greptime_value(), Some("value-label")),
        ],
        DirectOrValue::NativeHistogram(direct_or_histogram()),
    );
    let table_provider = build_test_table_provider_with_fields(
        &[(DEFAULT_SCHEMA_NAME.to_string(), "dummy".to_string())],
        &[],
    )
    .await;
    let mut planner = PromPlanner {
        table_provider,
        ctx: PromPlannerContext::default(),
        promql_annotations: None,
        native_fused: false,
        native_binary_offer: true,
    };
    let left = LogicalPlanBuilder::from(scan(&left))
        .project(vec![
            col("ts"),
            col("job"),
            col("k"),
            col("v").alias(greptime_value()),
        ])
        .unwrap()
        .build()
        .unwrap();
    let left_context = direct_or_context("lhs", &["job", "k"], greptime_value());
    let right_context = direct_or_context("rhs", &["job", "k", greptime_value()], "v");
    let plan = planner
        .or_operator(
            left,
            scan(&right),
            left_context.tag_columns.iter().cloned().collect(),
            right_context.tag_columns.iter().cloned().collect(),
            left_context,
            right_context,
            &or_modifier("lhs or on(k) rhs"),
        )
        .unwrap();

    assert_eq!(
        plan.schema()
            .field_with_name(None, greptime_value())
            .unwrap()
            .data_type(),
        &ArrowDataType::Utf8
    );
    assert!(
        planner
            .ctx
            .field_columns
            .iter()
            .all(|field| { field != greptime_value() && field != greptime_native_histogram() })
    );
    assert!(PromPlanner::field_columns_are_alternative_samples(
        plan.schema(),
        &planner.ctx.field_columns
    ));
    let (_, batches) = execute(plan, &build_query_engine_state()).await;
    assert_eq!(batch_rows(&batches), 2);
    let labels = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column_by_name(greptime_value())
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .iter()
                .flatten()
        })
        .collect::<Vec<_>>();
    assert_eq!(labels, vec!["value-label"]);
}

#[tokio::test]
async fn test_mixed_or_routes_float_histogram_and_label_functions() {
    for (function, expected) in [("abs", 1.25), ("round", 1.0), ("histogram_count", 1.0)] {
        let (mut planner, input) = mixed_direct_or(false).await;
        let preserve_any_value = PromPlanner::field_columns_are_alternative_samples(
            input.schema(),
            &planner.ctx.field_columns,
        );
        let PromExpr::Call(call) = parser::parse(&format!("{function}(lhs)")).unwrap() else {
            unreachable!()
        };
        let state = build_query_engine_state();
        let (mut exprs, _) = planner
            .create_function_expr(&call.func, vec![], input.schema(), &state, None, true)
            .unwrap();
        exprs.insert(0, planner.create_time_index_column_expr().unwrap());
        exprs.extend(planner.create_tag_column_exprs().unwrap());
        let plan = LogicalPlanBuilder::from(input)
            .project(exprs)
            .unwrap()
            .filter(
                planner
                    .create_empty_values_filter_expr(preserve_any_value)
                    .unwrap(),
            )
            .unwrap()
            .build()
            .unwrap();
        let (_, batches) = execute(plan, &state).await;
        let values = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .schema()
                    .fields()
                    .iter()
                    .position(|field| field.data_type() == &ArrowDataType::Float64)
                    .map(|index| {
                        batch
                            .column(index)
                            .as_any()
                            .downcast_ref::<Float64Array>()
                            .unwrap()
                            .iter()
                            .flatten()
                    })
                    .into_iter()
                    .flatten()
            })
            .collect::<Vec<_>>();
        assert_eq!(values, vec![expected], "{function}");
    }

    let (mut planner, input) = mixed_direct_or(false).await;
    let preserve_any_value = PromPlanner::field_columns_are_alternative_samples(
        input.schema(),
        &planner.ctx.field_columns,
    );
    let PromExpr::Call(call) =
        parser::parse(r#"label_replace(lhs, "copy", "$1", "k", "(.*)")"#).unwrap()
    else {
        unreachable!()
    };
    let args = planner.create_function_args(&call.args.args).unwrap();
    let state = build_query_engine_state();
    let (mut exprs, _) = planner
        .create_function_expr(
            &call.func,
            args.literals,
            input.schema(),
            &state,
            None,
            true,
        )
        .unwrap();
    exprs.insert(0, planner.create_time_index_column_expr().unwrap());
    exprs.extend(planner.create_tag_column_exprs().unwrap());
    let plan = LogicalPlanBuilder::from(input)
        .project(exprs)
        .unwrap()
        .filter(
            planner
                .create_empty_values_filter_expr(preserve_any_value)
                .unwrap(),
        )
        .unwrap()
        .build()
        .unwrap();
    let (_, batches) = execute(plan, &state).await;
    let sample_count = batch_rows(&batches);
    assert_eq!(sample_count, 2);
}

/// Table provider with a single metric `cv_metric` holding three series at `ts=1000`:
/// `k="a"` and `k="c"` carry the value 1.0, `k="b"` carries 2.0.
async fn build_count_values_table_provider() -> DfTableSourceProvider {
    build_count_values_table_provider_with_values(&[1.0, 2.0, 1.0]).await
}

/// Table provider with a single metric `cv_metric` holding one series per given value at
/// `ts=1000` (`k` names the series, the sample value is the given value).
async fn build_count_values_table_provider_with_values(values: &[f64]) -> DfTableSourceProvider {
    build_count_values_table_provider_with_value_array(Arc::new(Float64Array::from(
        values.to_vec(),
    )))
    .await
}

/// Like [`build_count_values_table_provider_with_values`], but with a caller provided value
/// column, so tests can cover value columns that are not `Float64` (e.g. `BIGINT`).
async fn build_count_values_table_provider_with_value_array(
    values: ArrayRef,
) -> DfTableSourceProvider {
    let value_data_type = ConcreteDataType::from_arrow_type(values.data_type());
    let catalog_list = MemoryCatalogManager::with_default_setup();
    let columns = vec![
        ColumnSchema::new("k".to_string(), ConcreteDataType::string_datatype(), false),
        ColumnSchema::new(
            "timestamp".to_string(),
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
        )
        .with_time_index(true),
        ColumnSchema::new(greptime_value().to_string(), value_data_type, true),
    ];
    let schema = Arc::new(Schema::new(columns));
    let table_meta = TableMetaBuilder::empty()
        .schema(schema.clone())
        .primary_key_indices(vec![0])
        .value_indices(vec![2])
        .next_column_id(1024)
        .build()
        .unwrap();
    let table_info = Arc::new(
        TableInfoBuilder::default()
            .table_id(3_001)
            .name("cv_metric")
            .meta(table_meta)
            .build()
            .unwrap(),
    );
    let batch = RecordBatch::try_new(
        schema.arrow_schema().clone(),
        vec![
            Arc::new(StringArray::from(
                (0..values.len())
                    .map(|index| format!("k{index}"))
                    .collect::<Vec<_>>(),
            )),
            Arc::new(TimestampMillisecondArray::from(vec![1_000; values.len()])),
            values.clone(),
        ],
    )
    .unwrap();
    let backing = GreptimeMemTable::new_with_catalog(
        "cv_metric",
        GreptimeRecordBatch::from_df_record_batch(schema, batch),
        3_001,
        DEFAULT_CATALOG_NAME.to_string(),
        DEFAULT_SCHEMA_NAME.to_string(),
    );
    let table = Arc::new(Table::new(
        table_info,
        FilterPushDownType::Unsupported,
        backing.data_source(),
    ));

    assert!(
        catalog_list
            .register_table_sync(RegisterTableRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: "cv_metric".to_string(),
                table_id: 3_001,
                table,
            })
            .is_ok()
    );

    DfTableSourceProvider::new(
        catalog_list,
        false,
        QueryContext::arc(),
        DummyDecoder::arc(),
        false,
    )
}

/// Collects `(label, value)` pairs of a `count_values` result, where `label` is the
/// PromQL label generated by `count_values` and `value` is the aggregated sample value.
///
/// The generated label holds the original sample value in PromQL's textual form, so it
/// is asserted as a string: comparing it as a number would not catch formatting bugs
/// (`1.0` instead of `1`, scientific notation, ...).
fn count_values_rows<'a>(batches: &'a [RecordBatch], label: &str) -> Vec<(&'a str, f64)> {
    let mut rows = batches
        .iter()
        .flat_map(|batch| {
            // The aggregated value is the only numeric column that is not the generated label.
            let value_index = batch
                .schema()
                .fields()
                .iter()
                .position(|field| {
                    field.name() != label
                        && matches!(
                            field.data_type(),
                            ArrowDataType::Float64 | ArrowDataType::Int64 | ArrowDataType::UInt64
                        )
                })
                .expect("no aggregated value column");
            let labels = batch
                .column_by_name(label)
                .expect("no generated label column")
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("the generated label must be a string column");
            let values = datafusion::arrow::compute::cast(
                batch.column(value_index),
                &ArrowDataType::Float64,
            )
            .unwrap();
            let values = values.as_any().downcast_ref::<Float64Array>().unwrap();
            labels
                .iter()
                .zip(values.iter())
                .map(|(label, value)| (label.unwrap(), value.unwrap()))
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    rows.sort_by(|left, right| left.0.cmp(right.0).then(left.1.total_cmp(&right.1)));
    rows
}

/// Asserts that a `count_values` result holds one sample per label set and evaluation
/// timestamp: Prometheus groups by the generated label, so a timestamp must never repeat
/// a label set (that would mean the samples were still grouped by the overwritten input
/// label).
fn assert_unique_label_set_per_timestamp(batches: &[RecordBatch], label: &str) {
    let mut seen = HashMap::<i64, HashSet<String>>::new();
    for batch in batches {
        let timestamp_index = batch
            .schema()
            .fields()
            .iter()
            .position(|field| matches!(field.data_type(), ArrowDataType::Timestamp(..)))
            .expect("no timestamp column");
        let timestamps = batch
            .column(timestamp_index)
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .expect("timestamp column is not a millisecond timestamp");
        let labels = batch
            .column_by_name(label)
            .expect("no generated label column")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("the generated label must be a string column");
        for (timestamp, label) in timestamps.iter().zip(labels.iter()) {
            let timestamp = timestamp.unwrap();
            let label = label.unwrap();
            assert!(
                seen.entry(timestamp).or_default().insert(label.to_string()),
                "duplicated label set `{label}` at timestamp {timestamp}"
            );
        }
    }
}

#[tokio::test]
async fn test_count_values_generated_label_survives_enclosing_expr() {
    // https://github.com/GreptimeTeam/greptimedb/issues/9181
    for (case, label) in [
        (r#"count_values("v", prometheus_tsdb_head_series)"#, "v"),
        (
            r#"abs(count_values("v", prometheus_tsdb_head_series))"#,
            "v",
        ),
        (
            r#"round(count_values("v", prometheus_tsdb_head_series))"#,
            "v",
        ),
        (r#"count_values("v", prometheus_tsdb_head_series) + 1"#, "v"),
        (
            r#"topk(1, count_values("v", prometheus_tsdb_head_series))"#,
            "v",
        ),
        (
            r#"sum by (v) (count_values("v", prometheus_tsdb_head_series))"#,
            "v",
        ),
        (
            r#"label_replace(count_values("v", prometheus_tsdb_head_series), "vcopy", "$1", "v", "(.*)")"#,
            "v",
        ),
        (
            r#"count_values("v", prometheus_tsdb_head_series) by (ip) + 1"#,
            "v",
        ),
        // The generated label overwrites an input label with the same name.
        (
            r#"count_values("ip", prometheus_tsdb_head_series) by (ip)"#,
            "ip",
        ),
        (
            r#"count_values("ip", prometheus_tsdb_head_series) by (ip) + 1"#,
            "ip",
        ),
    ] {
        let plan = PromPlanner::stmt_to_plan(
            build_test_table_provider_with_fields(
                &[(
                    DEFAULT_SCHEMA_NAME.to_string(),
                    "prometheus_tsdb_head_series".to_string(),
                )],
                &["ip"],
            )
            .await,
            &build_eval_stmt(case),
            &build_query_engine_state(),
        )
        .await
        .unwrap();

        let label_columns = plan
            .schema()
            .fields()
            .iter()
            .filter(|field| field.name() == label)
            .count();
        assert_eq!(
            label_columns,
            1,
            "{case}: the `{label}` label must survive: {}",
            plan.display_indent()
        );
    }
}

#[tokio::test]
async fn test_count_values_generated_label_in_enclosing_expr_execute() {
    // https://github.com/GreptimeTeam/greptimedb/issues/9181
    let state = build_query_engine_state();
    // (query, generated label, expected `(label value, aggregated value)` pairs)
    for (query, label, expected) in [
        (
            r#"count_values("v", cv_metric)"#,
            "v",
            vec![("1", 2.0), ("2", 1.0)],
        ),
        (
            r#"abs(count_values("v", cv_metric))"#,
            "v",
            vec![("1", 2.0), ("2", 1.0)],
        ),
        (
            r#"round(count_values("v", cv_metric))"#,
            "v",
            vec![("1", 2.0), ("2", 1.0)],
        ),
        (
            r#"count_values("v", cv_metric) + 1"#,
            "v",
            vec![("1", 3.0), ("2", 2.0)],
        ),
        (
            r#"sum by (v) (count_values("v", cv_metric))"#,
            "v",
            vec![("1", 2.0), ("2", 1.0)],
        ),
        (
            r#"topk(10, count_values("v", cv_metric))"#,
            "v",
            vec![("1", 2.0), ("2", 1.0)],
        ),
        // The generated label overwrites the input label with the same name, and the
        // samples are grouped by the generated label only: `{k="1"}` holds the two
        // samples of value `1.0` instead of one row per (overwritten label, value).
        (
            r#"count_values("k", cv_metric) by (k)"#,
            "k",
            vec![("1", 2.0), ("2", 1.0)],
        ),
    ] {
        let plan = PromPlanner::stmt_to_plan(
            build_count_values_table_provider().await,
            &operator_eval_stmt(query),
            &state,
        )
        .await
        .unwrap_or_else(|err| panic!("{query}: {err}"));

        assert_eq!(
            plan.schema()
                .fields()
                .iter()
                .filter(|field| field.name() == label)
                .count(),
            1,
            "{query}: {}",
            plan.display_indent()
        );

        let (_, batches) = execute(plan, &state).await;
        assert_eq!(count_values_rows(&batches, label), expected, "{query}");
        assert_unique_label_set_per_timestamp(&batches, label);
    }
}

#[tokio::test]
async fn test_count_values_label_is_prometheus_formatted_value() {
    // PromQL materializes the generated label with `strconv.FormatFloat(value, 'f', -1, 64)`:
    // the shortest decimal form of the sample value without an exponent. The label is a
    // label, so it must be a string column holding exactly that text: arrow's
    // `Float64 -> Utf8` cast would render `1`/`200`/`1e21` as `1.0`/`200.0`/`1e21`.
    let state = build_query_engine_state();
    // Samples are grouped by that formatted text, exactly like Prometheus groups by the
    // generated label: `-0.0` and `0.0` are two series (`-0` and `0`), while values that
    // round to the same text share one group. `0.0` formats as "0".
    let plan = PromPlanner::stmt_to_plan(
        build_count_values_table_provider_with_values(&[
            -0.0, 0.0, 1.0, 0.5, 200.0, 1e21, 1e-7, 2.5,
        ])
        .await,
        &operator_eval_stmt(r#"count_values("v", cv_metric)"#),
        &state,
    )
    .await
    .unwrap();

    let (_, batches) = execute(plan, &state).await;
    assert_unique_label_set_per_timestamp(&batches, "v");
    let mut labels = count_values_rows(&batches, "v")
        .into_iter()
        .map(|(label, _)| label)
        .collect::<Vec<_>>();
    labels.sort();
    assert_eq!(
        labels,
        vec![
            "-0",
            "0",
            "0.0000001",
            "0.5",
            "1",
            "1000000000000000000000",
            "2.5",
            "200",
        ]
    );
}

#[tokio::test]
async fn test_count_values_groups_by_formatted_value_for_bigint_input() {
    // The grouping key of `count_values` is the formatted sample value, not the raw input
    // value. Two `BIGINT` values that differ below the `Float64` precision (`2^53` and
    // `2^53 + 1`) cast and format to the same label, so they must share one group and one
    // count, exactly like Prometheus, which groups by the generated label text.
    let state = build_query_engine_state();
    let plan = PromPlanner::stmt_to_plan(
        build_count_values_table_provider_with_value_array(Arc::new(Int64Array::from(vec![
            9_007_199_254_740_992_i64,
            9_007_199_254_740_993_i64,
        ])))
        .await,
        &operator_eval_stmt(r#"count_values("v", cv_metric)"#),
        &state,
    )
    .await
    .unwrap();

    let (_, batches) = execute(plan, &state).await;
    // One timestamp must never carry the same label set twice.
    assert_unique_label_set_per_timestamp(&batches, "v");
    assert_eq!(
        count_values_rows(&batches, "v"),
        vec![("9007199254740992", 2.0)]
    );
}

#[tokio::test]
async fn eval_times_before_epoch() {
    let plan = |start: SystemTime, end: SystemTime| async move {
        let mut eval_stmt = build_eval_stmt("some_metric");
        eval_stmt.start = start;
        eval_stmt.end = end;
        let table_provider = build_test_table_provider(
            &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
            1,
            1,
        )
        .await;
        PromPlanner::stmt_to_plan(table_provider, &eval_stmt, &build_query_engine_state()).await
    };

    plan(
        UNIX_EPOCH - Duration::from_secs(30_000),
        UNIX_EPOCH - Duration::from_secs(29_000),
    )
    .await
    .unwrap();
    // Beyond the i64 millisecond range, which must not wrap into the future. Windows cannot
    // represent this SystemTime.
    if let Some(too_early) = UNIX_EPOCH.checked_sub(Duration::from_secs(10_000_000_000_000_000)) {
        assert!(plan(too_early, too_early).await.is_err());
    }
}

/// A grouping by the metric name inside `scalar()` cannot reach the output: the scalar clears the
/// labels, so the walk must stop there instead of refusing the statement.
///
/// Refusing it is not a quiet fallback - the existing planner takes both operands as vector inputs
/// and reports `MultipleVector`, so a valid query fails outright.
#[tokio::test]
async fn native_fused_scalar_clears_metric_name_grouping() {
    let tables = [
        (DEFAULT_SCHEMA_NAME.to_string(), "a".to_string()),
        (DEFAULT_SCHEMA_NAME.to_string(), "b".to_string()),
    ];
    let query = "clamp_min(b, scalar(sum by (__name__) (a)))";
    let provider = build_test_table_provider_with_tsid(&tables, 2, 1).await;
    let plan = build_native_fused_plan_with_provider(query, true, provider).await;
    let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("{query}: {plan}"));
    assert_eq!(fused.inputs().len(), 2, "{query}");
}

/// Count-values output includes its generated label after grouping across logical tables.
#[tokio::test]
async fn native_fused_metric_engine_count_values_output_labels() {
    let tables = [
        (DEFAULT_SCHEMA_NAME.to_string(), "a".to_string()),
        (DEFAULT_SCHEMA_NAME.to_string(), "b".to_string()),
    ];
    for (query, expected_tags) in [
        (r#"count_values("sample", a or b)"#, vec!["sample"]),
        (
            r#"count_values("sample", a or b) by (tag_0)"#,
            vec!["sample", "tag_0"],
        ),
        (
            r#"count_values("sample", a or b) without (sample)"#,
            vec!["tag_0", "tag_1"],
        ),
    ] {
        let provider = build_test_table_provider_with_tsid(&tables, 2, 1).await;
        let plan = build_native_fused_plan_with_provider(query, true, provider).await;
        let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("{query}: {plan}"));
        assert_eq!(fused.inputs().len(), 2, "{query}");
        let mut expected = expected_tags
            .into_iter()
            .map(str::to_string)
            .collect::<Vec<_>>();
        // The rows layout declares the per-row name column on top of the labels the walk names.
        expected.push("__name__".to_string());
        expected.push("timestamp".to_string());
        // The value column is named after the expression that produced it.
        expected.push(parser::parse(query).unwrap().to_string());
        expected.sort();
        assert_eq!(sorted_column_names(&plan), expected, "{query}");
    }
}

/// A composition is an operand of another composition.
///
/// `(hist * on(tag_0) floats) / on(tag_0) floats` reads three selectors of two field kinds, which no
/// single tree binds, so each operand is planned on its own and the left one is itself a match over
/// two frames. The statement is one fused tree, and no legacy join is left above it.
#[tokio::test]
async fn native_composed_binary_nests_as_one_fused_tree() {
    let query = "(hist * on(tag_0) floats) / on(tag_0) floats";
    let plan =
        build_native_fused_plan_with_provider(query, true, native_mixed_kind_provider().await)
            .await;
    let display = plan.display_indent().to_string();
    assert!(!display.contains("Join:"), "{query}: {display}");
    let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("{query}: {display}"));
    let NativeExpr::Binary { left, right, .. } = &fused.tree().root().expr else {
        panic!("{query}: the statement root matches two frames: {display}");
    };
    assert!(
        matches!(left.expr, NativeExpr::Input(_)) && matches!(right.expr, NativeExpr::Input(_)),
        "{query}: {display}"
    );
    let [nested_plan, right_plan] = fused.children() else {
        panic!("{query}: the root matches two operands: {display}");
    };
    let nested = find_fused_series(nested_plan)
        .unwrap_or_else(|| panic!("{query}: missing nested operand frame: {display}"));
    assert_eq!(
        promql::extension_plan::FusedOutputFormat::SeriesFrame,
        nested.format(),
        "{query}: {display}"
    );
    // The nested operand is `hist * on(tag_0) floats` composed on its own, not the statement's
    // three selectors bound by one tree.
    let NativeExpr::Binary { left, right, .. } = &nested.tree().root().expr else {
        panic!("{query}: the nested operand composes: {display}");
    };
    assert!(
        matches!(left.expr, NativeExpr::Input(_)) && matches!(right.expr, NativeExpr::Input(_)),
        "{query}: {display}"
    );
    assert_eq!(2, nested.children().len(), "{query}: {display}");
    for child in nested.children() {
        let operand = find_fused_series(child)
            .unwrap_or_else(|| panic!("{query}: missing nested leaf frame: {display}"));
        assert_eq!(
            promql::extension_plan::FusedOutputFormat::SeriesFrame,
            operand.format(),
            "{query}: {display}"
        );
        assert_eq!(1, operand.children().len(), "{query}: {display}");
    }
    let right = find_fused_series(right_plan)
        .unwrap_or_else(|| panic!("{query}: missing right operand frame: {display}"));
    assert_eq!(
        promql::extension_plan::FusedOutputFormat::SeriesFrame,
        right.format(),
        "{query}: {display}"
    );
    assert_eq!(1, right.children().len(), "{query}: {display}");
    assert_eq!(
        expected_native_column_names(query, &["tag_0", "__name__"]),
        sorted_column_names(&plan),
        "{query}: {display}"
    );
}

/// An aggregate operand is admitted through the split's own halves.
///
/// A fold reads across series, but its `Partial` and `Final` stages already answer one group's whole
/// state, so the pair reads the final half as one evaluated frame. The operator never sees aggregate
/// state as if it were a sample input; that is the producer's output, one node lower.
#[tokio::test]
async fn native_composed_binary_admits_a_split_aggregate_frame_operand() {
    for (query, aggregate_on_the_left) in [
        ("hist * on(tag_0) sum by (tag_0) (floats)", false),
        ("sum by (tag_0) (floats) * on(tag_0) hist", true),
    ] {
        let plan =
            build_native_fused_plan_with_provider(query, true, native_mixed_kind_provider().await)
                .await;
        let display = plan.display_indent().to_string();
        assert!(!display.contains("Join:"), "{query}: {display}");
        let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("{query}: {display}"));
        let NativeExpr::Binary { left, right, .. } = &fused.tree().root().expr else {
            panic!("{query}: the statement root matches two frames: {display}");
        };
        // The operand enters the match as evaluated samples on the statement's grid.
        let operand_input = if aggregate_on_the_left { left } else { right };
        let NativeType::Samples(schema) = &operand_input.output else {
            panic!("{query}: the aggregate enters the match as samples: {display}");
        };
        assert!(schema.eval_grid.is_some(), "{query}: {display}");
        assert_eq!(2, fused.children().len(), "{query}: {display}");
        let operand_plan = &fused.children()[if aggregate_on_the_left { 0 } else { 1 }];
        let operand = find_fused_series(operand_plan)
            .unwrap_or_else(|| panic!("{query}: missing aggregate operand frame: {display}"));
        assert_eq!(
            promql::extension_plan::FusedOutputFormat::SeriesFrame,
            operand.format(),
            "{query}: {display}"
        );
        // The operand is the split's final half: it answers samples and reads state.
        assert!(
            operand.reads_aggregate_state(),
            "{query}: the operand must be the Final half: {display}"
        );
        let partial = partial_below(operand).unwrap_or_else(|| {
            panic!("{query}: the Final half reads a Partial producer: {display}")
        });
        assert!(
            matches!(&partial.tree().root().expr, NativeExpr::Aggregate { op, .. } if op.stage == AggregateStage::Partial),
            "{query}: {display}"
        );
        assert_eq!(
            1,
            partial.children().len(),
            "{query}: the producer reads one scan: {display}"
        );
    }
}

/// A source-free evaluated vector is a frame operand.
///
/// `vector(2)` reads no region and answers one series on the statement's grid, so the match pairs it
/// like any other frame. A scalar root is refused by the same rule, which is what keeps `2` from
/// being broadcast as if it were a one-series vector.
#[tokio::test]
async fn native_composed_binary_admits_a_source_free_frame_operand() {
    let query = "(hist * on(tag_0) floats) * on() group_left vector(2)";
    let plan =
        build_native_fused_plan_with_provider(query, true, native_mixed_kind_provider().await)
            .await;
    let display = plan.display_indent().to_string();
    assert!(!display.contains("Join:"), "{query}: {display}");
    let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("{query}: {display}"));
    let [_nested_plan, right_plan] = fused.children() else {
        panic!("{query}: the root matches two operands: {display}");
    };
    let source_free = find_fused_series(right_plan)
        .unwrap_or_else(|| panic!("{query}: missing source-free operand frame: {display}"));
    assert_eq!(
        promql::extension_plan::FusedOutputFormat::SeriesFrame,
        source_free.format(),
        "{query}: {display}"
    );
    assert!(
        matches!(source_free.tree().root().expr, NativeExpr::VectorOf { .. }),
        "{query}: the operand is the source-free `vector(2)`: {display}"
    );
    assert!(
        source_free.children().is_empty(),
        "{query}: a source-free operand reads no input: {display}"
    );
}

/// A scalar operand is broadcast over the vector it meets, not matched as a second frame.
///
/// `(hist * on(tag_0) floats) * 2` composes because its two selectors carry different field kinds,
/// and its scalar right side enters the node as the compiled scalar rather than as a second frame:
/// the pair keeps the vector's labels, reads its one input, and answers a histogram. `time()`
/// enters the same broadcast as a per-point scalar, so `* time()` and `/ time()` over a histogram
/// compose the pair as a histogram broadcast too.
#[tokio::test]
async fn native_composed_binary_broadcasts_a_scalar_operand() {
    for (query, scalar_on_the_left, histogram) in [
        ("(hist * on(tag_0) floats) * 2", false, true),
        ("(hist * on(tag_0) floats) * time()", false, true),
        ("(hist * on(tag_0) floats) / time()", false, true),
        ("(hist > on(tag_0) floats) / time()", false, false),
        ("2 * (hist * on(tag_0) floats)", true, true),
    ] {
        take_reported_decline();
        let plan =
            build_native_fused_plan_with_provider(query, true, native_mixed_kind_provider().await)
                .await;
        let display = plan.display_indent().to_string();
        assert_eq!(None, take_reported_decline(), "{query}: {display}");
        assert!(!display.contains("Join:"), "{query}: {display}");
        let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("{query}: {display}"));
        let NativeExpr::Binary {
            left,
            right,
            matching,
        } = &fused.tree().root().expr
        else {
            panic!("{query}: the statement root is the broadcast: {display}");
        };
        // The scalar side carries no labels, so the pair matches nothing and fills nothing.
        assert!(
            matches!(matching.labels, MatchingLabels::Ignoring(ref names) if names.is_empty())
                && matching.cardinality == Cardinality::OneToOne
                && matching.fill == FillValues::default(),
            "{query}: a broadcast pairs no series: {display}"
        );
        let (vector, scalar) = if scalar_on_the_left {
            (right, left)
        } else {
            (left, right)
        };
        assert!(
            matches!(vector.expr, NativeExpr::Input(_)),
            "{query}: the frame side is the node's one input: {display}"
        );
        assert!(
            matches!(
                scalar.expr,
                NativeExpr::Scalar(_) | NativeExpr::EvalTime { .. }
            ),
            "{query}: the scalar side is the compiled scalar: {display}"
        );
        // The scalar is not a child: only the frame side reads an input.
        assert_eq!(1, fused.children().len(), "{query}: {display}");
        assert_eq!(
            &if histogram {
                native_histogram_value_type().as_arrow_type()
            } else {
                ArrowDataType::Float64
            },
            native_value_field(fused, query).data_type(),
            "{query}: the pair answers the vector's kind: {display}"
        );
    }

    let query = "hist * 2";
    take_reported_decline();
    let plan =
        build_native_fused_plan_with_provider(query, true, native_mixed_kind_provider().await)
            .await;
    let display = plan.display_indent().to_string();
    assert_eq!(None, take_reported_decline(), "{query}: {display}");
    let fused = find_fused_series(&plan).unwrap_or_else(|| panic!("{query}: {display}"));
    assert_eq!(
        &native_histogram_value_type().as_arrow_type(),
        native_value_field(fused, query).data_type(),
        "{query}: {display}"
    );
}

/// A statement whose scalar side is read from data is refused: `scalar(sum(floats))` is a tree over
/// a scan rather than a value this composition can bind.
#[tokio::test]
async fn native_composed_binary_refuses_a_scalar_operand_that_reads_data() {
    for query in [
        "(hist * on(tag_0) floats) / scalar(sum(floats))",
        "(hist * on(tag_0) floats) * scalar(floats)",
    ] {
        assert_eq!(
            "scalar_operand_has_no_kernel",
            native_decline_reason(query, native_mixed_kind_provider().await).await,
            "`{query}`: the scalar side reads data rather than answering one value"
        );
    }
}

/// A composition descends a parsed expression, so a deep one ends.
///
/// Every operand offered below is a strict part of the expression it came from, which is what bounds
/// the descent. A left-deep chain of matches over two field kinds plans as a nested tree here, and a
/// shape that did not would decline with a cause; neither may re-offer the same expression.
#[tokio::test]
async fn native_composed_binary_recursion_terminates_on_a_deep_expression() {
    let depth = 32;
    let mut query = "hist * on(tag_0) floats".to_string();
    for _ in 1..depth {
        query = format!("({query}) / on(tag_0) floats");
    }
    let plan =
        build_native_fused_plan_with_provider(&query, true, native_mixed_kind_provider().await)
            .await;
    let display = plan.display_indent().to_string();
    assert!(
        find_fused_series(&plan).is_some(),
        "{depth}-deep: {display}"
    );
    assert!(!display.contains("Join:"), "{depth}-deep: {display}");
    // One composition per operator, plus the leaf frames below them.
    assert!(
        count_fused_nodes(&plan) > depth,
        "{depth}-deep: {} fused nodes: {display}",
        count_fused_nodes(&plan)
    );
}

/// The same match over two field kinds, `depth` binary operators deep.
fn composition_query(depth: usize) -> String {
    let mut query = "hist * on(tag_0) floats".to_string();
    for _ in 1..depth {
        query = format!("({query}) / on(tag_0) floats");
    }
    query
}

fn count_fused_nodes(plan: &LogicalPlan) -> usize {
    usize::from(is_fused_series(plan))
        + plan
            .inputs()
            .into_iter()
            .map(count_fused_nodes)
            .sum::<usize>()
}

/// A deep native composition plans on the stack a query worker has.
///
/// `try_plan_native` and `try_plan_native_composed_binary` call each other once per binary operator,
/// and every level's frames are charged to the stack of the level above it. A left-deep chain of
/// matches over two field kinds 64 operators deep aborted the process - a stack overflow, not a
/// declined plan - on the two megabytes a query worker has, before `try_plan_native` grew its stack
/// for the poll of its future; 56 operators deep still planned. nextest's own test thread is not a
/// worker's, so the depths here are planned on a thread this test sizes like one, and the deepest of
/// them is twice the depth that aborted.
#[test]
fn a_deep_native_composition_plans_within_a_worker_stack() {
    let depths = [10, 24, 48, 64, 128];
    let planned = std::thread::Builder::new()
        .name("deep_native_composition".to_string())
        .stack_size(2 * 1024 * 1024)
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("a current-thread runtime");
            runtime.block_on(async {
                let mut planned = Vec::new();
                for depth in depths {
                    let query = composition_query(depth);
                    let plan = build_native_fused_plan_with_provider(
                        &query,
                        true,
                        native_mixed_kind_provider().await,
                    )
                    .await;
                    let display = plan.display_indent().to_string();
                    assert!(!display.contains("Join:"), "{depth}-deep: {display}");
                    // One composition per operator, plus the leaf frames below them.
                    assert!(
                        count_fused_nodes(&plan) > depth,
                        "{depth}-deep: {} fused nodes: {display}",
                        count_fused_nodes(&plan)
                    );
                    planned.push(depth);
                }
                planned
            })
        })
        .expect("a thread with a worker's stack")
        .join()
        .expect("compositions 10, 24, 48, 64 and 128 operators deep plan on a two-megabyte stack");
    assert_eq!(
        depths.to_vec(),
        planned,
        "every depth plans as a native composition"
    );
}

/// A refused operand leaves the planner's selector state where it found it.
///
/// The composed attempt writes the context while it prepares each operand's scan, so a refusal - here
/// the left operand plans and the right one reads data, which this binding does not take - must
/// restore it before the refusal is returned.
#[tokio::test]
async fn native_composed_binary_restores_the_context_after_a_refused_operand() {
    let state = build_query_engine_state();
    let stmt = build_eval_stmt("(hist * on(tag_0) floats) / scalar(sum(floats))");
    let mut planner = PromPlanner {
        table_provider: native_mixed_kind_provider().await,
        ctx: PromPlannerContext::from_eval_stmt(&stmt).unwrap(),
        promql_annotations: None,
        native_fused: true,
        native_binary_offer: true,
    };
    let before = format!("{:?}", planner.ctx);
    let refused = planner
        .try_plan_native_fused(&stmt.expr, &state)
        .await
        .expect_err("a scalar operand that reads data is no value this pair can bind");
    assert_eq!(
        "scalar_operand_has_no_kernel",
        decline_reason(&refused),
        "a scalar that reads data has no kernel this route can bind"
    );
    assert_eq!(
        before,
        format!("{:?}", planner.ctx),
        "a refused operand must leave no selector state behind"
    );
    // The next expression still plans: the context is the statement's own, not an operand's.
    let next = build_eval_stmt("hist * on(tag_0) floats");
    assert!(
        planner
            .try_plan_native_fused(&next.expr, &state)
            .await
            .unwrap()
            .is_some(),
        "a refused operand must not stop the next query"
    );
}

/// A histogram fold the split cannot carry is segmented.
///
/// Neither an aggregate above another aggregate nor a whole-vector consumer is a shape the split can
/// move across the boundary, so the per-series prefix is cut into its own segment and everything
/// above it, the histogram fold included, runs once over every segment's frames.
#[tokio::test]
async fn a_histogram_fold_the_split_declines_is_segmented() {
    for query in [
        "sum(sum(some_metric))",
        "count(sum(some_metric))",
        "min(sum(some_metric))",
        "avg(sum(some_metric))",
        "sort(sum(some_metric))",
        "scalar(sum(some_metric))",
        "absent(sum(some_metric))",
        "sum(sort(some_metric))",
    ] {
        let table_provider = build_test_native_histogram_table_provider("some_metric").await;
        let plan = build_native_fused_plan_with_provider(query, true, table_provider).await;
        let display = plan.display_indent_schema().to_string();
        assert_eq!(None, take_reported_decline(), "{query}: {display}");
        let fused =
            find_fused_series(&plan).unwrap_or_else(|| panic!("{query} left the route: {display}"));
        assert!(
            fused
                .tree()
                .root()
                .any(&|node| matches!(node.expr, NativeExpr::Aggregate { .. })),
            "{query} does not fold above its segment: {display}"
        );
        assert!(
            find_final_split(&plan).is_none(),
            "{query} was split instead of segmented: {display}"
        );
    }
}

/// A ranking ranks a series' float samples and skips its histograms, so neither plan answers
/// anything here, and the split is taken over the histogram `Final` fold regardless.
#[tokio::test]
async fn a_ranking_above_a_histogram_fold_splits_without_ranking_a_histogram() {
    let table_provider = build_test_native_histogram_table_provider("some_metric").await;
    let plan =
        build_native_fused_plan_with_provider("topk(1, sum(some_metric))", true, table_provider)
            .await;
    let display = plan.display_indent().to_string();
    let finalize = find_final_split(&plan)
        .unwrap_or_else(|| panic!("the ranking must split into a Partial and a Final: {display}"));
    let NativeExpr::Vector {
        input,
        op: BoundVectorOp::TopK { k, top, group },
    } = &finalize.tree().root().expr
    else {
        panic!("the Final node's root must be the ranking: {display}");
    };
    assert_eq!(
        (1.0, true),
        (*k, *top),
        "the ranking keeps the query's own `k` and direction: {display}"
    );
    assert!(
        matches!(group, Grouping::By(labels) if labels.is_empty()),
        "the ranking keeps the grouping the query wrote: {display}"
    );
    assert!(
        matches!(
            &input.expr,
            NativeExpr::Aggregate { op, .. }
                if op.stage == AggregateStage::Final
                    && op.field_kind == FieldKind::Histogram
        ),
        "the ranking must read the Final fold of a histogram state: {display}"
    );
    let partial = partial_below(finalize)
        .unwrap_or_else(|| panic!("the Final must read a Partial producer: {display}"));
    let NativeExpr::Aggregate { input, op } = &partial.tree().root().expr else {
        panic!("the producer must be the fold of the state: {display}");
    };
    assert_eq!(
        (AggregateStage::Partial, FieldKind::Histogram),
        (op.stage, op.field_kind),
        "the producer must export Partial histogram state: {display}"
    );
    assert!(
        !input.inputs().is_empty()
            && input.inputs().iter().all(|input| input
                .output
                .samples()
                .is_some_and(|schema| schema.eval_grid.is_none())),
        "the producer must fold the raw series it read: {display}"
    );
    assert_eq!(
        Some(FieldKind::Histogram),
        finalize
            .tree()
            .root()
            .output_field_kind(Some(FieldKind::Histogram)),
        "the ranking hands on the histogram column it read: {display}"
    );
}

/// A histogram fold above a canonical merge runs natively.
///
/// The split refuses a merge on the fold's input side, because the merge has to collect each label
/// set from every partition. The merge is therefore a segment boundary of its own, and the fold
/// runs once above what it collected, so two colliding series are reported rather than folded apart.
#[tokio::test]
async fn histogram_state_crosses_a_canonical_merge() {
    for query in [
        "sum(label_replace(some_metric, \"tag_0\", \"x\", \"tag_0\", \".*\"))",
        "sum(sum(label_replace(some_metric, \"tag_0\", \"x\", \"tag_0\", \".*\")))",
    ] {
        let table_provider = build_test_native_histogram_table_provider("some_metric").await;
        let plan = build_native_fused_plan_with_provider(query, true, table_provider).await;
        let display = plan.display_indent_schema().to_string();
        assert_eq!(None, take_reported_decline(), "{query}: {display}");
        let fused =
            find_fused_series(&plan).unwrap_or_else(|| panic!("{query} left the route: {display}"));
        assert!(
            matches!(fused.tree().root().expr, NativeExpr::Aggregate { .. }),
            "{query} does not fold natively: {display}"
        );
        assert!(
            find_final_split(&plan).is_none(),
            "{query} split across the merge: {display}"
        );
    }
    // Two histogram tables are a multi-input tree, but each fold is its own subtree: the binary
    // above them combines two already-folded histograms, so no aggregate state crosses the pairing
    // and the statement runs.
    let provider = build_test_native_histogram_tables(&["some_metric", "other_metric"]).await;
    let plan = build_native_fused_plan_with_provider(
        "sum(some_metric) + sum(other_metric)",
        true,
        provider,
    )
    .await;
    let display = plan.display_indent_schema().to_string();
    let fused = find_fused_series(&plan).expect("the multi-input histogram tree runs natively");
    assert_eq!(
        &native_histogram_value_type().as_arrow_type(),
        native_value_field(fused, "the multi-input histogram tree").data_type(),
        "the multi-input histogram tree answers the histograms it folded: {display}"
    );
}

/// A statement named after the column its own layout publishes takes a free grid name, or is
/// refused when the name it would need is one a tag already holds.
///
/// A table that does not exist has no column of its own to name the grid after, so the planner
/// fabricates the existing planner's synthetic `time` column for it. `time` is therefore both the
/// metric's name - which names the value column - and that grid, so the grid moves to a free
/// synthetic name. `__name__` would have to publish the row-name column as its value column: no
/// layout here can declare that, so the route refuses the statement with that cause.
#[tokio::test]
async fn native_missing_table_named_after_its_own_columns_takes_a_free_grid_name() {
    let plan =
        build_native_fused_plan_with_provider("time", true, named_missing_table_provider().await)
            .await;
    assert!(find_fused_series(&plan).is_some(), "{plan:?}");
    let columns = plan
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .collect::<Vec<_>>();
    assert_eq!(
        vec!["native_time_0", "time", METRIC_NAME],
        columns,
        "the grid takes a free synthetic name"
    );
    assert_eq!(
        "value_column_collides_with_a_tag",
        native_decline_reason("__name__", named_missing_table_provider().await).await,
        "`__name__` names both the value column and a tag"
    );
}

/// A fold over a pairing of two histogram metrics runs natively.
///
/// The pairing is segmented into a frame of its own and the fold runs once above it, so every
/// contribution meets in one execution.
#[tokio::test]
async fn a_histogram_fold_over_several_inputs_runs_natively() {
    for query in [
        "sum(some_metric + other_metric)",
        "avg by (tag_0) (some_metric - other_metric)",
        "count(some_metric + other_metric)",
        "histogram_count(sum(some_metric + other_metric))",
        "sum without (tag_0) (some_metric or other_metric)",
    ] {
        let provider = build_test_native_histogram_tables(&["some_metric", "other_metric"]).await;
        let plan = build_native_fused_plan_with_provider(query, true, provider).await;
        let display = plan.display_indent_schema().to_string();
        assert_eq!(None, take_reported_decline(), "{query}: {display}");
        let LogicalPlan::Extension(Extension { node }) = &plan else {
            panic!("{query} is not answered by a native node: {display}");
        };
        let fused = node
            .as_any()
            .downcast_ref::<FusedSeries>()
            .unwrap_or_else(|| panic!("{query} is not answered by a native node: {display}"));
        assert!(
            fused
                .tree()
                .root()
                .any(&|node| matches!(node.expr, NativeExpr::Aggregate { .. })),
            "{query} left its fold to the existing plan: {display}"
        );
    }
}

/// An empty destination is not a label name, so both routes reject it at evaluation, as
/// Prometheus does.
#[tokio::test]
async fn count_values_with_an_empty_destination_is_rejected_on_both_routes() {
    async fn plan(query: &str, native: bool) -> crate::promql::error::Result<LogicalPlan> {
        let table_provider = build_test_table_provider_with_options(
            &[(DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string())],
            1,
            1,
            vec![],
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
            ConcreteDataType::float64_datatype(),
            NATIVE_ENGINE,
        )
        .await;
        PromPlanner::stmt_to_plan_with_annotations(
            table_provider,
            &build_eval_stmt(query),
            &build_query_engine_state(),
            None,
            native,
        )
        .await
    }

    for (query, reason) in [
        (
            "count_values(\"\", vector(1))",
            "data_free_root_has_no_labels",
        ),
        (
            "count_values(\"\", some_metric)",
            "root_has_no_output_labels",
        ),
    ] {
        let error = plan(query, false)
            .await
            .expect_err("an empty destination is not a label name");
        assert!(
            matches!(
                &error,
                crate::promql::error::Error::InvalidLabelName { label_name, .. }
                    if label_name.is_empty()
            ),
            "`{query}`: {error}"
        );
        assert!(
            error.to_string().contains("invalid label name \"\""),
            "`{query}` names the empty destination: {error}"
        );
        // The destination is what this route reads its output labels from, so an empty one is
        // refused before the label name is read.
        let native = plan(query, true)
            .await
            .expect_err("an empty destination leaves the route no output label");
        assert_eq!(reason, decline_reason(&native), "`{query}`: {native}");
    }
}

/// The engine state a frontend plans with when it owns the regions: the dist planner is what makes
/// a selector read through one source per region and puts a merge scan between them.
fn build_dist_query_engine_state() -> QueryEngineState {
    QueryEngineState::new(
        new_memory_catalog_manager().unwrap(),
        None,
        None,
        None,
        None,
        None,
        true,
        Plugins::default(),
        QueryOptions::default(),
    )
}

/// The plan of `query` over `provider` after the real analyzer ran, which is where the merge scan
/// boundaries are decided.
async fn analyzed_dist_plan(
    query: &str,
    provider: DfTableSourceProvider,
    state: QueryEngineState,
) -> LogicalPlan {
    let plan = PromPlanner::stmt_to_plan_with_annotations(
        provider,
        &build_eval_stmt(query),
        &state,
        None,
        true,
    )
    .await
    .unwrap();
    state.optimize_logical_plan(plan).unwrap()
}

/// Whether `plan` publishes frames that carry each series' own labels, the one form of evaluated
/// input a fused node reads above the merges.
fn publishes_explicit_frames(plan: &LogicalPlan) -> bool {
    SeriesFrameDeclaration::parse(plan.schema().as_arrow()).is_ok_and(|declaration| {
        declaration.labels() == datatypes::series::frame::FrameLabelMode::Explicit
    })
}

/// The compiled trees of the fused nodes whose inputs it cannot read, in plan order.
///
/// A node reads the scan it is bound to - which only exists where that scan is read - or the frames
/// its inputs publish. Anything else is a node no physical plan can build.
fn fused_nodes_with_an_unreadable_input(plan: &LogicalPlan) -> Vec<String> {
    let mut found = Vec::new();
    let mut pending = vec![plan];
    while let Some(plan) = pending.pop() {
        if let LogicalPlan::Extension(Extension { node }) = plan {
            if let Some(merge) = node
                .as_any()
                .downcast_ref::<crate::dist_plan::MergeScanLogicalPlan>()
            {
                // A merge scan hides the plan its regions run.
                pending.push(merge.input());
            }
            if let Some(fused) = node.as_any().downcast_ref::<FusedSeries>()
                && fused.children().iter().any(|child| {
                    !matches!(child, LogicalPlan::TableScan(_)) && !publishes_explicit_frames(child)
                })
            {
                found.push(fused.tree().to_string());
            }
        }
        pending.extend(plan.inputs());
    }
    found
}

/// A fused node the analyzer keeps above the merge reads the frames its inputs publish, so the
/// merge below it has to carry a raw series source; a node bound to its own region scan reads that
/// scan, and there is none above the merge.
///
/// A scalar broadcast drops the metadata labels, so the canonical pass collects the vector it
/// broadcasts over, and the subtree that reads across series is cut under that collection. Bound to
/// its own scan, that cut is one the analyzer refuses to place in the region - it reads across
/// series, while a region holds only its own - so the merge scan becomes its input, and its rows are
/// the table's columns rather than series frames: no physical plan can read them, and the statement
/// fails instead of answering every region's share as the whole answer.
#[tokio::test]
async fn distributed_cross_series_segments_read_the_frames_above_the_merge() {
    for (query, metadata_labels) in [
        ("scalar(some_metric) * vector(2)", false),
        ("vector(2) * scalar(some_metric)", false),
        ("scalar(some_metric) + vector(2)", false),
        // A name-dropping window over a table whose tag is a metadata label collects, which is what
        // makes the multiplication above it read across series.
        ("rate(some_metric[25m]) * 25 * 60", true),
        ("rate(some_metric[25m]) * 25 + 0", true),
    ] {
        let provider = if metadata_labels {
            let specs = vec![(
                (DEFAULT_SCHEMA_NAME.to_string(), "some_metric".to_string()),
                2,
                1,
            )];
            let tags = vec![vec!["job".to_string(), "__type__".to_string()]];
            build_test_table_provider_with_tsid_tag_names(&specs, &tags, None).await
        } else {
            build_native_fused_table_provider().await
        };
        let plan = analyzed_dist_plan(query, provider, build_dist_query_engine_state()).await;
        assert!(
            find_fused_series(&plan).is_some(),
            "`{query}` is still planned natively: {plan}"
        );
        let unreadable = fused_nodes_with_an_unreadable_input(&plan);
        assert!(
            unreadable.is_empty(),
            "`{query}`: a fused node was left with an input it cannot read: {unreadable:#?}\n{plan}"
        );
    }
}

/// Every `FusedSeries` stage the plan carries, outermost first.
fn fused_stages(plan: &LogicalPlan) -> Vec<&FusedSeries> {
    fn visit<'a>(plan: &'a LogicalPlan, stages: &mut Vec<&'a FusedSeries>) {
        if let LogicalPlan::Extension(Extension { node }) = plan
            && let Some(fused) = node.as_any().downcast_ref::<FusedSeries>()
        {
            stages.push(fused);
        }
        for input in plan.inputs() {
            visit(input, stages);
        }
    }
    let mut stages = Vec::new();
    visit(plan, &mut stages);
    stages
}

/// Every stage publishes the grid its parent binds for the input it feeds.
///
/// A frame declares the grid it is addressed on, and a parent that binds a different one refuses
/// the frame instead of reading it, so the two have to agree before either runs.
fn assert_stage_grids_agree(plan: &LogicalPlan, query: &str) {
    if let LogicalPlan::Extension(Extension { node }) = plan
        && let Some(fused) = node.as_any().downcast_ref::<FusedSeries>()
    {
        for (source_index, child) in fused.children().iter().enumerate() {
            let Some(stage) = find_fused_series(child) else {
                continue;
            };
            let bound = fused
                .tree()
                .root()
                .inputs()
                .into_iter()
                .find(|input| input.source_index == source_index)
                .unwrap_or_else(|| panic!("`{query}`: no input names source {source_index}"));
            let Some(declared) = bound
                .output
                .samples()
                .and_then(|schema| schema.eval_grid.as_ref())
            else {
                panic!(
                    "`{query}`: source {source_index} feeds a FusedSeries stage without a grid: {}",
                    plan.display_indent()
                );
            };
            assert_eq!(
                declared.spec(),
                stage.binding().grid.spec(),
                "`{query}`: the stage feeding source {source_index} has to publish the grid its \
                 parent binds"
            );
        }
    }
    for input in plan.inputs() {
        assert_stage_grids_agree(input, query);
    }
}

/// A nested subquery places its per-series prefix where its scan is, and the frame it hands up is
/// addressed on the subquery's grid.
///
/// Each statement root is placed: `absent_over_time` reads a vector as a whole, while
/// `days_in_month` and `clamp_max` answer per series but sit above a subquery window whose input
/// is not an `Input`, and such a window may receive fragments of one label set. Cutting the prefix
/// inside the window keeps the scan width, and the statement's grid cannot address that prefix,
/// because the prefix answers on the subquery's grid.
///
/// A scan whose tags carry `__type__` and `__unit__` keeps two series apart, so a window that
/// drops the name cannot prove its series distinct and the statement gathers. Each per-series
/// prefix becomes a stage of its own, and the canonical boundary a rewrite needs becomes one too:
/// the pieces of one label set have to be collected before the window above them folds.
#[tokio::test]
async fn native_subquery_frame_placement_publishes_on_the_subquery_grid() {
    let metadata_specs = vec![(
        (DEFAULT_SCHEMA_NAME.to_string(), "m_meta".to_string()),
        3,
        1,
    )];
    let metadata_tags = vec![vec![
        "tag_0".to_string(),
        "__type__".to_string(),
        "__unit__".to_string(),
    ]];
    for (query_metric, metadata_tagged) in [("m", false), ("m_meta", true)] {
        let mut queries = vec![
            (
                format!("days_in_month(min_over_time((idelta({query_metric}[1m]))[1m:1m]))"),
                60_000,
            ),
            (
                format!("clamp_max(sum_over_time(acos({query_metric})[90s:30s]),10)"),
                30_000,
            ),
        ];
        if metadata_tagged {
            queries.extend([
                (
                    format!("absent_over_time(rate({query_metric}[5m])[5m:1m])"),
                    60_000,
                ),
                (
                    format!("max_over_time(avg_over_time({query_metric}[1m:1m])[5m:10s])"),
                    10_000,
                ),
                (
                    format!("max_over_time(rate({query_metric}[5m])[5m:])"),
                    60_000,
                ),
            ]);
        } else {
            // A metric neither fixture holds answers the same typed empty input, so the shape is
            // checked once rather than under both fixtures.
            queries.push((
                "absent_over_time(rate(nonexistent[5m])[5m:])".to_string(),
                60_000,
            ));
        }
        for (query, subquery_step_ms) in queries {
            let provider = if metadata_tagged {
                build_test_table_provider_with_tsid_tag_names(&metadata_specs, &metadata_tags, None)
                    .await
            } else {
                build_test_table_provider_with_options(
                    &[(DEFAULT_SCHEMA_NAME.to_string(), query_metric.to_string())],
                    1,
                    1,
                    vec![],
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                    ConcreteDataType::float64_datatype(),
                    NATIVE_ENGINE,
                )
                .await
            };
            let plan = PromPlanner::stmt_to_plan_with_annotations(
                provider,
                &build_eval_stmt(&query),
                &build_query_engine_state(),
                None,
                true,
            )
            .await
            .unwrap_or_else(|error| panic!("`{query}` has to answer natively: {error}"));
            let stages = fused_stages(&plan);
            if metadata_tagged {
                assert!(
                    stages.iter().any(|stage| stage.is_canonical_producer()),
                    "`{query}` collects the pieces of a label set at a canonical boundary: {}",
                    plan.display_indent()
                );
            }
            // The statement evaluates every 5 s, so a stage on another step is one the cut placed.
            assert_eq!(
                5_000,
                stages[0].binding().grid.spec().step_ms,
                "`{query}` answers on the statement grid: {}",
                plan.display_indent()
            );
            assert!(
                stages
                    .iter()
                    .any(|stage| stage.binding().grid.spec().step_ms == subquery_step_ms),
                "`{query}` publishes a stage on the subquery's {subquery_step_ms}ms grid: {}",
                plan.display_indent()
            );
            assert_stage_grids_agree(&plan, &query);
        }
    }
}

/// A pointwise parent of a two-input match stays in the fused segment that matches.
///
/// The match runs over the scans of two inputs and publishes frames; a scalar broadcast over its
/// answer reads the same rows pointwise. Cutting it into a stage of its own adds a boundary that
/// gathers nothing.
#[tokio::test]
async fn native_scalar_broadcast_of_a_match_stays_in_its_segment() {
    let tables = [
        (DEFAULT_SCHEMA_NAME.to_string(), "a".to_string()),
        (DEFAULT_SCHEMA_NAME.to_string(), "b".to_string()),
    ];
    let query = "(a / b) * 100";
    let provider = build_test_table_provider_with_tsid(&tables, 2, 1).await;
    let plan = build_native_fused_plan_with_provider(query, true, provider).await;
    let stages = fused_stages(&plan);
    let root = stages
        .first()
        .unwrap_or_else(|| panic!("`{query}` answers natively: {}", plan.display_indent()));
    let NativeExpr::Binary { left, .. } = &root.tree().root().expr else {
        panic!(
            "`{query}` broadcasts a scalar over the match: {}",
            root.tree()
        );
    };
    assert!(
        matches!(left.expr, NativeExpr::Binary { .. }),
        "`{query}` broadcasts a scalar over the match in the segment that matches: {}",
        plan.display_indent()
    );
}

/// The region hint reads the plan the native planner emits for a bare instant selector: a `Row`
/// root with the planner's time predicate, and for a grouped single instant under the planner's
/// regional `Partial` aggregate. A multi-point evaluation keeps no row selector.
#[tokio::test]
async fn native_instant_region_scan_hint_sets_last_row_for_the_planned_scan() {
    use crate::dummy_catalog::DummyTableProvider;
    use crate::optimizer::scan_hint::ScanHintRule;
    use crate::optimizer::test_util::mock_table_provider;
    use datafusion::common::tree_node::{Transformed, TreeNode};
    use datafusion_optimizer::{OptimizerContext, OptimizerRule};
    use store_api::storage::{RegionId, TimeSeriesRowSelector};

    let provider = || {
        build_one_native_table(
            MemoryCatalogManager::with_default_setup(),
            vec![
                ColumnSchema::new("k0", ConcreteDataType::string_datatype(), true),
                ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                )
                .with_time_index(true),
                ColumnSchema::new("v0", ConcreteDataType::float64_datatype(), true),
            ],
            vec![0],
            vec![2],
            NATIVE_ENGINE,
        )
    };
    let to_region = |plan: LogicalPlan, provider: Arc<DummyTableProvider>| {
        plan.transform_down(|node| match node {
            LogicalPlan::TableScan(mut scan) => {
                scan.source = Arc::new(DefaultTableSource::new(provider.clone()));
                Ok(Transformed::yes(LogicalPlan::TableScan(scan)))
            }
            node => Ok(Transformed::no(node)),
        })
        .unwrap()
        .data
    };
    let hinted_request = |plan: &LogicalPlan| {
        find_metric_physical_scan(plan)
            .expect("scan")
            .source
            .downcast_ref::<DefaultTableSource>()
            .expect("region source")
            .table_provider
            .downcast_ref::<DummyTableProvider>()
            .expect("region provider")
            .scan_request()
    };
    let instant_stmt = |query: &str| {
        let mut stmt = build_eval_stmt(query);
        stmt.end = stmt.start;
        stmt
    };
    for (label, stmt, grouped, single_point) in [
        ("instant", instant_stmt("some_metric"), false, true),
        ("range", build_eval_stmt("some_metric"), false, false),
        (
            "grouped sum by instant",
            instant_stmt("sum by (k0) (some_metric)"),
            true,
            true,
        ),
        (
            "grouped avg without instant",
            instant_stmt("avg without (k0) (some_metric)"),
            true,
            true,
        ),
        (
            "grouped range",
            build_eval_stmt("sum by (k0) (some_metric)"),
            true,
            false,
        ),
    ] {
        let plan = PromPlanner::stmt_to_plan_with_annotations(
            provider(),
            &stmt,
            &build_query_engine_state(),
            None,
            true,
        )
        .await
        .expect("native plan");
        let final_split = find_final_split(&plan);
        assert_eq!(
            grouped,
            final_split.is_some(),
            "{label}: the planner placement is preserved: {}",
            plan.display_indent()
        );
        let series = match final_split {
            Some(final_node) => {
                let partial = partial_below(final_node)
                    .unwrap_or_else(|| panic!("{label}: final split without a partial producer"));
                assert!(
                    matches!(
                        partial.format(),
                        promql::extension_plan::FusedOutputFormat::SeriesFrame
                    ),
                    "{label}: the partial producer exports aggregate state"
                );
                assert!(
                    matches!(partial.children(), [LogicalPlan::TableScan(_)]),
                    "{label}: the partial producer reads the planned scan"
                );
                partial
            }
            None => find_fused_series(&plan).expect("fused selector"),
        };
        let op = if grouped {
            let NativeExpr::Aggregate { input, op } = &series.tree().root().expr else {
                panic!(
                    "{label}: partial producer root is not an aggregate: {}",
                    series.tree()
                );
            };
            assert_eq!(AggregateStage::Partial, op.stage, "{label}");
            let NativeExpr::Instant {
                input: selector,
                op,
            } = &input.expr
            else {
                panic!(
                    "{label}: partial aggregate does not read an instant selector: {}",
                    series.tree()
                );
            };
            assert!(
                matches!(&selector.expr, NativeExpr::Input(_)),
                "{label}: the instant selector reads the scan input: {}",
                series.tree()
            );
            op
        } else {
            let NativeExpr::Instant { op, .. } = &series.tree().root().expr else {
                panic!("{label}: not an instant selector");
            };
            op
        };
        assert_eq!(
            if grouped {
                promql::native::plan::InstantValue::Sample
            } else {
                promql::native::plan::InstantValue::Row
            },
            op.value,
            "{label}"
        );
        assert_eq!(
            single_point,
            series.binding().grid.spec().len == 1,
            "{label}"
        );
        if single_point {
            let time = |value| lit(ScalarValue::TimestampMillisecond(Some(value), None));
            assert_eq!(
                vec![col("ts").gt(time(-1000)).and(col("ts").lt_eq(time(0)))],
                find_metric_physical_scan(&plan).expect("scan").filters,
                "{label}"
            );
        }
        let region = Arc::new(mock_table_provider(RegionId::new(1, 1)));
        let rewritten = ScanHintRule
            .rewrite(
                to_region(plan, region.clone()),
                &OptimizerContext::default(),
            )
            .unwrap()
            .data;
        let expected = single_point.then_some(TimeSeriesRowSelector::LastRow { after_merge: true });
        assert_eq!(
            expected,
            hinted_request(&rewritten).series_row_selector,
            "{label}"
        );
        assert_eq!(None, region.scan_request().series_row_selector, "{label}");
    }
}

/// The distributed frontend state with a one-region route for the fixture's physical table, so the
/// planner's whole-series ownership proof can be made.
async fn dist_query_engine_state_with_single_region(
    catalog_manager: CatalogManagerRef,
    physical_table: TableInfo,
) -> QueryEngineState {
    let route = RegionRoute {
        region: Region {
            id: RegionId::new(physical_table.table_id(), 1),
            ..Default::default()
        },
        ..Default::default()
    };
    dist_query_engine_state_with_routes(catalog_manager, physical_table, vec![route]).await
}

/// The distributed frontend state with one region per partition expression on the fixture's
/// physical table, so the ownership proof reads the route expressions and physical metadata.
async fn dist_query_engine_state_with_partitioned_regions(
    catalog_manager: CatalogManagerRef,
    physical_table: TableInfo,
    partition_expressions: Vec<PartitionExpr>,
) -> QueryEngineState {
    let routes = partition_expressions
        .into_iter()
        .enumerate()
        .map(|(index, expression)| RegionRoute {
            region: Region {
                id: RegionId::new(physical_table.table_id(), index as u32 + 1),
                partition_expr: expression.as_json_str().unwrap(),
                ..Default::default()
            },
            ..Default::default()
        })
        .collect();
    dist_query_engine_state_with_routes(catalog_manager, physical_table, routes).await
}

async fn dist_query_engine_state_with_routes(
    catalog_manager: CatalogManagerRef,
    physical_table: TableInfo,
    routes: Vec<RegionRoute>,
) -> QueryEngineState {
    let backend = Arc::new(MemoryKvBackend::default());
    let metadata_manager = TableMetadataManager::new(backend.clone());
    metadata_manager
        .create_table_metadata(
            physical_table.clone(),
            TableRouteValue::physical(routes),
            HashMap::new(),
        )
        .await
        .unwrap();
    let table_route_cache = Arc::new(new_table_route_cache(
        "native_discovered_split_routes".to_string(),
        CacheBuilder::new(16).build(),
        backend.clone(),
    ));
    let partition_info_cache = Arc::new(new_partition_info_cache(
        "native_discovered_split_partitions".to_string(),
        CacheBuilder::new(16).build(),
        table_route_cache.clone(),
    ));
    let partition_rule_manager = Arc::new(PartitionRuleManager::new(
        backend,
        table_route_cache,
        partition_info_cache,
    ));
    QueryEngineState::new(
        catalog_manager,
        Some(partition_rule_manager),
        None,
        None,
        None,
        None,
        true,
        Plugins::default(),
        QueryOptions::default(),
    )
}

/// A fold over a discovered selector splits per discovered metric: each metric-bound `Partial`
/// runs on the regions of its own bare scan, the frontend concatenates their state frames without
/// deduplicating them, and one `Final` folds the groups. The state `Union` stays above the regions;
/// a regex discovering one metric feeds the `Final` from its one `Partial` without a `Union`.
#[tokio::test]
async fn native_discovered_selector_aggregate_runs_a_partial_per_metric_on_the_regions() {
    for (query, grouped, single_metric) in [
        (r#"sum({__name__=~"alpha_total|beta_total"})"#, false, false),
        (
            r#"sum by (job) ({__name__=~"alpha_total|beta_total"})"#,
            true,
            false,
        ),
        (r#"sum({__name__=~"alpha_total"})"#, false, true),
        (r#"sum(abs({__name__=~"alpha_total"}))"#, false, true),
        (r#"sum(rate({__name__=~"alpha_total"}[5m]))"#, false, true),
        (r#"sum(2 * {__name__=~"alpha_total"})"#, false, true),
        (r#"sum(timestamp({__name__=~"alpha_total"}))"#, false, true),
        (
            r#"sum(label_replace({__name__=~"alpha_total"}, "__unit__", "seconds", "job", "(.*)"))"#,
            false,
            true,
        ),
        (
            r#"sum(label_replace({__name__=~"alpha_total|beta_total"}, "__unit__", "seconds", "job", "(.*)"))"#,
            false,
            false,
        ),
    ] {
        let (provider, catalog_manager, physical_table) =
            metric_discovery_provider_with_catalog(&["alpha_total", "beta_total"], "job").await;
        let state =
            dist_query_engine_state_with_single_region(catalog_manager, physical_table).await;
        let plan = PromPlanner::stmt_to_plan_with_annotations(
            provider,
            &build_eval_stmt(query),
            &state,
            None,
            true,
        )
        .await
        .unwrap_or_else(|error| panic!("`{query}` plans natively: {error}"));
        let display = plan.display_indent().to_string();
        let expression = parser::parse(query).unwrap().to_string();
        let mut expected = vec!["timestamp".to_string(), expression];
        if grouped {
            expected.push("job".to_string());
        }
        expected.push(METRIC_NAME.to_string());
        assert_eq!(
            expected,
            plan.schema()
                .fields()
                .iter()
                .map(|field| field.name().clone())
                .collect::<Vec<_>>(),
            "`{query}` declares the whole statement layout: {display}"
        );
        let final_node = find_final_split(&plan)
            .unwrap_or_else(|| panic!("`{query}` must split into Partial and Final: {display}"));
        let partial_nodes: Vec<&FusedSeries> = if single_metric {
            let [child] = final_node.children() else {
                panic!("`{query}`: a single discovered metric keeps no state union: {display}");
            };
            assert!(
                !matches!(child, LogicalPlan::Union(_)),
                "`{query}`: a single discovered metric keeps no state union: {display}"
            );
            assert_eq!(
                2,
                fused_stages(&plan).len(),
                "`{query}`: one Partial and one Final: {display}"
            );
            let LogicalPlan::Extension(extension) = child else {
                panic!("`{query}`: a state producer is a fused node: {display}");
            };
            let partial = extension
                .node
                .as_any()
                .downcast_ref::<FusedSeries>()
                .unwrap_or_else(|| {
                    panic!("`{query}`: the state producer is not a fused node: {display}")
                });
            vec![partial]
        } else {
            let [LogicalPlan::Union(union)] = final_node.children() else {
                panic!("`{query}`: the states are concatenated above the regions: {display}");
            };
            assert_eq!(
                2,
                union.inputs.len(),
                "`{query}`: one state per discovered metric: {display}"
            );
            union
                .inputs
                .iter()
                .map(|child| {
                    let LogicalPlan::Extension(extension) = child.as_ref() else {
                        panic!("`{query}`: a state producer is a fused node: {display}");
                    };
                    extension
                        .node
                        .as_any()
                        .downcast_ref::<FusedSeries>()
                        .unwrap_or_else(|| {
                            panic!("`{query}`: the state producer is not a fused node: {display}")
                        })
                })
                .collect()
        };
        let mut metrics = Vec::new();
        let mut labels = Vec::new();
        for partial in partial_nodes {
            assert!(
                matches!(&partial.tree().root().expr, NativeExpr::Aggregate { op, .. } if op.stage == AggregateStage::Partial),
                "`{query}`: the producer exports Partial state: {display}"
            );
            metrics.push(
                partial
                    .binding()
                    .metric_name
                    .as_deref()
                    .map(|metric| metric.to_string()),
            );
            let [LogicalPlan::TableScan(scan)] = partial.children() else {
                panic!("`{query}`: the producer reads its bare scan: {display}");
            };
            assert_eq!("phy", scan.table_name.table(), "`{query}`: {display}");
            labels = partial.binding().tags.clone();
        }
        assert_eq!(
            if single_metric {
                vec![Some("alpha_total".to_string())]
            } else {
                vec![
                    Some("alpha_total".to_string()),
                    Some("beta_total".to_string()),
                ]
            },
            metrics,
            "`{query}`: each producer names the metric it reads: {display}"
        );
        assert!(
            labels.iter().any(|tag| tag == METRIC_NAME),
            "`{query}`: the frames keep the name until the fold: {display}"
        );
        assert!(
            labels.iter().any(|tag| tag == "job"),
            "`{query}`: the frames keep the labels until the fold: {display}"
        );

        let config = state.session_state().config_options().clone();
        let analyzed = state
            .session_state()
            .analyzer()
            .rules
            .iter()
            .find(|rule| rule.name() == "DistPlannerAnalyzer")
            .expect("the distributed planner is a rule of this state")
            .analyze(plan, &config)
            .unwrap();
        let analyzed_display = analyzed.display_indent().to_string();
        let final_analyzed = find_final_split(&analyzed).unwrap_or_else(|| {
            panic!("`{query}`: the final split survives the analyzer: {analyzed_display}")
        });
        let region_children: Vec<&LogicalPlan> = if single_metric {
            let [child] = final_analyzed.children() else {
                panic!(
                    "`{query}`: a single discovered metric keeps no state union: {analyzed_display}"
                );
            };
            assert!(
                !matches!(child, LogicalPlan::Union(_)),
                "`{query}`: a single discovered metric keeps no state union: {analyzed_display}"
            );
            vec![child]
        } else {
            let [LogicalPlan::Union(state_union)] = final_analyzed.children() else {
                panic!("`{query}`: the state union stays on the frontend: {analyzed_display}");
            };
            state_union
                .inputs
                .iter()
                .map(|child| child.as_ref())
                .collect()
        };
        for child in region_children {
            let LogicalPlan::Extension(extension) = child else {
                panic!("`{query}`: a region producer is a merge scan: {analyzed_display}");
            };
            let merge_scan = extension
                .node
                .as_any()
                .downcast_ref::<crate::dist_plan::MergeScanLogicalPlan>()
                .unwrap_or_else(|| {
                    panic!(
                        "`{query}`: each partial runs in its metric's regions: {analyzed_display}"
                    )
                });
            assert!(
                !matches!(merge_scan.input(), LogicalPlan::Union(_))
                    && !merge_scan
                        .input()
                        .inputs()
                        .iter()
                        .any(|input| matches!(input, LogicalPlan::Union(_))),
                "`{query}`: no state union crosses into a region: {analyzed_display}"
            );
            let partial = find_fused_series(merge_scan.input()).unwrap_or_else(|| {
                panic!("`{query}`: the region runs the partial producer: {analyzed_display}")
            });
            assert!(
                matches!(&partial.tree().root().expr, NativeExpr::Aggregate { op, .. } if op.stage == AggregateStage::Partial),
                "`{query}`: the region runs the Partial stage: {analyzed_display}"
            );
        }
    }
}

/// A discovered selector answers one frame per metric it names, so a region cannot rank it as a
/// candidate: the regions evaluate the selector prefix and the statement ranks their frames.
///
/// The candidate the dist planner moves below a merge scan stands on a bare scan of one named
/// metric. A `topk` over a discovered selector that was admitted as a candidate published a `Union`
/// of per-metric producers instead, which no pairing proof matches: the analyzed plan left a
/// row-wise merge scan under the ranking and physical planning refused that node.
///
/// A `rate` drops the metric name, so the two discovered metrics can agree on every remaining
/// label: its frames are collected into canonical label sets before the ranking reads them, while a
/// selector that keeps the name ranks the per-metric producers directly.
#[tokio::test]
async fn native_discovered_selector_ranking_stays_in_the_frontend() {
    for (query, canonical_boundary) in [
        (r#"topk(1, {__name__=~"alpha_total|beta_total"})"#, false),
        (
            r#"sum(topk(1, {__name__=~"alpha_total|beta_total"}))"#,
            false,
        ),
        (
            r#"topk(1, rate({__name__=~"alpha_total|beta_total"}[5m]))"#,
            true,
        ),
    ] {
        let (provider, catalog_manager, physical_table) =
            metric_discovery_provider_with_catalog(&["alpha_total", "beta_total"], "job").await;
        let state =
            dist_query_engine_state_with_single_region(catalog_manager, physical_table).await;
        let plan = PromPlanner::stmt_to_plan_with_annotations(
            provider,
            &build_eval_stmt(query),
            &state,
            None,
            true,
        )
        .await
        .unwrap_or_else(|error| panic!("`{query}` plans natively: {error}"));
        let config = state.session_state().config_options().clone();
        let analyzed = state
            .session_state()
            .analyzer()
            .rules
            .iter()
            .find(|rule| rule.name() == "DistPlannerAnalyzer")
            .expect("the distributed planner is a rule of this state")
            .analyze(plan, &config)
            .unwrap();
        let analyzed_display = analyzed.display_indent().to_string();
        for fused in fused_stages(&analyzed) {
            assert!(
                !promql::native::plan::isolated_candidate_ranking(fused.tree().root()),
                "`{query}`: no region ranks a whole discovered selector: {analyzed_display}"
            );
        }
        // The ranking reads the frames the producers above the regions publish, and the two
        // discovered metrics reach those producers as one cut. A window that drops the name has its
        // frames collected into canonical label sets first, so its ranking reads that collection
        // over the cut.
        let ranks_a_frame = |fused: &FusedSeries| {
            fused.tree().root().any(&|node| {
                matches!(&node.expr, NativeExpr::Vector { op: BoundVectorOp::TopK { .. }, input }
                    if matches!(input.expr, NativeExpr::Input(_)))
            })
        };
        let ranking = fused_stages(&analyzed)
            .into_iter()
            .find(|fused| ranks_a_frame(fused))
            .unwrap_or_else(|| {
                panic!("`{query}`: the ranking stays on the frontend: {analyzed_display}")
            });
        let producers = if canonical_boundary {
            let [child] = ranking.children() else {
                panic!("`{query}`: the ranking reads one canonical merge: {analyzed_display}");
            };
            let LogicalPlan::Extension(extension) = child else {
                panic!("`{query}`: the ranking reads a canonical merge: {analyzed_display}");
            };
            let merge = extension
                .node
                .as_any()
                .downcast_ref::<FusedSeries>()
                .unwrap_or_else(|| {
                    panic!("`{query}`: the canonical merge is a fused stage: {analyzed_display}")
                });
            assert!(
                merge.is_canonical_producer(),
                "`{query}`: the window's frames are collected into canonical label sets: {analyzed_display}"
            );
            let [producers] = merge.children() else {
                panic!(
                    "`{query}`: the canonical merge reads the two per-metric producers: {analyzed_display}"
                );
            };
            producers
        } else {
            let [producers] = ranking.children() else {
                panic!("`{query}`: the ranking reads one cut of producers: {analyzed_display}");
            };
            producers
        };
        assert!(
            matches!(producers, LogicalPlan::Union(_)),
            "`{query}`: each discovered metric keeps its own producer: {analyzed_display}"
        );
        let (merges, _) = merge_scans_and_redeclarations(&analyzed);
        assert_eq!(
            2, merges,
            "`{query}`: each discovered metric reads its own region: {analyzed_display}"
        );
    }
}

/// The whole-series route proof covers physical partition columns that are not tags: a tag one
/// discovered metric lacks (read as NULL) and the hidden `__table_id`, `__tsid` keys. Each
/// metric-bound `Partial` still runs on the regions and reads its own bare scan.
#[tokio::test]
async fn native_discovered_selector_split_runs_on_regions_over_untagged_partition_keys() {
    let query = r#"sum({__name__=~"alpha_total|beta_total"})"#;
    let specs = vec![
        (
            (DEFAULT_SCHEMA_NAME.to_string(), "alpha_total".to_string()),
            1,
            1,
        ),
        (
            (DEFAULT_SCHEMA_NAME.to_string(), "beta_total".to_string()),
            1,
            1,
        ),
    ];
    let times = vec!["timestamp".to_string(); 2];
    for (partition, tag_names, partition_keys, expressions) in [
        (
            "a missing tag reads NULL",
            vec![
                vec!["job".to_string()],
                vec!["job".to_string(), "site".to_string()],
            ],
            vec![3usize],
            vec![
                partition_col("site").lt(Value::String("m".into())),
                partition_col("site").gt_eq(Value::String("m".into())),
            ],
        ),
        (
            "the hidden __table_id, __tsid keys",
            vec![vec!["job".to_string()], vec!["job".to_string()]],
            vec![0usize, 1],
            vec![
                partition_col(DATA_SCHEMA_TABLE_ID_COLUMN_NAME)
                    .lt(Value::UInt32(1024))
                    .and(partition_col(DATA_SCHEMA_TSID_COLUMN_NAME).lt(Value::UInt64(2))),
                PartitionExpr::new(
                    Operand::Expr(
                        partition_col(DATA_SCHEMA_TABLE_ID_COLUMN_NAME).gt_eq(Value::UInt32(1024)),
                    ),
                    RestrictedOp::Or,
                    Operand::Expr(
                        partition_col(DATA_SCHEMA_TSID_COLUMN_NAME).gt_eq(Value::UInt64(2)),
                    ),
                ),
            ],
        ),
    ] {
        let (provider, catalog_manager, physical_table) =
            build_test_table_provider_with_tsid_tag_fields_and_ctx(
                &specs,
                &tag_names,
                None,
                &times,
                partition_keys,
                QueryContext::arc(),
                false,
            )
            .await;
        let state = dist_query_engine_state_with_partitioned_regions(
            catalog_manager,
            physical_table,
            expressions,
        )
        .await;
        let plan = PromPlanner::stmt_to_plan_with_annotations(
            provider,
            &build_eval_stmt(query),
            &state,
            None,
            true,
        )
        .await
        .unwrap_or_else(|error| panic!("{partition}: `{query}` plans natively: {error}"));
        let display = plan.display_indent().to_string();
        let final_node = find_final_split(&plan)
            .unwrap_or_else(|| panic!("{partition}: `{query}` splits: {display}"));
        let [LogicalPlan::Union(union)] = final_node.children() else {
            panic!("{partition}: one Partial state per metric stays above the merge: {display}");
        };
        assert_eq!(
            2,
            union.inputs.len(),
            "{partition}: one state per discovered metric: {display}"
        );
        let mut metrics = Vec::new();
        for child in &union.inputs {
            let LogicalPlan::Extension(extension) = child.as_ref() else {
                panic!("{partition}: a state producer is a fused node: {display}");
            };
            let partial = extension
                .node
                .as_any()
                .downcast_ref::<FusedSeries>()
                .unwrap_or_else(|| {
                    panic!("{partition}: the state producer is a fused node: {display}")
                });
            assert!(
                matches!(&partial.tree().root().expr, NativeExpr::Aggregate { op, .. } if op.stage == AggregateStage::Partial),
                "{partition}: the region runs the Partial stage: {display}"
            );
            let [LogicalPlan::TableScan(scan)] = partial.children() else {
                panic!("{partition}: the Partial reads its bare scan: {display}");
            };
            assert_eq!("phy", scan.table_name.table(), "{partition}: {display}");
            metrics.push(
                partial
                    .binding()
                    .metric_name
                    .as_deref()
                    .unwrap_or_default()
                    .to_string(),
            );
        }
        metrics.sort();
        assert_eq!(
            vec!["alpha_total".to_string(), "beta_total".to_string()],
            metrics,
            "{partition}: each producer names its metric: {display}"
        );
    }
}

/// Time and non-key partitions may split a series, so the frontend Partial must read the
/// shared raw source with both metric names restored.
#[tokio::test]
async fn native_discovered_selector_split_keeps_original_route_for_split_series_routes() {
    let query = r#"sum({__name__=~"alpha_total|beta_total"})"#;
    let specs = vec![
        (
            (DEFAULT_SCHEMA_NAME.to_string(), "alpha_total".to_string()),
            1,
            1,
        ),
        (
            (DEFAULT_SCHEMA_NAME.to_string(), "beta_total".to_string()),
            1,
            1,
        ),
    ];
    let tag_names = vec![vec!["job".to_string()], vec!["job".to_string()]];
    let times = vec!["timestamp".to_string(); 2];
    for (partition, partition_keys, expressions) in [
        (
            "time index",
            vec![3usize],
            vec![
                partition_col("timestamp")
                    .lt(Value::Timestamp(Timestamp::new_millisecond(150_000))),
                partition_col("timestamp")
                    .gt_eq(Value::Timestamp(Timestamp::new_millisecond(150_000))),
            ],
        ),
        (
            "non-key value column",
            vec![4usize],
            vec![
                partition_col("field_0").lt(Value::Float64(0.0.into())),
                partition_col("field_0").gt_eq(Value::Float64(0.0.into())),
            ],
        ),
    ] {
        let (provider, catalog_manager, physical_table) =
            build_test_table_provider_with_tsid_tag_fields_and_ctx(
                &specs,
                &tag_names,
                None,
                &times,
                partition_keys,
                QueryContext::arc(),
                false,
            )
            .await;
        let state = dist_query_engine_state_with_partitioned_regions(
            catalog_manager,
            physical_table,
            expressions,
        )
        .await;
        let plan = PromPlanner::stmt_to_plan_with_annotations(
            provider,
            &build_eval_stmt(query),
            &state,
            None,
            true,
        )
        .await
        .unwrap_or_else(|error| panic!("{partition}: `{query}` plans natively: {error}"));
        let display = plan.display_indent().to_string();
        let final_node = find_final_split(&plan)
            .unwrap_or_else(|| panic!("{partition}: `{query}` splits: {display}"));
        assert!(
            matches!(&final_node.tree().root().expr, NativeExpr::Aggregate { op, .. } if op.stage == AggregateStage::Final),
            "{partition}: `{query}` folds the Partial state: {display}"
        );
        let partial = partial_below(final_node).unwrap_or_else(|| {
            panic!("{partition}: `{query}` keeps a frontend Partial: {display}")
        });
        assert!(
            matches!(&partial.tree().root().expr, NativeExpr::Aggregate { op, .. } if op.stage == AggregateStage::Partial),
            "{partition}: `{query}` exports Partial state: {display}"
        );
        let [LogicalPlan::Extension(extension)] = partial.children() else {
            panic!("{partition}: `{query}` must fold one shared raw source: {display}");
        };
        let source = extension
            .node
            .as_any()
            .downcast_ref::<RawSeriesSource>()
            .unwrap();
        assert_eq!(
            source.bindings(),
            &[
                (1024, Arc::from("alpha_total")),
                (1025, Arc::from("beta_total"))
            ],
            "{partition}: `{query}` restores both metric names before folding: {display}"
        );
    }
}

/// Without a route proof, the frontend Partial folds a single shared raw source rather than
/// binding a regional Partial to a bare scan.
#[tokio::test]
async fn native_discovered_selector_aggregate_keeps_the_original_route_without_ownership() {
    for query in [
        r#"sum({__name__=~"alpha_total|beta_total"})"#,
        r#"sum by (job) ({__name__=~"alpha_total|beta_total"})"#,
    ] {
        let (provider, _, _) =
            metric_discovery_provider_with_catalog(&["alpha_total", "beta_total"], "job").await;
        let plan = PromPlanner::stmt_to_plan_with_annotations(
            provider,
            &build_eval_stmt(query),
            &build_dist_query_engine_state(),
            None,
            true,
        )
        .await
        .unwrap_or_else(|error| panic!("`{query}` plans natively: {error}"));
        let display = plan.display_indent().to_string();
        let final_node = find_final_split(&plan)
            .unwrap_or_else(|| panic!("`{query}` must split into Partial and Final: {display}"));
        assert!(
            matches!(&final_node.tree().root().expr, NativeExpr::Aggregate { op, .. } if op.stage == AggregateStage::Final),
            "`{query}` folds the Partial state: {display}"
        );
        let partial = partial_below(final_node)
            .unwrap_or_else(|| panic!("`{query}` keeps a frontend Partial: {display}"));
        assert!(
            matches!(&partial.tree().root().expr, NativeExpr::Aggregate { op, .. } if op.stage == AggregateStage::Partial),
            "`{query}` exports Partial state: {display}"
        );
        let [LogicalPlan::Extension(extension)] = partial.children() else {
            panic!("`{query}` must fold one shared raw source: {display}");
        };
        let source = extension
            .node
            .as_any()
            .downcast_ref::<RawSeriesSource>()
            .unwrap();
        assert_eq!(
            source.bindings(),
            &[
                (1024, Arc::from("alpha_total")),
                (1025, Arc::from("beta_total"))
            ],
            "`{query}` restores both metric names before folding: {display}"
        );
    }
}
