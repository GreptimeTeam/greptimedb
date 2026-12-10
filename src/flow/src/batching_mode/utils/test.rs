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

use std::collections::BTreeMap;
use std::sync::Arc;

use catalog::RegisterTableRequest;
use common_function::aggrs::approximate::avg::AvgState;
use common_query::OutputData;
use common_recordbatch::recordbatch::merge_record_batches;
use common_recordbatch::{RecordBatch, util};
use common_time::Timestamp;
use datafusion_common::ScalarValue;
use datafusion_expr::{GroupingSet, TableScanBuilder};
use datatypes::arrow::array::{Array, AsArray};
use datatypes::arrow::datatypes::{Float64Type, Int64Type, UInt64Type};
use datatypes::prelude::{ConcreteDataType, MutableVector, Scalar, ScalarVectorBuilder, VectorRef};
use datatypes::schema::{ColumnSchema, Schema};
use datatypes::timestamp::TimestampMillisecond;
use datatypes::vectors::TimestampMillisecondVectorBuilder;
use pretty_assertions::assert_eq;
use query::query_engine::DefaultSerializer;
use session::context::QueryContext;
use substrait::{DFLogicalSubstraitConvertor, SubstraitPlan};
use table::test_util::MemTable;

use super::*;
use crate::batching_mode::BatchingModeOptions;
use crate::batching_mode::state::FilterExprInfo;
use crate::batching_mode::task::{BatchingTask, TaskArgs};
use crate::test_utils::create_test_query_engine;

fn u32_table(table_name: &str, columns: Vec<&str>, rows: usize) -> TableRef {
    let column_schemas = columns
        .iter()
        .map(|name| ColumnSchema::new(*name, ConcreteDataType::uint32_datatype(), false))
        .collect::<Vec<_>>();
    let vectors = columns
        .iter()
        .map(|_| Arc::new(<u32 as Scalar>::VectorType::from_vec(vec![1; rows])) as VectorRef)
        .collect::<Vec<_>>();
    let schema = Arc::new(Schema::new(column_schemas));
    let recordbatch = RecordBatch::new(schema, vectors).unwrap();
    MemTable::table(table_name, recordbatch)
}

fn single_row_u32_table(table_name: &str, columns: Vec<&str>) -> TableRef {
    u32_table(table_name, columns, 1)
}

fn empty_u32_table(table_name: &str, columns: Vec<&str>) -> TableRef {
    u32_table(table_name, columns, 0)
}

fn time_window_u32_table(table_name: &str) -> TableRef {
    let schema = Arc::new(Schema::new(vec![
        ColumnSchema::new(
            "time_window",
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
        )
        .with_time_index(true),
        ColumnSchema::new("number", ConcreteDataType::uint32_datatype(), true),
    ]));

    let mut time_window_builder = TimestampMillisecondVectorBuilder::with_capacity(1);
    time_window_builder.push(Some(TimestampMillisecond::new(0)));
    let recordbatch = RecordBatch::new(
        schema,
        vec![
            time_window_builder.to_vector_cloned(),
            Arc::new(<u32 as Scalar>::VectorType::from_vec(vec![1])) as VectorRef,
        ],
    )
    .unwrap();
    MemTable::table(table_name, recordbatch)
}

fn assert_same_logical_plan(actual: &LogicalPlan, expected: &LogicalPlan) {
    assert_eq!(
        format!("{}", expected.display_indent()),
        format!("{}", actual.display_indent())
    );
}

fn test_sink_scan(sink_table: TableRef, sink_table_name: &TableName) -> LogicalPlan {
    let table_provider = Arc::new(DfTableProviderAdapter::new(sink_table));
    let table_source = Arc::new(DefaultTableSource::new(table_provider));
    LogicalPlan::TableScan(
        TableScanBuilder::new(
            TableReference::Full {
                catalog: sink_table_name[0].clone().into(),
                schema: sink_table_name[1].clone().into(),
                table: sink_table_name[2].clone().into(),
            },
            table_source,
        )
        .build()
        .unwrap(),
    )
}

fn expected_left_join_rewrite(
    delta_plan: &LogicalPlan,
    sink_table: TableRef,
    sink_table_name: &TableName,
    delta_selected_exprs: Vec<Expr>,
    sink_selected_exprs: Vec<Expr>,
    join_keys: (Vec<Column>, Vec<Column>),
    projection_exprs: Vec<Expr>,
) -> LogicalPlan {
    expected_left_join_rewrite_with_sink_filter(
        delta_plan,
        sink_table,
        sink_table_name,
        delta_selected_exprs,
        sink_selected_exprs,
        None,
        join_keys,
        projection_exprs,
    )
}

#[allow(clippy::too_many_arguments)]
fn expected_left_join_rewrite_with_sink_filter(
    delta_plan: &LogicalPlan,
    sink_table: TableRef,
    sink_table_name: &TableName,
    delta_selected_exprs: Vec<Expr>,
    sink_selected_exprs: Vec<Expr>,
    sink_filter: Option<Expr>,
    join_keys: (Vec<Column>, Vec<Column>),
    projection_exprs: Vec<Expr>,
) -> LogicalPlan {
    let delta_alias = "__flow_delta";
    let sink_alias = "__flow_sink";
    let delta_selected = LogicalPlanBuilder::from(delta_plan.clone())
        .project(delta_selected_exprs)
        .unwrap()
        .alias(delta_alias)
        .unwrap()
        .build()
        .unwrap();
    let sink_scan = test_sink_scan(sink_table, sink_table_name);
    let sink_input = if let Some(predicate) = sink_filter {
        LogicalPlanBuilder::from(sink_scan)
            .filter(predicate)
            .unwrap()
            .build()
            .unwrap()
    } else {
        sink_scan
    };
    let sink_selected = LogicalPlanBuilder::from(sink_input)
        .project(sink_selected_exprs)
        .unwrap()
        .alias(sink_alias)
        .unwrap()
        .build()
        .unwrap();
    let joined = LogicalPlanBuilder::from(delta_selected)
        .join_detailed(
            sink_selected,
            JoinType::Left,
            join_keys,
            None,
            NullEquality::NullEqualsNull,
        )
        .unwrap()
        .build()
        .unwrap();
    LogicalPlanBuilder::from(joined)
        .project(projection_exprs)
        .unwrap()
        .build()
        .unwrap()
}

fn max_merge_expr(field_name: &str) -> Expr {
    let left = qualified_col("__flow_delta", field_name);
    let right = qualified_col("__flow_sink", field_name);
    when(is_null(right.clone()), left.clone())
        .when(left.clone().gt_eq(right.clone()), left)
        .otherwise(right)
        .unwrap()
        .alias(field_name)
}

fn sum_merge_expr(field_name: &str) -> Expr {
    let left = qualified_col("__flow_delta", field_name);
    let right = qualified_col("__flow_sink", field_name);
    when(is_null(left.clone()), right.clone())
        .when(is_null(right.clone()), left.clone())
        .otherwise(binary_expr(left, Operator::Plus, right))
        .unwrap()
        .alias(field_name)
}

async fn analyze_test_sql(sql: &str) -> IncrementalAggregateAnalysis {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let plan = sql_to_df_plan(ctx, query_engine, sql, false).await.unwrap();
    analyze_incremental_aggregate_plan(&plan).unwrap().unwrap()
}

async fn analyze_grouping_set_plan(
    make_grouping_set: impl FnOnce(Expr) -> GroupingSet,
) -> IncrementalAggregateAnalysis {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let plan = sql_to_df_plan(
        ctx,
        query_engine,
        "SELECT sum(number) AS number, ts FROM numbers_with_ts GROUP BY ts",
        false,
    )
    .await
    .unwrap();

    let LogicalPlan::Projection(projection) = plan else {
        panic!("expected projection over aggregate")
    };
    let LogicalPlan::Aggregate(aggregate) = projection.input.as_ref() else {
        panic!("expected aggregate below projection")
    };
    let group_expr = aggregate.group_expr[0].clone();
    let grouping_set_aggregate = datafusion_expr::logical_plan::Aggregate::try_new(
        aggregate.input.clone(),
        vec![Expr::GroupingSet(make_grouping_set(group_expr))],
        aggregate.aggr_expr.clone(),
    )
    .unwrap();
    let plan = LogicalPlan::Aggregate(grouping_set_aggregate);
    analyze_incremental_aggregate_plan(&plan).unwrap().unwrap()
}

fn assert_unsupported(analysis: &IncrementalAggregateAnalysis, reason: &str) {
    assert!(
        analysis
            .unsupported_exprs
            .iter()
            .any(|expr| expr.contains(reason)),
        "expected unsupported reason containing {reason:?}, got {:?}",
        analysis.unsupported_exprs
    );
    assert!(
        analysis.merge_columns.is_empty(),
        "unsupported analysis should disable merge columns"
    );
}

/// test if uppercase are handled correctly(with quote)
#[tokio::test]
async fn test_sql_plan_convert() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let old = r#"SELECT "NUMBER" FROM "UPPERCASE_NUMBERS_WITH_TS""#;
    let new = sql_to_df_plan(ctx.clone(), query_engine.clone(), old, false)
        .await
        .unwrap();
    let new_sql = df_plan_to_sql(&new).unwrap();

    assert_eq!(
        r#"SELECT "UPPERCASE_NUMBERS_WITH_TS"."NUMBER" FROM "UPPERCASE_NUMBERS_WITH_TS""#,
        new_sql
    );
}

#[tokio::test]
async fn test_add_filter() {
    let testcases = vec![
        (
            "SELECT number FROM numbers_with_ts GROUP BY number",
            "SELECT numbers_with_ts.number FROM numbers_with_ts WHERE (number > 4) GROUP BY numbers_with_ts.number",
        ),
        (
            "SELECT number FROM numbers_with_ts WHERE number < 2 OR number >10",
            "SELECT numbers_with_ts.number FROM numbers_with_ts WHERE ((numbers_with_ts.number < 2) OR (numbers_with_ts.number > 10)) AND (number > 4)",
        ),
        (
            "SELECT date_bin('5 minutes', ts) as time_window FROM numbers_with_ts GROUP BY time_window",
            "SELECT date_bin('5 minutes', numbers_with_ts.ts) AS time_window FROM numbers_with_ts WHERE (number > 4) GROUP BY date_bin('5 minutes', numbers_with_ts.ts)",
        ),
        // subquery
        (
            "SELECT number, time_window FROM (SELECT number, date_bin('5 minutes', ts) as time_window FROM numbers_with_ts GROUP BY time_window, number);",
            "SELECT numbers_with_ts.number, time_window FROM (SELECT numbers_with_ts.number, date_bin('5 minutes', numbers_with_ts.ts) AS time_window FROM numbers_with_ts WHERE (number > 4) GROUP BY date_bin('5 minutes', numbers_with_ts.ts), numbers_with_ts.number)",
        ),
        // complex subquery without alias
        (
            "SELECT sum(number), number, date_bin('5 minutes', ts) as time_window, bucket_name FROM (SELECT number, ts, case when number < 5 THEN 'bucket_0_5' when number >= 5 THEN 'bucket_5_inf' END as bucket_name FROM numbers_with_ts) GROUP BY number, time_window, bucket_name;",
            "SELECT sum(number), number, date_bin('5 minutes', ts) AS time_window, bucket_name FROM (SELECT numbers_with_ts.number, numbers_with_ts.ts, CASE WHEN (numbers_with_ts.number < 5) THEN 'bucket_0_5' WHEN (numbers_with_ts.number >= 5) THEN 'bucket_5_inf' END AS bucket_name FROM numbers_with_ts WHERE (number > 4)) GROUP BY number, date_bin('5 minutes', ts), bucket_name",
        ),
        // complex subquery alias
        (
            "SELECT sum(number), number, date_bin('5 minutes', ts) as time_window, bucket_name FROM (SELECT number, ts, case when number < 5 THEN 'bucket_0_5' when number >= 5 THEN 'bucket_5_inf' END as bucket_name FROM numbers_with_ts) as cte WHERE number > 1 GROUP BY number, time_window, bucket_name;",
            "SELECT sum(cte.number), cte.number, date_bin('5 minutes', cte.ts) AS time_window, cte.bucket_name FROM (SELECT numbers_with_ts.number, numbers_with_ts.ts, CASE WHEN (numbers_with_ts.number < 5) THEN 'bucket_0_5' WHEN (numbers_with_ts.number >= 5) THEN 'bucket_5_inf' END AS bucket_name FROM numbers_with_ts WHERE (number > 4)) AS cte WHERE (cte.number > 1) GROUP BY cte.number, date_bin('5 minutes', cte.ts), cte.bucket_name",
        ),
    ];
    use datafusion_expr::{col, lit};
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();

    for (before, after) in testcases {
        let sql = before;
        let plan = sql_to_df_plan(ctx.clone(), query_engine.clone(), sql, false)
            .await
            .unwrap();

        let mut add_filter = AddFilterRewriter::new(col("number").gt(lit(4u32)));
        let plan = plan.rewrite(&mut add_filter).unwrap().data;
        let new_sql = df_plan_to_sql(&plan).unwrap();
        assert_eq!(after, new_sql);
    }
}

#[tokio::test]
async fn test_add_auto_column_rewriter() {
    let testcases = vec![
        // add update_at
        (
            "SELECT number FROM numbers_with_ts",
            Ok("SELECT numbers_with_ts.number, now() AS ts FROM numbers_with_ts"),
            vec![
                ColumnSchema::new("number", ConcreteDataType::int32_datatype(), true),
                ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                )
                .with_time_index(true),
            ],
        ),
        // add ts placeholder
        (
            "SELECT number FROM numbers_with_ts",
            Ok(
                "SELECT numbers_with_ts.number, CAST('1970-01-01 00:00:00' AS TIMESTAMP) AS __ts_placeholder FROM numbers_with_ts",
            ),
            vec![
                ColumnSchema::new("number", ConcreteDataType::int32_datatype(), true),
                ColumnSchema::new(
                    AUTO_CREATED_PLACEHOLDER_TS_COL,
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                )
                .with_time_index(true),
            ],
        ),
        // no modify
        (
            "SELECT number, ts FROM numbers_with_ts",
            Ok("SELECT numbers_with_ts.number, numbers_with_ts.ts FROM numbers_with_ts"),
            vec![
                ColumnSchema::new("number", ConcreteDataType::int32_datatype(), true),
                ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                )
                .with_time_index(true),
            ],
        ),
        // add update_at and ts placeholder
        (
            "SELECT number FROM numbers_with_ts",
            Ok(
                "SELECT numbers_with_ts.number, now() AS update_at, CAST('1970-01-01 00:00:00' AS TIMESTAMP) AS __ts_placeholder FROM numbers_with_ts",
            ),
            vec![
                ColumnSchema::new("number", ConcreteDataType::int32_datatype(), true),
                ColumnSchema::new(
                    "update_at",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                ColumnSchema::new(
                    AUTO_CREATED_PLACEHOLDER_TS_COL,
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                )
                .with_time_index(true),
            ],
        ),
        // add ts placeholder
        (
            "SELECT number, ts FROM numbers_with_ts",
            Ok(
                "SELECT numbers_with_ts.number, numbers_with_ts.ts AS update_at, CAST('1970-01-01 00:00:00' AS TIMESTAMP) AS __ts_placeholder FROM numbers_with_ts",
            ),
            vec![
                ColumnSchema::new("number", ConcreteDataType::int32_datatype(), true),
                ColumnSchema::new(
                    "update_at",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                ColumnSchema::new(
                    AUTO_CREATED_PLACEHOLDER_TS_COL,
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                )
                .with_time_index(true),
            ],
        ),
        // add update_at after time index column
        (
            "SELECT number, ts FROM numbers_with_ts",
            Ok(
                "SELECT numbers_with_ts.number, numbers_with_ts.ts, now() AS update_atat FROM numbers_with_ts",
            ),
            vec![
                ColumnSchema::new("number", ConcreteDataType::int32_datatype(), true),
                ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                )
                .with_time_index(true),
                ColumnSchema::new(
                    // name is irrelevant for update_at column
                    "update_atat",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
            ],
        ),
        // error datatype mismatch
        (
            "SELECT number, ts FROM numbers_with_ts",
            Err("missing sink columns from flow output: [\"atat\"]"),
            vec![
                ColumnSchema::new("number", ConcreteDataType::int32_datatype(), true),
                ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                )
                .with_time_index(true),
                ColumnSchema::new(
                    // name is irrelevant for update_at column
                    "atat",
                    ConcreteDataType::int8_datatype(),
                    false,
                ),
            ],
        ),
        // error datatype mismatch on second last column
        (
            "SELECT number FROM numbers_with_ts",
            Err(
                "Expect the second last column in the table to be timestamp column, found column ts with type Int8",
            ),
            vec![
                ColumnSchema::new("number", ConcreteDataType::int32_datatype(), true),
                ColumnSchema::new("ts", ConcreteDataType::int8_datatype(), false),
                ColumnSchema::new(
                    // name is irrelevant for update_at column
                    "atat",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                )
                .with_time_index(true),
            ],
        ),
    ];

    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    for (before, after, column_schemas) in testcases {
        let schema = Arc::new(Schema::new(column_schemas));
        let mut add_auto_column_rewriter = ColumnMatcherRewriter::new(schema, Vec::new(), false);

        let plan = sql_to_df_plan(ctx.clone(), query_engine.clone(), before, false)
            .await
            .unwrap();
        let new_sql = (|| {
            let plan = plan
                .rewrite(&mut add_auto_column_rewriter)
                .map_err(|e| e.to_string())?
                .data;
            df_plan_to_sql(&plan).map_err(|e| e.to_string())
        })();
        match (after, new_sql.clone()) {
            (Ok(after), Ok(new_sql)) => assert_eq!(after, new_sql),
            (Err(expected), Err(real_err_msg)) => assert!(
                real_err_msg.contains(expected),
                "expected: {expected}, real: {real_err_msg}"
            ),
            _ => panic!("expected: {:?}, real: {:?}", after, new_sql),
        }
    }
}

#[tokio::test]
async fn test_gen_plan_with_matching_schema_reports_extra_flow_columns_before_positional_alias() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let sink_schema = Arc::new(Schema::new(vec![
        ColumnSchema::new("number", ConcreteDataType::uint32_datatype(), true),
        ColumnSchema::new(
            "ts",
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
        )
        .with_time_index(true),
        ColumnSchema::new(
            "max(numbers_with_ts.number)",
            ConcreteDataType::uint32_datatype(),
            true,
        ),
    ]));

    let err = gen_plan_with_matching_schema(
        "SELECT number, number AS extra, ts, max(number) FROM numbers_with_ts GROUP BY number, ts",
        ctx,
        query_engine,
        sink_schema,
        &[],
        false,
    )
    .await
    .unwrap_err()
    .to_string();

    assert!(
        err.contains("Flow output schema does not match sink table schema"),
        "{err}"
    );
    assert!(err.contains("flow output columns"), "{err}");
    assert!(err.contains("sink table columns"), "{err}");
    assert!(err.contains("extra flow columns not in sink"), "{err}");
    assert!(err.contains("extra"), "{err}");
    assert!(
        !err.contains("extra AS ts"),
        "schema error should not primarily expose positional alias: {err}"
    );
}

#[tokio::test]
async fn test_gen_plan_with_matching_schema_rejects_positional_alias_type_mismatch() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let sink_schema = Arc::new(Schema::new(vec![
        ColumnSchema::new("number", ConcreteDataType::uint32_datatype(), true),
        ColumnSchema::new(
            "event_time",
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
        )
        .with_time_index(true),
        ColumnSchema::new(
            "max(numbers_with_ts.number)",
            ConcreteDataType::uint32_datatype(),
            true,
        ),
    ]));

    let err = gen_plan_with_matching_schema(
        "SELECT number, number AS not_time, max(number) FROM numbers_with_ts GROUP BY number",
        ctx,
        query_engine,
        sink_schema,
        &[],
        false,
    )
    .await
    .unwrap_err()
    .to_string();

    assert!(
        err.contains(
            "Cannot match flow output column 'not_time' to sink column 'event_time' by position"
        ),
        "{err}"
    );
    assert!(err.contains("incompatible data types"), "{err}");
    assert!(
        !err.contains("not_time AS event_time"),
        "schema error should not expose an incompatible positional alias: {err}"
    );
}

#[tokio::test]
async fn test_gen_plan_with_matching_schema_rejects_cross_position_extra_column_match() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let sink_schema = Arc::new(Schema::new(vec![
        ColumnSchema::new("number", ConcreteDataType::uint32_datatype(), true),
        ColumnSchema::new(
            "time_window",
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
        )
        .with_time_index(true),
        ColumnSchema::new(
            "ts",
            ConcreteDataType::timestamp_millisecond_datatype(),
            true,
        ),
    ]));

    let err = gen_plan_with_matching_schema(
        "SELECT number, ts, date_bin('5 minutes', ts) AS time_window2 FROM numbers_with_ts GROUP BY number, ts, time_window2",
        ctx,
        query_engine,
        sink_schema,
        &[],
        false,
    )
    .await
    .unwrap_err()
    .to_string();

    assert!(
        err.contains("Flow output schema does not match sink table schema"),
        "{err}"
    );
    assert!(err.contains("time_window2"), "{err}");
    assert!(err.contains("time_window"), "{err}");
    assert!(!err.contains("DuplicateUnqualifiedField"), "{err}");
}

#[tokio::test]
async fn test_gen_plan_with_matching_schema_accepts_out_of_order_matching_names() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let sink_schema = Arc::new(Schema::new(vec![
        ColumnSchema::new("number", ConcreteDataType::uint32_datatype(), true),
        ColumnSchema::new(
            "time_window",
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
        )
        .with_time_index(true),
        ColumnSchema::new(
            "ts",
            ConcreteDataType::timestamp_millisecond_datatype(),
            true,
        ),
    ]));

    let plan = gen_plan_with_matching_schema(
        "SELECT number, ts, date_bin('5 minutes', ts) AS time_window FROM numbers_with_ts GROUP BY number, ts, time_window",
        ctx,
        query_engine,
        sink_schema,
        &[],
        false,
    )
    .await
    .unwrap();
    let output_names = plan
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect::<Vec<_>>();

    assert_eq!(
        output_names,
        vec![
            "number".to_string(),
            "ts".to_string(),
            "time_window".to_string()
        ]
    );
    assert!(duplicate_names(&output_names).is_empty());
}

#[tokio::test]
async fn test_gen_plan_with_matching_schema_allows_numeric_positional_alias() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let sink_schema = Arc::new(Schema::new(vec![
        ColumnSchema::new("renamed_number", ConcreteDataType::int64_datatype(), true),
        ColumnSchema::new(
            "ts",
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
        )
        .with_time_index(true),
    ]));

    let plan = gen_plan_with_matching_schema(
        "SELECT number, ts FROM numbers_with_ts",
        ctx,
        query_engine,
        sink_schema,
        &[],
        false,
    )
    .await
    .unwrap();
    let sql = df_plan_to_sql(&plan).unwrap();

    assert_eq!(
        "SELECT numbers_with_ts.number AS renamed_number, numbers_with_ts.ts FROM numbers_with_ts",
        sql
    );
}

#[tokio::test]
async fn test_gen_plan_with_matching_schema_allows_null_positional_alias() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let sink_schema = Arc::new(Schema::new(vec![
        ColumnSchema::new("number", ConcreteDataType::uint32_datatype(), true),
        ColumnSchema::new("label", ConcreteDataType::string_datatype(), true),
    ]));

    let plan = gen_plan_with_matching_schema(
        "SELECT number, NULL AS label_placeholder FROM numbers_with_ts",
        ctx,
        query_engine,
        sink_schema,
        &[],
        false,
    )
    .await
    .unwrap();
    let output_names = plan
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect::<Vec<_>>();
    let sql = df_plan_to_sql(&plan).unwrap();

    assert_eq!(
        output_names,
        vec!["number".to_string(), "label".to_string()]
    );
    assert!(sql.contains("NULL AS label"), "{sql}");
}

#[tokio::test]
async fn test_gen_plan_with_matching_schema_and_values_injects_physical_sink_order() {
    let sink_schema = Arc::new(Schema::new(vec![
        ColumnSchema::new("number", ConcreteDataType::uint32_datatype(), true),
        ColumnSchema::new("marker", ConcreteDataType::uint8_datatype(), true),
        ColumnSchema::new(
            "ts",
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
        )
        .with_time_index(true),
        ColumnSchema::new("epoch", ConcreteDataType::uint64_datatype(), true),
    ]));
    let plan = gen_plan_with_matching_schema_and_values(
        "SELECT number, ts FROM numbers_with_ts",
        QueryContext::arc(),
        create_test_query_engine(),
        sink_schema,
        &[],
        false,
        &BTreeMap::from([
            ("epoch".to_string(), ScalarValue::UInt64(Some(7))),
            ("marker".to_string(), ScalarValue::UInt8(None)),
        ]),
    )
    .await
    .unwrap();
    let names = plan
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect::<Vec<_>>();
    assert_eq!(names, vec!["number", "marker", "ts", "epoch"]);
}

#[tokio::test]
async fn test_gen_plan_with_matching_schema_and_values_rejects_unknown_collision_and_type() {
    let sink_schema = Arc::new(Schema::new(vec![
        ColumnSchema::new("number", ConcreteDataType::uint32_datatype(), true),
        ColumnSchema::new(
            "ts",
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
        )
        .with_time_index(true),
        ColumnSchema::new("marker", ConcreteDataType::uint8_datatype(), true),
    ]));
    for (values, expected) in [
        (
            BTreeMap::from([("unknown".to_string(), ScalarValue::UInt8(None))]),
            "is not found in sink schema",
        ),
        (
            BTreeMap::from([("number".to_string(), ScalarValue::UInt32(None))]),
            "collides with flow output",
        ),
        (
            BTreeMap::from([("marker".to_string(), ScalarValue::UInt64(None))]),
            "has type UInt64",
        ),
    ] {
        let err = gen_plan_with_matching_schema_and_values(
            "SELECT number, ts FROM numbers_with_ts",
            QueryContext::arc(),
            create_test_query_engine(),
            sink_schema.clone(),
            &[],
            false,
            &values,
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(err.contains(expected), "{err}");
    }
}

#[tokio::test]
async fn test_gen_plan_with_matching_schema_and_values_rejects_duplicate_output() {
    let sink_schema = Arc::new(Schema::new(vec![
        ColumnSchema::new("number", ConcreteDataType::uint32_datatype(), true),
        ColumnSchema::new("marker", ConcreteDataType::uint8_datatype(), true),
    ]));
    let err = gen_plan_with_matching_schema_and_values(
        "SELECT number, number AS number FROM numbers_with_ts",
        QueryContext::arc(),
        create_test_query_engine(),
        sink_schema,
        &[],
        false,
        &BTreeMap::from([("marker".to_string(), ScalarValue::UInt8(None))]),
    )
    .await
    .unwrap_err();
    let err = format!("{err:?}");
    assert!(
        err.contains("Projections require unique expression names"),
        "DataFusion should reject duplicate output aliases during query planning: {err}"
    );
}

#[tokio::test]
async fn test_gen_plan_with_matching_schema_accepts_matching_flow_schema() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let sink_schema = Arc::new(Schema::new(vec![
        ColumnSchema::new("number", ConcreteDataType::uint32_datatype(), true),
        ColumnSchema::new("extra", ConcreteDataType::uint32_datatype(), true),
        ColumnSchema::new(
            "ts",
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
        )
        .with_time_index(true),
        ColumnSchema::new(
            "max(numbers_with_ts.number)",
            ConcreteDataType::uint32_datatype(),
            true,
        ),
    ]));

    let plan = gen_plan_with_matching_schema(
        "SELECT number, number AS extra, ts, max(number) FROM numbers_with_ts GROUP BY number, ts",
        ctx,
        query_engine,
        sink_schema,
        &[],
        false,
    )
    .await
    .unwrap();
    let sql = df_plan_to_sql(&plan).unwrap();

    assert_eq!(
        "SELECT numbers_with_ts.number, numbers_with_ts.number AS extra, numbers_with_ts.ts, max(numbers_with_ts.number) FROM numbers_with_ts GROUP BY numbers_with_ts.number, numbers_with_ts.ts",
        sql
    );
}

#[tokio::test]
async fn test_validate_sink_table_schema_rejects_existing_sink_missing_flow_column() {
    let query_engine = create_test_query_engine();
    let query_ctx = QueryContext::arc();
    let sql = "SELECT number, number AS extra, max(number) FROM numbers_with_ts GROUP BY number";
    let plan = sql_to_df_plan(query_ctx.clone(), query_engine.clone(), sql, true)
        .await
        .unwrap();

    let catalog_manager = catalog::memory::new_memory_catalog_manager().unwrap();
    let sink_table_name = [
        "greptime".to_string(),
        "public".to_string(),
        "existing_sink".to_string(),
    ];
    let sink_table = u32_table(
        "existing_sink",
        vec!["number", "max(numbers_with_ts.number)"],
        0,
    );
    catalog_manager
        .register_table_sync(RegisterTableRequest {
            catalog: sink_table_name[0].clone(),
            schema: sink_table_name[1].clone(),
            table_name: sink_table_name[2].clone(),
            table_id: 4096,
            table: sink_table,
        })
        .unwrap();

    let (_shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let task = BatchingTask::try_new(TaskArgs {
        flow_id: 1,
        query: sql,
        plan,
        time_window_expr: None,
        expire_after: None,
        sink_table_name,
        source_table_names: vec![[
            "greptime".to_string(),
            "public".to_string(),
            "numbers_with_ts".to_string(),
        ]],
        query_ctx,
        catalog_manager,
        shutdown_rx,
        batch_opts: Arc::new(BatchingModeOptions::default()),
        flow_eval_interval: None,
        eval_schedule: None,
        max_memory_bytes: None,
    })
    .unwrap();

    let err = task
        .validate_sink_table_schema(&query_engine)
        .await
        .unwrap_err()
        .to_string();

    assert!(
        err.contains("Flow output schema does not match sink table schema"),
        "{err}"
    );
    assert!(err.contains("extra"), "{err}");
}

#[tokio::test]
async fn test_gen_plan_with_matching_schema_allow_partial_fills_nullable_columns() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let sink_schema = Arc::new(Schema::new(vec![
        ColumnSchema::new("number", ConcreteDataType::uint32_datatype(), false),
        ColumnSchema::new(
            "ts",
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
        )
        .with_time_index(true),
        ColumnSchema::new("optional_value", ConcreteDataType::uint32_datatype(), true),
    ]));

    let plan = gen_plan_with_matching_schema(
        "SELECT number, ts FROM numbers_with_ts",
        ctx,
        query_engine,
        sink_schema,
        &[0],
        true,
    )
    .await
    .unwrap();
    let sql = df_plan_to_sql(&plan).unwrap();

    assert_eq!(
        "SELECT numbers_with_ts.number, numbers_with_ts.ts, NULL AS optional_value FROM numbers_with_ts",
        sql
    );
}

#[tokio::test]
async fn test_find_group_by_exprs() {
    let testcases = vec![
        (
            "SELECT arrow_cast(date_bin(INTERVAL '1 MINS', numbers_with_ts.ts), 'Timestamp(Second, None)') AS ts FROM numbers_with_ts GROUP BY ts;",
            vec!["ts"],
        ),
        (
            "SELECT number FROM numbers_with_ts GROUP BY number",
            vec!["number"],
        ),
        (
            "SELECT date_bin('5 minutes', ts) as time_window FROM numbers_with_ts GROUP BY time_window",
            vec!["time_window"],
        ),
        // subquery
        (
            "SELECT number, time_window FROM (SELECT number, date_bin('5 minutes', ts) as time_window FROM numbers_with_ts GROUP BY time_window, number);",
            vec!["time_window", "number"],
        ),
        // complex subquery without alias
        (
            "SELECT sum(number), number, date_bin('5 minutes', ts) as time_window, bucket_name FROM (SELECT number, ts, case when number < 5 THEN 'bucket_0_5' when number >= 5 THEN 'bucket_5_inf' END as bucket_name FROM numbers_with_ts) GROUP BY number, time_window, bucket_name;",
            vec!["number", "time_window", "bucket_name"],
        ),
        // complex subquery alias
        (
            "SELECT sum(number), number, date_bin('5 minutes', ts) as time_window, bucket_name FROM (SELECT number, ts, case when number < 5 THEN 'bucket_0_5' when number >= 5 THEN 'bucket_5_inf' END as bucket_name FROM numbers_with_ts) as cte GROUP BY number, time_window, bucket_name;",
            vec!["number", "time_window", "bucket_name"],
        ),
    ];

    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    for (sql, expected) in testcases {
        // need to be unoptimize for better readiability
        let plan = sql_to_df_plan(ctx.clone(), query_engine.clone(), sql, false)
            .await
            .unwrap();
        let mut group_by_exprs = FindGroupByFinalName::default();
        plan.visit(&mut group_by_exprs).unwrap();
        let expected: HashSet<String> = expected.into_iter().map(|s| s.to_string()).collect();
        assert_eq!(
            expected,
            group_by_exprs.get_group_expr_names().unwrap_or_default()
        );
    }
}

#[tokio::test]
async fn test_find_group_by_exprs_does_not_replace_group_key_with_derived_expr() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let sql = "SELECT host, lower(host) AS host_lc, ts, SUM(val) AS total \
        FROM (SELECT CAST(number AS STRING) AS host, ts, number AS val FROM numbers_with_ts) \
        GROUP BY host, ts";

    for optimize in [false, true] {
        let plan = sql_to_df_plan(ctx.clone(), query_engine.clone(), sql, optimize)
            .await
            .unwrap();
        let plan_display = plan.display_indent_schema().to_string();
        let mut group_finder = FindGroupByFinalName::default();
        plan.visit(&mut group_finder).unwrap();
        let group_names = group_finder.get_group_expr_names().unwrap_or_default();

        assert!(
            group_names.contains("host"),
            "optimize={optimize}, group keys {group_names:?} must keep host:\n{plan_display}"
        );
        assert!(
            !group_names.contains("host_lc"),
            "optimize={optimize}, derived host_lc must not replace host:\n{plan_display}"
        );
    }
}

#[tokio::test]
async fn test_analyze_incremental_aggregate_plan() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let testcases: Vec<(&str, IncrementalAggregateMergeOp, &str)> = vec![
        (
            "SELECT sum(number) AS number, ts FROM numbers_with_ts GROUP BY ts",
            IncrementalAggregateMergeOp::Sum,
            "number",
        ),
        (
            "SELECT count(number) AS number, ts FROM numbers_with_ts GROUP BY ts",
            IncrementalAggregateMergeOp::Sum,
            "number",
        ),
        (
            "SELECT min(number) AS number, ts FROM numbers_with_ts GROUP BY ts",
            IncrementalAggregateMergeOp::Min,
            "number",
        ),
        (
            "SELECT max(number) AS number, ts FROM numbers_with_ts GROUP BY ts",
            IncrementalAggregateMergeOp::Max,
            "number",
        ),
        (
            "SELECT bit_and(number) AS number, ts FROM numbers_with_ts GROUP BY ts",
            IncrementalAggregateMergeOp::BitAnd,
            "number",
        ),
        (
            "SELECT bit_or(number) AS number, ts FROM numbers_with_ts GROUP BY ts",
            IncrementalAggregateMergeOp::BitOr,
            "number",
        ),
        (
            "SELECT bit_xor(number) AS number, ts FROM numbers_with_ts GROUP BY ts",
            IncrementalAggregateMergeOp::BitXor,
            "number",
        ),
        (
            "SELECT bool_and(number > 5) AS cond, ts FROM numbers_with_ts GROUP BY ts",
            IncrementalAggregateMergeOp::BoolAnd,
            "cond",
        ),
        (
            "SELECT bool_or(number > 5) AS cond, ts FROM numbers_with_ts GROUP BY ts",
            IncrementalAggregateMergeOp::BoolOr,
            "cond",
        ),
    ];

    for (sql, expected_op, expected_field_name) in testcases {
        let plan = sql_to_df_plan(ctx.clone(), query_engine.clone(), sql, false)
            .await
            .unwrap();

        let analysis = analyze_incremental_aggregate_plan(&plan).unwrap().unwrap();
        assert!(analysis.unsupported_exprs.is_empty());
        assert!(analysis.group_key_names.contains(&"ts".to_string()));
        assert_eq!(analysis.merge_columns.len(), 1);
        assert_eq!(
            analysis.merge_columns[0].output_field_name,
            expected_field_name
        );
        assert_eq!(analysis.merge_columns[0].merge_op, expected_op);
    }
}

#[tokio::test]
async fn test_analyze_incremental_aggregate_plan_keeps_aliases_for_multiple_aggregates() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let sql = "SELECT max(number) AS max_number, min(number) AS min_number, ts FROM numbers_with_ts GROUP BY ts";
    let plan = sql_to_df_plan(ctx, query_engine, sql, false).await.unwrap();

    let analysis = analyze_incremental_aggregate_plan(&plan).unwrap().unwrap();
    assert!(analysis.unsupported_exprs.is_empty());
    assert!(analysis.group_key_names.contains(&"ts".to_string()));
    assert_eq!(analysis.merge_columns.len(), 2);
    assert!(analysis.merge_columns.iter().any(|merge_col| {
        merge_col.output_field_name == "max_number"
            && merge_col.merge_op == IncrementalAggregateMergeOp::Max
    }));
    assert!(analysis.merge_columns.iter().any(|merge_col| {
        merge_col.output_field_name == "min_number"
            && merge_col.merge_op == IncrementalAggregateMergeOp::Min
    }));
}

#[tokio::test]
async fn test_analyze_incremental_aggregate_plan_allows_auto_created_sink_columns() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let sql = format!(
        "SELECT max(number) AS total, ts, now() AS {}, CAST('1970-01-01 00:00:00' AS TIMESTAMP) AS {} FROM numbers_with_ts GROUP BY ts",
        AUTO_CREATED_UPDATE_AT_TS_COL, AUTO_CREATED_PLACEHOLDER_TS_COL
    );
    let plan = sql_to_df_plan(ctx, query_engine, &sql, false)
        .await
        .unwrap();

    let analysis = analyze_incremental_aggregate_plan(&plan).unwrap().unwrap();
    assert!(
        analysis.unsupported_exprs.is_empty(),
        "auto-created sink columns should not disable incremental analysis: {:?}",
        analysis.unsupported_exprs
    );
    assert!(
        analysis
            .literal_columns
            .iter()
            .any(|name| name == AUTO_CREATED_UPDATE_AT_TS_COL)
    );
    assert!(
        analysis
            .literal_columns
            .iter()
            .any(|name| name == AUTO_CREATED_PLACEHOLDER_TS_COL)
    );
    assert_eq!(analysis.merge_columns.len(), 1);
    assert_eq!(analysis.merge_columns[0].output_field_name, "total");
    assert_eq!(
        analysis.merge_columns[0].merge_op,
        IncrementalAggregateMergeOp::Max
    );
}

#[tokio::test]
async fn test_analyze_incremental_aggregate_plan_allows_where_before_aggregate() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let sql = "SELECT sum(number) AS number, ts FROM numbers_with_ts WHERE number > 10 GROUP BY ts";
    let plan = sql_to_df_plan(ctx, query_engine, sql, false).await.unwrap();

    let analysis = analyze_incremental_aggregate_plan(&plan).unwrap().unwrap();
    assert!(analysis.unsupported_exprs.is_empty());
    assert!(analysis.group_key_names.contains(&"ts".to_string()));
    assert_eq!(analysis.merge_columns.len(), 1);
    assert_eq!(analysis.merge_columns[0].output_field_name, "number");
    assert_eq!(
        analysis.merge_columns[0].merge_op,
        IncrementalAggregateMergeOp::Sum
    );
}

#[tokio::test]
async fn test_analyze_incremental_aggregate_plan_allows_alias_wrapped_scan() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let testcases = [
        "SELECT sum(n.number) AS number, n.ts FROM numbers_with_ts AS n GROUP BY n.ts",
        "SELECT sum(n.number) AS number, n.ts FROM numbers_with_ts AS n WHERE n.number > 10 GROUP BY n.ts",
    ];

    for sql in testcases {
        let plan = sql_to_df_plan(ctx.clone(), query_engine.clone(), sql, false)
            .await
            .unwrap();
        let analysis = analyze_incremental_aggregate_plan(&plan).unwrap().unwrap();
        assert!(
            analysis.unsupported_exprs.is_empty(),
            "alias-wrapped table scan should be supported for SQL {sql}: {:?}",
            analysis.unsupported_exprs
        );
        assert!(analysis.group_key_names.contains(&"ts".to_string()));
        assert_eq!(analysis.merge_columns.len(), 1);
        assert_eq!(analysis.merge_columns[0].output_field_name, "number");
        assert_eq!(
            analysis.merge_columns[0].merge_op,
            IncrementalAggregateMergeOp::Sum
        );
    }
}

fn manual_scan(table_name: &str) -> LogicalPlan {
    let provider = Arc::new(DfTableProviderAdapter::new(single_row_u32_table(
        table_name,
        vec!["ts", "number"],
    )));
    let table_source = Arc::new(DefaultTableSource::new(provider));
    LogicalPlanBuilder::scan(
        TableReference::full("catalog", "schema", table_name),
        table_source,
        None,
    )
    .unwrap()
    .build()
    .unwrap()
}

fn manual_sum_aggregate(input: LogicalPlan) -> LogicalPlan {
    LogicalPlanBuilder::from(input)
        .aggregate(
            vec![datafusion_expr::col("ts")],
            vec![
                datafusion::functions_aggregate::expr_fn::sum(datafusion_expr::col("number"))
                    .alias("number"),
            ],
        )
        .unwrap()
        .project(vec![
            datafusion_expr::col("number"),
            datafusion_expr::col("ts"),
        ])
        .unwrap()
        .build()
        .unwrap()
}

fn stacked_filters(input: LogicalPlan) -> LogicalPlan {
    LogicalPlanBuilder::from(input)
        .filter(datafusion_expr::col("number").gt(datafusion_expr::lit(10u32)))
        .unwrap()
        .filter(datafusion_expr::col("ts").gt_eq(datafusion_expr::lit(0u32)))
        .unwrap()
        .build()
        .unwrap()
}

#[test]
fn test_incremental_aggregate_plan_allows_stacked_filters_over_scan() {
    let plan = manual_sum_aggregate(stacked_filters(manual_scan("stacked_filter_source")));
    let plan_display = plan.display_indent().to_string();

    let aggregate = extract_incremental_aggregate(&plan)
        .unwrap_or_else(|err| panic!("{err}\n{plan_display}"))
        .expect("stacked filters over one scan must stay an incremental aggregate input");
    let LogicalPlan::Projection(projection) = &plan else {
        unreachable!("manual_sum_aggregate always builds a projection")
    };
    let LogicalPlan::Aggregate(expected) = projection.input.as_ref() else {
        unreachable!("manual_sum_aggregate always builds an aggregate")
    };
    assert!(
        std::ptr::eq(aggregate, expected),
        "extracted aggregate must be the plan's own aggregate node:\n{plan_display}"
    );

    let analysis = analyze_incremental_aggregate_plan(&plan).unwrap().unwrap();
    assert!(
        analysis.unsupported_exprs.is_empty(),
        "stacked filters should not disable the incremental rewrite: {:?}\n{plan_display}",
        analysis.unsupported_exprs
    );
    assert_eq!(analysis.group_key_names, vec!["ts".to_string()]);
    assert_eq!(analysis.merge_columns.len(), 1);
    assert_eq!(analysis.merge_columns[0].output_field_name, "number");
    assert_eq!(
        analysis.merge_columns[0].merge_op,
        IncrementalAggregateMergeOp::Sum
    );
}

#[test]
fn test_incremental_aggregate_plan_rejects_stacked_filters_over_projection() {
    let projected = LogicalPlanBuilder::from(manual_scan("stacked_filter_projection_source"))
        .project(vec![
            datafusion_expr::col("ts"),
            datafusion_expr::col("number"),
        ])
        .unwrap()
        .build()
        .unwrap();
    let plan = manual_sum_aggregate(stacked_filters(projected));
    let plan_display = plan.display_indent().to_string();

    let err = extract_incremental_aggregate(&plan).unwrap_err();
    assert!(
        err.contains("unsupported aggregate input plan shape"),
        "{err}\n{plan_display}"
    );
    let analysis = analyze_incremental_aggregate_plan(&plan).unwrap().unwrap();
    assert!(
        analysis
            .unsupported_exprs
            .iter()
            .any(|expr| expr.contains("unsupported aggregate input plan shape")),
        "{:?}\n{plan_display}",
        analysis.unsupported_exprs
    );
}

#[test]
fn test_incremental_aggregate_plan_allows_alias_between_stacked_filters() {
    let aliased = LogicalPlanBuilder::from(manual_scan("alias_between_filters_source"))
        .filter(datafusion_expr::col("number").gt(datafusion_expr::lit(10u32)))
        .unwrap()
        .alias("sub")
        .unwrap()
        .build()
        .unwrap();
    let outer = LogicalPlanBuilder::from(aliased)
        .filter(datafusion_expr::col("ts").gt_eq(datafusion_expr::lit(0u32)))
        .unwrap()
        .build()
        .unwrap();
    let plan = manual_sum_aggregate(outer);
    let plan_display = plan.display_indent().to_string();

    assert!(
        extract_incremental_aggregate(&plan)
            .unwrap_or_else(|err| panic!("{err}\n{plan_display}"))
            .is_some(),
        "an alias between two filters must not hide the scan:\n{plan_display}"
    );
    let analysis = analyze_incremental_aggregate_plan(&plan).unwrap().unwrap();
    assert!(
        analysis.unsupported_exprs.is_empty(),
        "an alias between two filters should stay supported: {:?}\n{plan_display}",
        analysis.unsupported_exprs
    );
    assert_eq!(analysis.merge_columns.len(), 1);
    assert_eq!(analysis.merge_columns[0].output_field_name, "number");
}

#[tokio::test]
async fn test_rewrite_incremental_aggregate_allows_alias_wrapped_scan() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let sql = "SELECT max(n.number) AS number, n.ts FROM numbers_with_ts AS n GROUP BY n.ts";
    let plan = sql_to_df_plan(ctx, query_engine.clone(), sql, false)
        .await
        .unwrap();
    let analysis = analyze_incremental_aggregate_plan(&plan).unwrap().unwrap();
    assert!(analysis.unsupported_exprs.is_empty());

    let rewritten = rewrite_incremental_aggregate_with_sink_merge(
        &plan,
        &analysis,
        &query_engine,
        single_row_u32_table("alias_wrapped_sink", vec!["ts", "number"]),
        &[
            "greptime".to_string(),
            "public".to_string(),
            "alias_wrapped_sink".to_string(),
        ],
        None,
    )
    .await
    .unwrap();

    let rewritten_fields = rewritten
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect::<Vec<_>>();
    assert_eq!(rewritten_fields, analysis.output_field_names);
}

#[tokio::test]
async fn test_count_values_flow_plan_keeps_generated_label_as_group_key() {
    // PromQL `count_values("label", metric)` groups by the *formatted* sample value
    // (`prom_float_to_string(value)`), so such a flow carries a scalar UDF inside its GROUP
    // BY instead of the raw value column:
    //
    //   Projection: count(val), ts, prom_float_to_string(val) AS v
    //     Aggregate: groupBy=[[ts, prom_float_to_string(CAST(val AS Float64))]], aggr=[[count(val)]]
    //
    // Two things must keep working for that shape: the TQL flow transport (a Substrait
    // encoded insert plan) and the group-key resolution that derives the sink schema, which
    // is what keeps the generated label a primary key of the auto-created sink table.
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    for optimize in [false, true] {
        let plan = sql_to_df_plan(
            ctx.clone(),
            query_engine.clone(),
            r#"TQL EVAL (0, 15, '5s') count_values("v", numbers_with_ts)"#,
            optimize,
        )
        .await
        .unwrap();
        let plan_display = plan.display_indent_schema().to_string();

        DFLogicalSubstraitConvertor {}
            .encode(&plan, DefaultSerializer)
            .unwrap_or_else(|err| panic!("optimize={optimize}: {err}\n{plan_display}"));

        let mut group_finder = FindGroupByFinalName::default();
        plan.visit(&mut group_finder).unwrap();
        let group_names = group_finder.get_group_expr_names().unwrap_or_default();
        assert!(
            group_names.contains("v"),
            "optimize={optimize}, group keys {group_names:?} must keep the generated label:\n{plan_display}"
        );
        assert!(
            group_names.contains("ts"),
            "optimize={optimize}, group keys {group_names:?}:\n{plan_display}"
        );

        // The flow plan keeps the generated label as a group key name, and the plan shape
        // (PromQL extension nodes above the aggregate) stays outside the incremental
        // aggregate rewrite: `prepare_plan_for_incremental` only rewrites `QueryType::Sql`
        // flows, so a `count_values` flow keeps running as a full snapshot.
        let analysis = analyze_incremental_aggregate_plan(&plan).unwrap().unwrap();
        assert!(
            analysis.group_key_names.contains(&"v".to_string()),
            "optimize={optimize}, analysis {analysis:?}:\n{plan_display}"
        );
        assert!(
            !analysis.unsupported_exprs.is_empty(),
            "optimize={optimize}, a count_values flow plan must not become an incremental \
             aggregate rewrite candidate: {analysis:?}\n{plan_display}"
        );
    }
}

#[tokio::test]
async fn test_analyze_incremental_aggregate_plan_rejects_having_filter() {
    let sql =
        "SELECT sum(number) AS number, ts FROM numbers_with_ts GROUP BY ts HAVING sum(number) > 10";
    let analysis = analyze_test_sql(sql).await;
    assert_unsupported(&analysis, "post-aggregate filter");
}

#[tokio::test]
async fn test_analyze_incremental_aggregate_plan_allows_aggregate_filter() {
    let sql = "SELECT sum(number) FILTER (WHERE number > 10) AS number, ts FROM numbers_with_ts GROUP BY ts";
    let analysis = analyze_test_sql(sql).await;

    assert!(analysis.unsupported_exprs.is_empty());
    assert!(analysis.group_key_names.contains(&"ts".to_string()));
    assert_eq!(analysis.merge_columns.len(), 1);
    assert_eq!(analysis.merge_columns[0].output_field_name, "number");
    assert_eq!(
        analysis.merge_columns[0].merge_op,
        IncrementalAggregateMergeOp::Sum
    );
}

#[tokio::test]
async fn test_analyze_incremental_aggregate_plan_rejects_aggregate_order_by() {
    let sql = "SELECT sum(number ORDER BY ts) AS number, ts FROM numbers_with_ts GROUP BY ts";
    let analysis = analyze_test_sql(sql).await;
    assert_unsupported(&analysis, "aggregate ORDER BY");
}

#[tokio::test]
async fn test_analyze_incremental_aggregate_plan_rejects_sort_above_aggregate() {
    let sql =
        "SELECT sum(number) AS number, ts FROM numbers_with_ts GROUP BY ts ORDER BY number DESC";
    let analysis = analyze_test_sql(sql).await;
    assert_unsupported(&analysis, "post-aggregate plan shape");
}

#[tokio::test]
async fn test_analyze_incremental_aggregate_plan_rejects_limit_above_aggregate() {
    let sql = "SELECT max(number) AS number, ts FROM numbers_with_ts GROUP BY ts LIMIT 1";
    let analysis = analyze_test_sql(sql).await;
    assert_unsupported(&analysis, "post-aggregate plan shape");
}

#[tokio::test]
async fn test_analyze_incremental_aggregate_plan_rejects_distinct_above_aggregate() {
    let sql = "SELECT DISTINCT max(number) AS number, ts FROM numbers_with_ts GROUP BY ts";
    let analysis = analyze_test_sql(sql).await;
    assert_unsupported(&analysis, "post-aggregate plan shape");
}

#[tokio::test]
async fn test_analyze_incremental_aggregate_plan_rejects_nested_aggregates() {
    let sql = "SELECT sum(cnt) AS total FROM (SELECT count(*) AS cnt, ts FROM numbers_with_ts GROUP BY ts) s";
    let analysis = analyze_test_sql(sql).await;
    assert_unsupported(&analysis, "aggregate input plan shape");
}

#[tokio::test]
async fn test_analyze_incremental_aggregate_plan_rejects_union_aggregate_branches() {
    let sql = "SELECT sum(number) AS number, ts FROM numbers_with_ts GROUP BY ts UNION ALL SELECT max(number) AS number, ts FROM numbers_with_ts GROUP BY ts";
    let analysis = analyze_test_sql(sql).await;
    assert_unsupported(&analysis, "post-aggregate plan shape");
}

#[tokio::test]
async fn test_analyze_incremental_aggregate_plan_rejects_window_above_aggregate() {
    let sql = "SELECT sum(number) AS number, ts, row_number() OVER (ORDER BY sum(number)) AS rn FROM numbers_with_ts GROUP BY ts";
    let analysis = analyze_test_sql(sql).await;
    assert_unsupported(&analysis, "post-aggregate plan shape");
}

#[tokio::test]
async fn test_analyze_incremental_aggregate_plan_rejects_join_below_aggregate() {
    let sql = "SELECT sum(lhs.number) AS number, lhs.ts FROM numbers_with_ts AS lhs JOIN numbers_with_ts AS rhs ON lhs.ts = rhs.ts GROUP BY lhs.ts";
    let analysis = analyze_test_sql(sql).await;
    assert_unsupported(&analysis, "aggregate input plan shape");
}

#[tokio::test]
async fn test_analyze_incremental_aggregate_plan_rejects_grouping_sets() {
    let analysis =
        analyze_grouping_set_plan(|expr| GroupingSet::GroupingSets(vec![vec![expr]])).await;
    assert_unsupported(&analysis, "GROUPING SETS/CUBE/ROLLUP");
}

#[tokio::test]
async fn test_analyze_incremental_aggregate_plan_rejects_cube() {
    let analysis = analyze_grouping_set_plan(|expr| GroupingSet::Cube(vec![expr])).await;
    assert_unsupported(&analysis, "GROUPING SETS/CUBE/ROLLUP");
}

#[tokio::test]
async fn test_analyze_incremental_aggregate_plan_rejects_rollup() {
    let analysis = analyze_grouping_set_plan(|expr| GroupingSet::Rollup(vec![expr])).await;
    assert_unsupported(&analysis, "GROUPING SETS/CUBE/ROLLUP");
}

#[tokio::test]
async fn test_analyze_incremental_aggregate_plan_preserves_raw_aggregate_name() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let sql = "SELECT max(number), ts FROM numbers_with_ts GROUP BY ts";
    let plan = sql_to_df_plan(ctx, query_engine, sql, false).await.unwrap();

    let analysis = analyze_incremental_aggregate_plan(&plan).unwrap().unwrap();
    assert!(analysis.unsupported_exprs.is_empty());
    assert_eq!(analysis.merge_columns.len(), 1);
    assert_eq!(
        analysis.merge_columns[0].output_field_name,
        "max(numbers_with_ts.number)"
    );
    assert_eq!(
        analysis.merge_columns[0].merge_op,
        IncrementalAggregateMergeOp::Max
    );
}

#[tokio::test]
async fn test_analyze_incremental_aggregate_plan_rejects_wrapper_aliased_as_raw_name() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let sql = r#"SELECT COALESCE(max(number), 0) AS "max(numbers_with_ts.number)", ts FROM numbers_with_ts GROUP BY ts"#;
    let plan = sql_to_df_plan(ctx, query_engine, sql, false).await.unwrap();

    let analysis = analyze_incremental_aggregate_plan(&plan).unwrap().unwrap();
    assert!(
        !analysis.unsupported_exprs.is_empty(),
        "wrapper aliased to a raw aggregate field name must not bypass analysis"
    );
    assert!(analysis.merge_columns.is_empty());
}

#[tokio::test]
async fn test_analyze_incremental_aggregate_plan_supports_count_star() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let sql = "SELECT count(*) AS wildcard, ts FROM numbers_with_ts GROUP BY ts";
    let plan = sql_to_df_plan(ctx, query_engine, sql, false).await.unwrap();

    let analysis = analyze_incremental_aggregate_plan(&plan).unwrap().unwrap();
    assert!(analysis.unsupported_exprs.is_empty());
    assert_eq!(analysis.merge_columns.len(), 1);
    assert_eq!(analysis.merge_columns[0].output_field_name, "wildcard");
    assert_eq!(
        analysis.merge_columns[0].merge_op,
        IncrementalAggregateMergeOp::Sum
    );
}

#[tokio::test]
async fn test_analyze_incremental_aggregate_plan_supports_aggregate_input_exprs() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let testcases = [
        "SELECT sum(abs(number)) AS sum_abs, ts FROM numbers_with_ts GROUP BY ts",
        "SELECT sum(CASE WHEN number > 5 THEN 1 ELSE 0 END) AS above_five, ts FROM numbers_with_ts GROUP BY ts",
    ];

    for sql in testcases {
        let plan = sql_to_df_plan(ctx.clone(), query_engine.clone(), sql, false)
            .await
            .unwrap();
        let analysis = analyze_incremental_aggregate_plan(&plan).unwrap().unwrap();
        assert!(
            analysis.unsupported_exprs.is_empty(),
            "aggregate input expressions should be mergeable for SQL: {sql}"
        );
        assert_eq!(analysis.merge_columns.len(), 1);
        assert_eq!(
            analysis.merge_columns[0].merge_op,
            IncrementalAggregateMergeOp::Sum
        );
    }
}

#[tokio::test]
async fn test_analyze_incremental_aggregate_plan_rejects_output_expr_wrappers() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let testcases = [
        "SELECT abs(sum(number)) AS abs_sum, ts FROM numbers_with_ts GROUP BY ts",
        "SELECT max(number) - min(number) AS maxmin, ts FROM numbers_with_ts GROUP BY ts",
        "SELECT count(number) + 123 AS total_count, ts FROM numbers_with_ts GROUP BY ts",
        "SELECT sum(CASE WHEN number > 5 THEN 1 ELSE 0 END) / count(number) AS ratio, ts FROM numbers_with_ts GROUP BY ts",
    ];

    for sql in testcases {
        let plan = sql_to_df_plan(ctx.clone(), query_engine.clone(), sql, false)
            .await
            .unwrap();
        let analysis = analyze_incremental_aggregate_plan(&plan).unwrap().unwrap();
        assert!(
            !analysis.unsupported_exprs.is_empty(),
            "aggregate output wrappers should be rejected for SQL: {sql}"
        );
    }
}

#[tokio::test]
async fn test_analyze_incremental_aggregate_plan_allows_literal_outputs() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let sql = "SELECT max(number) AS number, ts, 42 AS lit FROM numbers_with_ts GROUP BY ts";
    let plan = sql_to_df_plan(ctx.clone(), query_engine.clone(), sql, false)
        .await
        .unwrap();

    let analysis = analyze_incremental_aggregate_plan(&plan).unwrap().unwrap();
    assert!(analysis.unsupported_exprs.is_empty());
    assert_eq!(analysis.literal_columns, vec!["lit".to_string()]);
    assert_eq!(
        analysis.output_field_names,
        vec!["number".to_string(), "ts".to_string(), "lit".to_string()]
    );

    let sink_table_name = [
        "greptime".to_string(),
        "public".to_string(),
        "numbers_with_ts".to_string(),
    ];
    let (sink_table, _) = get_table_info_df_schema(
        query_engine.engine_state().catalog_manager().clone(),
        sink_table_name.clone(),
    )
    .await
    .unwrap();
    let rewritten = rewrite_incremental_aggregate_with_sink_merge(
        &plan,
        &analysis,
        &query_engine,
        sink_table.clone(),
        &sink_table_name,
        None,
    )
    .await
    .unwrap();

    let rewritten_fields = rewritten
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect::<Vec<_>>();
    assert_eq!(rewritten_fields, analysis.output_field_names);
    let expected = expected_left_join_rewrite(
        &plan,
        sink_table,
        &sink_table_name,
        vec![
            unqualified_col("ts"),
            unqualified_col("number"),
            unqualified_col("lit"),
        ],
        vec![unqualified_col("ts"), unqualified_col("number")],
        (
            vec![qualified_column("__flow_delta", "ts")],
            vec![qualified_column("__flow_sink", "ts")],
        ),
        vec![
            max_merge_expr("number"),
            qualified_col("__flow_delta", "ts").alias("ts"),
            qualified_col("__flow_delta", "lit").alias("lit"),
        ],
    );
    assert_same_logical_plan(&rewritten, &expected);
}

#[tokio::test]
async fn test_analyze_incremental_aggregate_plan_allows_unaliased_literal_output() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let sql = "SELECT 42, max(number) AS number, ts FROM numbers_with_ts GROUP BY ts";
    let plan = sql_to_df_plan(ctx, query_engine, sql, false).await.unwrap();

    let analysis = analyze_incremental_aggregate_plan(&plan).unwrap().unwrap();
    assert!(analysis.unsupported_exprs.is_empty());
    assert_eq!(analysis.literal_columns.len(), 1);
    assert_eq!(analysis.output_field_names[0], analysis.literal_columns[0]);
    assert_eq!(analysis.output_field_names[1], "number");
    assert_eq!(analysis.output_field_names[2], "ts");
}

#[tokio::test]
async fn test_analyze_incremental_aggregate_plan_allows_string_literal_output() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let sql = "SELECT max(number) AS number, ts, 'hello' AS label FROM numbers_with_ts GROUP BY ts";
    let plan = sql_to_df_plan(ctx, query_engine, sql, false).await.unwrap();

    let analysis = analyze_incremental_aggregate_plan(&plan).unwrap().unwrap();
    assert!(analysis.unsupported_exprs.is_empty());
    assert_eq!(analysis.literal_columns, vec!["label".to_string()]);
    assert_eq!(
        analysis.output_field_names,
        vec!["number".to_string(), "ts".to_string(), "label".to_string()]
    );
}

#[tokio::test]
async fn test_rewrite_incremental_aggregate_preserves_non_identifier_aliases() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let sql = "SELECT max(number) AS \"max value\", number, 42 AS \"literal value\" FROM numbers_with_ts GROUP BY number";
    let plan = sql_to_df_plan(ctx, query_engine.clone(), sql, false)
        .await
        .unwrap();
    let analysis = analyze_incremental_aggregate_plan(&plan).unwrap().unwrap();
    assert!(analysis.unsupported_exprs.is_empty());
    assert_eq!(
        analysis.output_field_names,
        vec!["max value", "number", "literal value"]
    );

    let sink_table = single_row_u32_table("non_identifier_alias_sink", vec!["number", "max value"]);
    let rewritten = rewrite_incremental_aggregate_with_sink_merge(
        &plan,
        &analysis,
        &query_engine,
        sink_table,
        &[
            "greptime".to_string(),
            "public".to_string(),
            "non_identifier_alias_sink".to_string(),
        ],
        None,
    )
    .await
    .unwrap();

    assert_eq!(
        rewritten
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect::<Vec<_>>(),
        vec![
            "max value".to_string(),
            "number".to_string(),
            "literal value".to_string()
        ]
    );
}

#[tokio::test]
async fn test_analyze_incremental_aggregate_plan_rejects_uncovered_outputs() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let sql =
        "SELECT sum(number) AS total, number + 1 AS bucket FROM numbers_with_ts GROUP BY number";
    let plan = sql_to_df_plan(ctx, query_engine, sql, false).await.unwrap();

    let analysis = analyze_incremental_aggregate_plan(&plan).unwrap().unwrap();
    assert!(
        analysis
            .unsupported_exprs
            .iter()
            .any(|expr| expr.contains("unsupported output field: bucket")),
        "non-literal extra output should be rejected: {:?}",
        analysis.unsupported_exprs
    );
}

#[tokio::test]
async fn test_analyze_incremental_aggregate_plan_rejects_computed_group_key_shadow() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let sql =
        "SELECT number + 1 AS number, sum(number) AS total FROM numbers_with_ts GROUP BY number";
    let plan = sql_to_df_plan(ctx, query_engine, sql, false).await.unwrap();

    let analysis = analyze_incremental_aggregate_plan(&plan).unwrap().unwrap();
    assert_unsupported(&analysis, "not a transparent group expression");
}

#[tokio::test]
async fn test_datafusion_rejects_duplicate_output_names() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let sql = "SELECT max(number) AS x, min(number) AS x, ts FROM numbers_with_ts GROUP BY ts";
    let err = sql_to_df_plan(ctx, query_engine, sql, false)
        .await
        .unwrap_err();
    let err = format!("{err:?}");
    assert!(
        err.contains("Projections require unique expression names"),
        "DataFusion should reject duplicate output aliases before incremental analysis: {err}"
    );
}

#[tokio::test]
async fn test_analyze_incremental_aggregate_plan_supports_same_aggregate_multiple_aliases() {
    let analysis = analyze_test_sql(
        "SELECT sum(number) AS a, sum(number) AS b, ts FROM numbers_with_ts GROUP BY ts",
    )
    .await;

    assert!(analysis.unsupported_exprs.is_empty());
    assert_eq!(analysis.merge_columns.len(), 2);
    assert_eq!(analysis.merge_columns[0].input_field_name, "a");
    assert_eq!(analysis.merge_columns[1].input_field_name, "a");
    assert!(
        analysis
            .merge_columns
            .iter()
            .all(|column| { column.merge_op == IncrementalAggregateMergeOp::Sum })
    );
    assert!(
        analysis
            .merge_columns
            .iter()
            .any(|column| column.output_field_name == "a")
    );
    assert!(
        analysis
            .merge_columns
            .iter()
            .any(|column| column.output_field_name == "b")
    );
}

#[test]
fn test_qualified_col_preserves_non_identifier_field_name() {
    let expr = qualified_col("__flow_delta", "max(numbers_with_ts.number)");
    let Expr::Column(column) = expr else {
        panic!("expected column expression");
    };
    assert_eq!(column.name, "max(numbers_with_ts.number)");
    assert_eq!(column.relation.unwrap().to_string(), "__flow_delta");
}

#[tokio::test]
async fn test_analyze_incremental_aggregate_plan_multiple_group_keys() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let sql = "SELECT sum(number) AS total, ts, number AS bucket FROM numbers_with_ts GROUP BY ts, number";
    let plan = sql_to_df_plan(ctx, query_engine, sql, false).await.unwrap();

    let analysis = analyze_incremental_aggregate_plan(&plan).unwrap().unwrap();
    assert!(analysis.unsupported_exprs.is_empty());
    assert!(analysis.group_key_names.contains(&"ts".to_string()));
    assert!(analysis.group_key_names.contains(&"bucket".to_string()));
    assert_eq!(analysis.group_key_names.len(), 2);
    assert_eq!(analysis.merge_columns.len(), 1);
    assert_eq!(analysis.merge_columns[0].output_field_name, "total");
    assert_eq!(
        analysis.merge_columns[0].merge_op,
        IncrementalAggregateMergeOp::Sum
    );
}

#[tokio::test]
async fn test_analyze_incremental_aggregate_plan_rejects_avg() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let sql = "SELECT avg(number) AS avg_num, ts FROM numbers_with_ts GROUP BY ts";
    let plan = sql_to_df_plan(ctx, query_engine, sql, false).await.unwrap();

    let analysis = analyze_incremental_aggregate_plan(&plan).unwrap().unwrap();
    assert!(!analysis.unsupported_exprs.is_empty());
}

#[tokio::test]
async fn test_analyze_incremental_aggregate_plan_supports_avg_state() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let sql = "SELECT avg_state(number) AS avg_num, ts FROM numbers_with_ts GROUP BY ts";
    let plan = sql_to_df_plan(ctx, query_engine, sql, false).await.unwrap();

    let analysis = analyze_incremental_aggregate_plan(&plan).unwrap().unwrap();
    assert!(
        analysis.unsupported_exprs.is_empty(),
        "avg_state should be supported: {:?}",
        analysis.unsupported_exprs
    );
    assert_eq!(analysis.merge_columns.len(), 1);
    assert_eq!(analysis.merge_columns[0].output_field_name, "avg_num");
    assert!(matches!(
        &analysis.merge_columns[0].merge_op,
        IncrementalAggregateMergeOp::StateDeltaMerge {
            function_name: "__avg_state_delta_merge",
            params,
        } if params.is_empty()
    ));
}

#[tokio::test]
async fn test_analyze_incremental_aggregate_plan_supports_avg_merge() {
    let query_engine = create_test_query_engine();
    let producer_sql = "SELECT avg_state(number) AS avg_state, CASE WHEN number <= 5 THEN 1 ELSE 2 END AS grp FROM numbers_with_ts GROUP BY grp";
    let producer_plan = sql_to_df_plan(
        QueryContext::arc(),
        query_engine.clone(),
        producer_sql,
        false,
    )
    .await
    .unwrap();
    let producer_output = query_engine
        .execute(producer_plan, QueryContext::arc())
        .await
        .unwrap();
    let OutputData::Stream(producer_stream) = producer_output.data else {
        panic!("expected AVG state producer execution to be a stream");
    };
    let producer_batches = util::collect(producer_stream).await.unwrap();
    let producer_schema = producer_batches.first().unwrap().schema.clone();
    let avg_states = merge_record_batches(producer_schema, &producer_batches).unwrap();
    assert_eq!(avg_states.num_rows(), 2);
    let avg_states_table = MemTable::table("avg_states", avg_states);
    query_engine
        .engine_state()
        .catalog_manager()
        .as_any()
        .downcast_ref::<catalog::memory::MemoryCatalogManager>()
        .unwrap()
        .register_table_sync(RegisterTableRequest {
            catalog: "greptime".to_string(),
            schema: "public".to_string(),
            table_name: "avg_states".to_string(),
            table_id: 4096,
            table: avg_states_table,
        })
        .unwrap();

    let sql = "SELECT avg_merge(avg_state) AS avg_num, grp FROM avg_states GROUP BY grp";
    let plan = sql_to_df_plan(QueryContext::arc(), query_engine.clone(), sql, false)
        .await
        .unwrap();
    let analysis = analyze_incremental_aggregate_plan(&plan).unwrap().unwrap();
    assert!(
        analysis.unsupported_exprs.is_empty(),
        "avg_merge should be supported: {:?}",
        analysis.unsupported_exprs
    );
    assert_eq!(analysis.merge_columns.len(), 1);
    assert!(matches!(
        &analysis.merge_columns[0].merge_op,
        IncrementalAggregateMergeOp::StateDeltaMerge {
            function_name: "__avg_state_delta_merge",
            params,
        } if params.is_empty()
    ));

    let output = query_engine
        .execute(plan, QueryContext::arc())
        .await
        .unwrap();
    let OutputData::Stream(stream) = output.data else {
        panic!("expected AVG merge execution to be a stream");
    };
    let batches = util::collect(stream).await.unwrap();
    let schema = batches.first().unwrap().schema.clone();
    let batch = merge_record_batches(schema, &batches).unwrap();
    let groups = batch
        .column_by_name("grp")
        .unwrap()
        .as_primitive::<Int64Type>();
    let averages = batch.column_by_name("avg_num").unwrap().as_binary::<i32>();
    let mut values = (0..batch.num_rows())
        .map(|index| {
            (
                groups.value(index),
                AvgState::decode(averages.value(index)).unwrap().average(),
            )
        })
        .collect::<Vec<_>>();
    values.sort_unstable_by_key(|(group, _)| *group);
    assert_eq!(values, [(1, Some(3.0)), (2, Some(8.0))]);
}

#[tokio::test]
async fn test_analyze_incremental_aggregate_plan_supports_duplicate_avg_projections() {
    let analysis = analyze_test_sql(
        "SELECT avg_state(number) AS avg_a, avg_state(number) AS avg_b, avg_state(number + 1) AS avg_num_plus, ts FROM numbers_with_ts GROUP BY ts",
    )
    .await;

    assert!(analysis.unsupported_exprs.is_empty());
    assert_eq!(analysis.merge_columns.len(), 3);
    assert!(analysis.merge_columns.iter().all(|column| {
        matches!(
            &column.merge_op,
            IncrementalAggregateMergeOp::StateDeltaMerge {
                function_name: "__avg_state_delta_merge",
                params,
            } if params.is_empty()
        )
    }));
    assert_eq!(analysis.merge_columns[0].output_field_name, "avg_a");
    assert_eq!(analysis.merge_columns[0].input_field_name, "avg_a");
    let avg_b = analysis
        .merge_columns
        .iter()
        .find(|column| column.output_field_name == "avg_b")
        .unwrap();
    assert_eq!(avg_b.input_field_name, "avg_a");
    assert!(
        analysis
            .merge_columns
            .iter()
            .any(|column| column.output_field_name == "avg_num_plus")
    );
}

#[tokio::test]
async fn test_rewrite_incremental_aggregate_merges_populated_mixed_state_families() {
    let query_engine = create_test_query_engine();
    let old_sql = "SELECT avg_state(number) AS avg_num, hll(CAST(number AS VARCHAR)) AS hll_a, hll(CAST(number AS VARCHAR)) AS hll_b, uddsketch_state(128, 0.000001, number) AS percentile_a, uddsketch_state(256, 0.02, number) AS percentile_b, stddev_pop_state(number) AS stddev_state, sum(number) AS total, CASE WHEN number <= 5 THEN CAST(NULL AS BIGINT) ELSE 2 END AS grp FROM numbers_with_ts WHERE number <= 3 OR number = 6 GROUP BY grp";
    let new_sql = "SELECT avg_state(number) AS avg_num, hll(CAST(number AS VARCHAR)) AS hll_a, hll(CAST(number AS VARCHAR)) AS hll_b, uddsketch_state(128, 0.000001, number) AS percentile_a, uddsketch_state(256, 0.02, number) AS percentile_b, stddev_pop_state(number) AS stddev_state, sum(number) AS total, CASE WHEN number <= 5 THEN CAST(NULL AS BIGINT) WHEN number <= 8 THEN 2 ELSE 3 END AS grp FROM numbers_with_ts WHERE number >= 4 AND number != 6 GROUP BY grp";
    let old_plan = sql_to_df_plan(QueryContext::arc(), query_engine.clone(), old_sql, false)
        .await
        .unwrap();
    let old_output = query_engine
        .execute(old_plan, QueryContext::arc())
        .await
        .unwrap();
    let OutputData::Stream(old_stream) = old_output.data else {
        panic!("expected old aggregate execution to be a stream");
    };
    let old_batches = util::collect(old_stream).await.unwrap();
    let old_schema = old_batches.first().unwrap().schema.clone();
    let old_batch = merge_record_batches(old_schema, &old_batches).unwrap();
    assert_eq!(
        old_batch.num_rows(),
        2,
        "old state must have one row per group"
    );
    let empty_state_sink_batch = old_batch.clone();
    let sink_table = MemTable::table("state_merge_sink", old_batch);
    let sink_table_name = [
        "greptime".to_string(),
        "public".to_string(),
        "state_merge_sink".to_string(),
    ];

    let new_plan = sql_to_df_plan(QueryContext::arc(), query_engine.clone(), new_sql, false)
        .await
        .unwrap();
    let analysis = analyze_incremental_aggregate_plan(&new_plan)
        .unwrap()
        .unwrap();
    assert!(analysis.unsupported_exprs.is_empty());
    let rewritten = rewrite_incremental_aggregate_with_sink_merge(
        &new_plan,
        &analysis,
        &query_engine,
        sink_table,
        &sink_table_name,
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        analysis.output_field_names,
        vec![
            "avg_num",
            "hll_a",
            "hll_b",
            "percentile_a",
            "percentile_b",
            "stddev_state",
            "total",
            "grp",
        ],
        "repeated HLL aliases must preserve output order"
    );

    let output = query_engine
        .execute(rewritten, QueryContext::arc())
        .await
        .unwrap();
    let OutputData::Stream(stream) = output.data else {
        panic!("expected rewritten plan to execute as a stream");
    };
    let batches = util::collect(stream).await.unwrap();
    let merged_schema = batches.first().unwrap().schema.clone();
    let merged_batch = merge_record_batches(merged_schema, &batches).unwrap();
    assert_eq!(
        merged_batch.num_rows(),
        3,
        "rewrite must produce one row per group"
    );
    let avg_states = merged_batch
        .column_by_name("avg_num")
        .unwrap()
        .as_binary::<i32>();
    let merged_groups = merged_batch
        .column_by_name("grp")
        .unwrap()
        .as_primitive::<Int64Type>();
    assert_eq!(avg_states.null_count(), 0);
    for index in 0..merged_batch.num_rows() {
        let expected = match (!merged_groups.is_null(index)).then(|| merged_groups.value(index)) {
            None => Some(3.0),
            Some(2) => Some(7.0),
            Some(3) => Some(9.5),
            group => panic!("unexpected group: {group:?}"),
        };
        assert_eq!(
            AvgState::decode(avg_states.value(index)).unwrap().average(),
            expected
        );
    }
    let merged_table = MemTable::table("merged_states", merged_batch);
    query_engine
        .engine_state()
        .catalog_manager()
        .as_any()
        .downcast_ref::<catalog::memory::MemoryCatalogManager>()
        .unwrap()
        .register_table_sync(RegisterTableRequest {
            catalog: "greptime".to_string(),
            schema: "public".to_string(),
            table_name: "merged_states".to_string(),
            table_id: 4097,
            table: merged_table,
        })
        .unwrap();
    let checks = "SELECT grp, sum(total) AS total, hll_count(hll_merge(hll_a)) AS hll_a, hll_count(hll_merge(hll_b)) AS hll_b, stddev_pop_calc(stddev_pop_merge(stddev_state)) AS stddev, uddsketch_calc(0.5, uddsketch_merge(128, 0.000001, percentile_a)) AS p50_a, uddsketch_calc(0.5, uddsketch_merge(256, 0.02, percentile_b)) AS p50_b FROM merged_states GROUP BY grp ORDER BY grp NULLS FIRST";
    let checks_plan = sql_to_df_plan(QueryContext::arc(), query_engine.clone(), checks, false)
        .await
        .unwrap();
    let checks_output = query_engine
        .execute(checks_plan, QueryContext::arc())
        .await
        .unwrap();
    let OutputData::Stream(checks_stream) = checks_output.data else {
        panic!("expected state check execution to be a stream");
    };
    let checks_batches = util::collect(checks_stream).await.unwrap();
    let checks_schema = checks_batches.first().unwrap().schema.clone();
    let checks = merge_record_batches(checks_schema, &checks_batches).unwrap();
    assert_eq!(checks.num_rows(), 3);
    assert_eq!(
        checks
            .schema
            .column_schemas()
            .iter()
            .map(|column| column.name.as_str())
            .collect::<Vec<_>>(),
        vec!["grp", "total", "hll_a", "hll_b", "stddev", "p50_a", "p50_b"]
    );
    let group = checks.column(0).as_primitive::<Int64Type>();
    let total = checks.column(1).as_primitive::<UInt64Type>();
    let hll_a = checks.column(2).as_primitive::<UInt64Type>();
    let hll_b = checks.column(3).as_primitive::<UInt64Type>();
    let stddev = checks.column(4).as_primitive::<Float64Type>();
    let p50_a = checks.column(5).as_primitive::<Float64Type>();
    let p50_b = checks.column(6).as_primitive::<Float64Type>();
    assert_eq!(group.null_count(), 1);
    assert_eq!(total.null_count(), 0);
    assert_eq!(hll_a.null_count(), 0);
    assert_eq!(hll_b.null_count(), 0);
    assert_eq!(stddev.null_count(), 0);
    assert_eq!(p50_a.null_count(), 0);
    assert_eq!(p50_b.null_count(), 0);
    for (index, expected) in [
        (None, 15_u64, 5_u64, 2_f64.sqrt(), 3_f64, 3_f64),
        (
            Some(2_i64),
            21_u64,
            3_u64,
            (2_f64 / 3.0).sqrt(),
            7_f64,
            7_f64,
        ),
        (Some(3_i64), 19_u64, 2_u64, 0.5_f64, 10_f64, 10_f64),
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(
            (!group.is_null(index)).then(|| group.value(index)),
            expected.0
        );
        assert_eq!(total.value(index), expected.1);
        assert_eq!(hll_a.value(index), expected.2);
        assert_eq!(hll_b.value(index), expected.2);
        assert!((stddev.value(index) - expected.3).abs() < 1e-12);
        // UDDSketch's relative-error bounds are 1e-6 and 2e-2 respectively.
        assert!((p50_a.value(index) - expected.4).abs() <= expected.4 * 0.000001);
        assert!((p50_b.value(index) - expected.5).abs() <= expected.5 * 0.02);
    }

    let empty_state_plan = sql_to_df_plan(
        QueryContext::arc(),
        query_engine.clone(),
        "SELECT hll(CAST(NULL AS VARCHAR)) AS hll_a, hll(CAST(NULL AS VARCHAR)) AS hll_b, uddsketch_state(128, 0.000001, CAST(NULL AS DOUBLE)) AS percentile_a, uddsketch_state(256, 0.02, CAST(NULL AS DOUBLE)) AS percentile_b, stddev_pop_state(CAST(NULL AS DOUBLE)) AS stddev_state, sum(number) AS total, CASE WHEN number <= 5 THEN CAST(NULL AS BIGINT) WHEN number <= 8 THEN 2 ELSE 3 END AS grp FROM numbers_with_ts WHERE number = 10 GROUP BY grp",
        false,
    )
    .await
    .unwrap();
    let empty_state_analysis = analyze_incremental_aggregate_plan(&empty_state_plan)
        .unwrap()
        .unwrap();
    assert!(empty_state_analysis.unsupported_exprs.is_empty());
    let empty_state_rewritten = rewrite_incremental_aggregate_with_sink_merge(
        &empty_state_plan,
        &empty_state_analysis,
        &query_engine,
        MemTable::table("empty_state_sink", empty_state_sink_batch),
        &[
            "greptime".to_string(),
            "public".to_string(),
            "empty_state_sink".to_string(),
        ],
        None,
    )
    .await
    .unwrap();
    let empty_state_output = query_engine
        .execute(empty_state_rewritten, QueryContext::arc())
        .await
        .unwrap();
    let OutputData::Stream(empty_state_stream) = empty_state_output.data else {
        panic!("expected empty state merge to execute as a stream");
    };
    let empty_state_batches = util::collect(empty_state_stream).await.unwrap();
    let empty_state_schema = empty_state_batches.first().unwrap().schema.clone();
    let empty_state_batch = merge_record_batches(empty_state_schema, &empty_state_batches).unwrap();
    assert_eq!(empty_state_batch.num_rows(), 1);
    let group_index = empty_state_batch
        .schema
        .column_index_by_name("grp")
        .unwrap();
    let total_index = empty_state_batch
        .schema
        .column_index_by_name("total")
        .unwrap();
    let group = empty_state_batch
        .column(group_index)
        .as_primitive::<Int64Type>();
    let total = empty_state_batch
        .column(total_index)
        .as_primitive::<UInt64Type>();
    assert!(!group.is_null(0));
    assert_eq!(group.value(0), 3);
    assert!(!total.is_null(0));
    assert_eq!(total.value(0), 10);
    let empty_state_table = MemTable::table("empty_states", empty_state_batch);
    query_engine
        .engine_state()
        .catalog_manager()
        .as_any()
        .downcast_ref::<catalog::memory::MemoryCatalogManager>()
        .unwrap()
        .register_table_sync(RegisterTableRequest {
            catalog: "greptime".to_string(),
            schema: "public".to_string(),
            table_name: "empty_states".to_string(),
            table_id: 4098,
            table: empty_state_table,
        })
        .unwrap();
    let empty_checks_plan = sql_to_df_plan(
        QueryContext::arc(),
        query_engine.clone(),
        "SELECT hll_count(hll_merge(hll_a)) AS hll, stddev_pop_calc(stddev_pop_merge(stddev_state)) AS stddev, uddsketch_calc(0.5, uddsketch_merge(128, 0.000001, percentile_a)) AS p50_a, uddsketch_calc(0.5, uddsketch_merge(256, 0.02, percentile_b)) AS p50_b FROM empty_states",
        false,
    )
    .await
    .unwrap();
    let empty_checks_output = query_engine
        .execute(empty_checks_plan, QueryContext::arc())
        .await
        .unwrap();
    let OutputData::Stream(empty_checks_stream) = empty_checks_output.data else {
        panic!("expected empty state check to execute as a stream");
    };
    let empty_checks_batches = util::collect(empty_checks_stream).await.unwrap();
    let empty_checks_schema = empty_checks_batches.first().unwrap().schema.clone();
    let empty_checks = merge_record_batches(empty_checks_schema, &empty_checks_batches).unwrap();
    assert_eq!(empty_checks.num_rows(), 1);
    assert_eq!(
        empty_checks.column(0).as_primitive::<UInt64Type>().value(0),
        0
    );
    assert!(
        empty_checks
            .column(1)
            .as_primitive::<Float64Type>()
            .is_null(0)
    );
    assert!(
        empty_checks
            .column(2)
            .as_primitive::<Float64Type>()
            .is_null(0)
    );
    assert!(
        empty_checks
            .column(3)
            .as_primitive::<Float64Type>()
            .is_null(0)
    );
}

#[tokio::test]
async fn test_analyze_incremental_aggregate_plan_state_producer_metadata_and_rejections() {
    let analysis = analyze_test_sql(
        "SELECT hll(CAST(number AS VARCHAR)) AS hll_state, \
         stddev_pop_state(number) AS stddev_state, \
         uddsketch_state(128, 0.000001, number) AS percentile_state, ts \
         FROM numbers_with_ts GROUP BY ts",
    )
    .await;
    assert!(analysis.unsupported_exprs.is_empty());
    let percentile = analysis
        .merge_columns
        .iter()
        .find(|column| column.output_field_name == "percentile_state")
        .unwrap();
    let IncrementalAggregateMergeOp::StateDeltaMerge {
        function_name,
        params,
    } = &percentile.merge_op
    else {
        panic!("expected UDDSketch state delta merge");
    };
    assert_eq!(*function_name, "__uddsketch_state_delta_merge");
    assert_eq!(params.len(), 2);
    assert!(matches!(
        params[0],
        Expr::Literal(ScalarValue::Int64(Some(128)), _)
    ));
    assert!(matches!(
        params[1],
        Expr::Literal(ScalarValue::Float64(Some(rate)), _) if rate == 0.000001
    ));

    for sql in [
        "SELECT uddsketch_state(CAST(number AS BIGINT), 0.01, number) AS state, ts FROM numbers_with_ts GROUP BY ts",
        "SELECT uddsketch_state(128, NULL, number) AS state, ts FROM numbers_with_ts GROUP BY ts",
        "SELECT uddsketch_state(NULL, 0.01, number) AS state, ts FROM numbers_with_ts GROUP BY ts",
        "SELECT avg(number) AS state, ts FROM numbers_with_ts GROUP BY ts",
        "SELECT stddev_pop(number) AS state, ts FROM numbers_with_ts GROUP BY ts",
    ] {
        let analysis = analyze_test_sql(sql).await;
        assert!(!analysis.unsupported_exprs.is_empty(), "must reject {sql}");
    }
}

#[tokio::test]
async fn test_analyze_incremental_aggregate_plan_rejects_distinct() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let sql = "SELECT count(distinct number) AS number, ts FROM numbers_with_ts GROUP BY ts";
    let plan = sql_to_df_plan(ctx, query_engine, sql, false).await.unwrap();

    let analysis = analyze_incremental_aggregate_plan(&plan).unwrap().unwrap();
    assert!(!analysis.unsupported_exprs.is_empty());
}

#[tokio::test]
async fn test_analyze_incremental_aggregate_plan_rejects_coalesce_wrapped_aggregate() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    // COALESCE wraps the aggregate output — the wrapper is not merge-transparent,
    // so the analyzer should mark the aggregate as unsupported rather than
    // attempting an unsafe incremental rewrite.
    let sql =
        "SELECT COALESCE(max(number), 0) AS coalesced_max, ts FROM numbers_with_ts GROUP BY ts";
    let plan = sql_to_df_plan(ctx, query_engine, sql, false).await.unwrap();
    let analysis = analyze_incremental_aggregate_plan(&plan).unwrap().unwrap();
    // Non-transparent wrapper → alias unresolvable → unsupported
    assert!(
        !analysis.unsupported_exprs.is_empty(),
        "COALESCE-wrapped aggregate should be unsupported"
    );
    assert!(
        analysis.merge_columns.is_empty(),
        "COALESCE-wrapped aggregate should have no merge columns"
    );
}

#[tokio::test]
async fn test_rewrite_incremental_aggregate_with_left_join() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let sql = "SELECT max(number) AS number, ts FROM numbers_with_ts GROUP BY ts";
    let plan = sql_to_df_plan(ctx.clone(), query_engine.clone(), sql, false)
        .await
        .unwrap();
    let analysis = analyze_incremental_aggregate_plan(&plan).unwrap().unwrap();
    let sink_table_name = [
        "greptime".to_string(),
        "public".to_string(),
        "numbers_with_ts".to_string(),
    ];
    let (sink_table, _) = get_table_info_df_schema(
        query_engine.engine_state().catalog_manager().clone(),
        sink_table_name.clone(),
    )
    .await
    .unwrap();

    let rewritten = rewrite_incremental_aggregate_with_sink_merge(
        &plan,
        &analysis,
        &query_engine,
        sink_table.clone(),
        &sink_table_name,
        None,
    )
    .await
    .unwrap();

    let expected = expected_left_join_rewrite(
        &plan,
        sink_table,
        &sink_table_name,
        vec![unqualified_col("ts"), unqualified_col("number")],
        vec![unqualified_col("ts"), unqualified_col("number")],
        (
            vec![qualified_column("__flow_delta", "ts")],
            vec![qualified_column("__flow_sink", "ts")],
        ),
        vec![
            max_merge_expr("number"),
            qualified_col("__flow_delta", "ts").alias("ts"),
        ],
    );
    assert_same_logical_plan(&rewritten, &expected);
}

#[tokio::test]
async fn test_rewrite_incremental_aggregate_filters_sink_dirty_time_window() {
    // This verifies the rewrite placement when callers supply a sink predicate.
    // The production incremental flow path currently leaves sink scans
    // unfiltered for correctness and relies on future dynamic filters for
    // pruning.
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let sql = "SELECT max(number) AS number, date_bin(INTERVAL '1 second', ts) AS time_window FROM numbers_with_ts GROUP BY time_window";
    let plan = sql_to_df_plan(ctx.clone(), query_engine.clone(), sql, false)
        .await
        .unwrap();
    let analysis = analyze_incremental_aggregate_plan(&plan).unwrap().unwrap();
    let sink_table = time_window_u32_table("time_window_sink");
    let sink_table_name = [
        "greptime".to_string(),
        "public".to_string(),
        "time_window_sink".to_string(),
    ];
    let dirty_filter = FilterExprInfo {
        expr: unqualified_col("ts"),
        col_name: "ts".to_string(),
        time_ranges: vec![(
            Timestamp::new_millisecond(0),
            Timestamp::new_millisecond(1000),
        )],
        window_size: chrono::Duration::seconds(1),
    };
    let sink_filter = dirty_filter
        .predicate_for_col("time_window")
        .unwrap()
        .unwrap();

    let rewritten = rewrite_incremental_aggregate_with_sink_merge(
        &plan,
        &analysis,
        &query_engine,
        sink_table.clone(),
        &sink_table_name,
        Some(sink_filter.clone()),
    )
    .await
    .unwrap();

    let expected = expected_left_join_rewrite_with_sink_filter(
        &plan,
        sink_table,
        &sink_table_name,
        vec![unqualified_col("time_window"), unqualified_col("number")],
        vec![unqualified_col("time_window"), unqualified_col("number")],
        Some(sink_filter),
        (
            vec![qualified_column("__flow_delta", "time_window")],
            vec![qualified_column("__flow_sink", "time_window")],
        ),
        vec![
            max_merge_expr("number"),
            qualified_col("__flow_delta", "time_window").alias("time_window"),
        ],
    );
    assert_same_logical_plan(&rewritten, &expected);
}

#[tokio::test]
async fn test_analyze_incremental_aggregate_plan_rejects_global_aggregate() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let testcases = [
        "SELECT max(number) AS number FROM numbers_with_ts",
        "SELECT max(number) AS number, 42 AS lit FROM numbers_with_ts",
        "SELECT count(*) AS cnt, sum(number) AS total FROM numbers_with_ts",
    ];

    for sql in testcases {
        let plan = sql_to_df_plan(ctx.clone(), query_engine.clone(), sql, false)
            .await
            .unwrap();
        let analysis = analyze_incremental_aggregate_plan(&plan).unwrap().unwrap();
        assert_unsupported(&analysis, "global aggregate");
    }
}

#[tokio::test]
async fn test_rewrite_incremental_aggregate_rejects_empty_group_keys() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let sql = "SELECT max(number) AS number FROM numbers_with_ts";
    let plan = sql_to_df_plan(ctx, query_engine.clone(), sql, false)
        .await
        .unwrap();
    let analysis = IncrementalAggregateAnalysis {
        group_key_names: vec![],
        merge_columns: vec![IncrementalAggregateMergeColumn::new(
            "number".to_string(),
            IncrementalAggregateMergeOp::Max,
        )],
        literal_columns: vec![],
        output_field_names: vec!["number".to_string()],
        unsupported_exprs: vec![],
    };

    let sink_table = single_row_u32_table("global_guard_sink", vec!["number"]);
    let sink_table_name = [
        "greptime".to_string(),
        "public".to_string(),
        "global_guard_sink".to_string(),
    ];
    let err = rewrite_incremental_aggregate_with_sink_merge(
        &plan,
        &analysis,
        &query_engine,
        sink_table,
        &sink_table_name,
        None,
    )
    .await
    .unwrap_err();
    let err = format!("{err:?}");
    assert!(
        err.contains("global aggregate query is not supported"),
        "rewrite should defensively reject empty group keys: {err}"
    );
}

#[tokio::test]
async fn test_rewrite_incremental_aggregate_preserves_raw_aggregate_field_name() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let sql = "SELECT max(number), number FROM numbers_with_ts GROUP BY number";
    let plan = sql_to_df_plan(ctx, query_engine.clone(), sql, false)
        .await
        .unwrap();
    let analysis = analyze_incremental_aggregate_plan(&plan).unwrap().unwrap();
    assert!(analysis.unsupported_exprs.is_empty());

    let raw_field_name = "max(numbers_with_ts.number)";
    let sink_table = single_row_u32_table("raw_aggregate_sink", vec!["number", raw_field_name]);
    let sink_table_name = [
        "greptime".to_string(),
        "public".to_string(),
        "raw_aggregate_sink".to_string(),
    ];
    let rewritten = rewrite_incremental_aggregate_with_sink_merge(
        &plan,
        &analysis,
        &query_engine,
        sink_table.clone(),
        &sink_table_name,
        None,
    )
    .await
    .unwrap();

    let rewritten_fields = rewritten
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect::<Vec<_>>();
    assert!(rewritten_fields.contains(&raw_field_name.to_string()));
    let expected = expected_left_join_rewrite(
        &plan,
        sink_table,
        &sink_table_name,
        vec![unqualified_col("number"), unqualified_col(raw_field_name)],
        vec![unqualified_col("number"), unqualified_col(raw_field_name)],
        (
            vec![qualified_column("__flow_delta", "number")],
            vec![qualified_column("__flow_sink", "number")],
        ),
        vec![
            max_merge_expr(raw_field_name),
            qualified_col("__flow_delta", "number").alias("number"),
        ],
    );
    assert_same_logical_plan(&rewritten, &expected);
}

#[tokio::test]
async fn test_null_cast() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let sql = "SELECT NULL::DOUBLE FROM numbers_with_ts";
    let plan = sql_to_df_plan(ctx, query_engine.clone(), sql, false)
        .await
        .unwrap();

    let _sub_plan = DFLogicalSubstraitConvertor {}
        .encode(&plan, DefaultSerializer)
        .unwrap();
}

#[tokio::test]
async fn test_analyze_incremental_aggregate_plan_rejects_cast_wrapped_alias() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let testcases = [
        "SELECT CAST(sum(number) AS BIGINT) AS total, ts FROM numbers_with_ts GROUP BY ts",
        "SELECT TRY_CAST(sum(number) AS BIGINT) AS total, ts FROM numbers_with_ts GROUP BY ts",
    ];

    for sql in testcases {
        let plan = sql_to_df_plan(ctx.clone(), query_engine.clone(), sql, false)
            .await
            .unwrap();
        let analysis = analyze_incremental_aggregate_plan(&plan).unwrap().unwrap();
        assert!(
            !analysis.unsupported_exprs.is_empty(),
            "CAST/TryCast-wrapped aggregate output should be unsupported for SQL: {sql}"
        );
    }
}

#[tokio::test]
async fn test_gen_plan_with_matching_schema_last_non_null_rejects_missing_primary_key_column() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    // Sink table with primary_key_indices=[0] ("number"), time_index="ts", and merge_mode=last_non_null.
    // The flow query omits "number", which is a required primary-key column.
    let sink_schema = Arc::new(Schema::new(vec![
        ColumnSchema::new("number", ConcreteDataType::uint32_datatype(), true),
        ColumnSchema::new(
            "ts",
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
        )
        .with_time_index(true),
        ColumnSchema::new("optional_value", ConcreteDataType::uint32_datatype(), true),
    ]));

    let err = gen_plan_with_matching_schema(
        "SELECT ts FROM numbers_with_ts",
        ctx,
        query_engine,
        sink_schema,
        &[0],
        true,
    )
    .await
    .unwrap_err()
    .to_string();

    assert!(
        err.contains(
            "required by sink table are missing from flow output when merge_mode=last_non_null"
        ),
        "{err}"
    );
    assert!(err.contains("number"), "{err}");
}

#[tokio::test]
async fn test_gen_plan_with_matching_schema_last_non_null_rejects_missing_time_index_column() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    // Sink table with primary_key_indices=[0] ("number"), time_index="ts", and merge_mode=last_non_null.
    // The flow query omits "ts", which is a required time-index column.
    let sink_schema = Arc::new(Schema::new(vec![
        ColumnSchema::new("number", ConcreteDataType::uint32_datatype(), true),
        ColumnSchema::new(
            "ts",
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
        )
        .with_time_index(true),
        ColumnSchema::new("optional_value", ConcreteDataType::uint32_datatype(), true),
    ]));

    let err = gen_plan_with_matching_schema(
        "SELECT number FROM numbers_with_ts",
        ctx,
        query_engine,
        sink_schema,
        &[0],
        true,
    )
    .await
    .unwrap_err()
    .to_string();

    assert!(
        err.contains(
            "required by sink table are missing from flow output when merge_mode=last_non_null"
        ),
        "{err}"
    );
    assert!(err.contains("ts"), "{err}");
}

#[tokio::test]
async fn test_gen_plan_with_matching_schema_last_non_null_rejects_extra_flow_column() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    // Sink table with merge_mode=last_non_null.
    // Sink has 3 columns: number (pk), ts (time_index), optional_value (nullable).
    // Flow outputs: number, number AS extra, ts → "extra" is not in sink schema.
    // query_col_cnt(3) <= table_col_cnt(3), so the extra branch is reached.
    let sink_schema = Arc::new(Schema::new(vec![
        ColumnSchema::new("number", ConcreteDataType::uint32_datatype(), true),
        ColumnSchema::new(
            "ts",
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
        )
        .with_time_index(true),
        ColumnSchema::new("optional_value", ConcreteDataType::uint32_datatype(), true),
    ]));

    let err = gen_plan_with_matching_schema(
        "SELECT number, number AS extra, ts FROM numbers_with_ts",
        ctx,
        query_engine,
        sink_schema,
        &[0],
        true,
    )
    .await
    .unwrap_err()
    .to_string();

    assert!(err.contains("extra column(s)"), "{err}");
    assert!(err.contains("extra"), "{err}");
    assert!(
        err.contains("Flow output schema does not match sink table schema"),
        "{err}"
    );
}

#[test]
fn test_df_plan_to_sql_quotes_colon_table_name() {
    // Prometheus-style table names contain ':' (e.g.
    // `kube_pod_cpu_cores:sum`). The unparser dialect must quote them,
    // otherwise the re-parsed SQL is invalid (`keyword: :`).
    let table = single_row_u32_table("kube_pod_cpu_cores:sum", vec!["value"]);
    let provider = Arc::new(DfTableProviderAdapter::new(table));
    let table_source = Arc::new(DefaultTableSource::new(provider));
    let table_ref = TableReference::full("catalog", "schema", "kube_pod_cpu_cores:sum");
    let plan = LogicalPlanBuilder::scan(table_ref, table_source, None)
        .unwrap()
        .build()
        .unwrap();

    let sql = df_plan_to_sql(&plan).unwrap();
    assert!(
        sql.contains("\"kube_pod_cpu_cores:sum\""),
        "expected quoted table name in {sql}"
    );
    // The only occurrence of `cores:sum` must be inside the quoted identifier.
    assert_eq!(
        sql.matches("cores:sum").count(),
        1,
        "colon should only appear inside quotes in {sql}"
    );
}

#[test]
fn test_df_plan_to_sql_does_not_quote_plain_lowercase() {
    let table = single_row_u32_table("plain_table", vec!["value"]);
    let provider = Arc::new(DfTableProviderAdapter::new(table));
    let table_source = Arc::new(DefaultTableSource::new(provider));
    let table_ref = TableReference::full("catalog", "schema", "plain_table");
    let plan = LogicalPlanBuilder::scan(table_ref, table_source, None)
        .unwrap()
        .project(vec![datafusion_expr::col("value")])
        .unwrap()
        .build()
        .unwrap();

    let sql = df_plan_to_sql(&plan).unwrap();
    assert!(
        sql.contains("plain_table") && !sql.contains("\"plain_table\""),
        "plain lowercase table should stay unquoted in {sql}"
    );
    // `value` is not a reserved word, so the column stays unquoted.
    assert!(
        sql.contains("plain_table.value"),
        "column unquoted in {sql}"
    );
    assert!(!sql.contains('`'), "no backtick quoting in {sql}");
}

#[test]
fn test_df_plan_to_sql_quotes_digit_leading_table_name() {
    // A table literally named `123metrics` starts with a digit and must be
    // quoted, otherwise the re-parsed SQL is invalid.
    let table = single_row_u32_table("123metrics", vec!["value"]);
    let provider = Arc::new(DfTableProviderAdapter::new(table));
    let table_source = Arc::new(DefaultTableSource::new(provider));
    let table_ref = TableReference::full("catalog", "schema", "123metrics");
    let plan = LogicalPlanBuilder::scan(table_ref, table_source, None)
        .unwrap()
        .project(vec![datafusion_expr::col("value")])
        .unwrap()
        .build()
        .unwrap();

    let sql = df_plan_to_sql(&plan).unwrap();
    assert!(
        sql.contains("\"123metrics\""),
        "expected digit-leading table name quoted in {sql}"
    );
}
