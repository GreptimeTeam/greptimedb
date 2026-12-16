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

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, Int32Array, TimestampMillisecondArray, TimestampNanosecondArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::ScalarValue;
use datafusion::datasource::{MemTable, provider_as_source};
use datafusion::execution::{FunctionRegistry, SessionStateBuilder};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder, col, lit};
use datafusion::prelude::SessionContext;
use substrait::extension_serializer::ExtensionSerializer;
use substrait::{DFLogicalSubstraitConvertor, SubstraitPlan};

const TABLE_NAME: &str = "arrow_cast_transport_input";
const SOURCE_TS_MS: i64 = 1002;
const TARGET_TYPE: &str = "Timestamp(Nanosecond, Some(\"+08:00\"))";
// 1002 ms read as +08:00 wall time is 1970-01-01 00:00:01.002+08:00.
const EXPECTED_RAW_TS_NS: i64 = -28_798_998_000_000;
const EXPECTED_HOUR: i32 = 0;

fn strip_alias(mut expr: &Expr) -> &Expr {
    while let Expr::Alias(alias) = expr {
        expr = alias.expr.as_ref();
    }
    expr
}

fn probe_rows(batches: &[RecordBatch]) -> Vec<(i64, Option<String>, i32)> {
    let mut rows = Vec::new();
    for batch in batches {
        assert_eq!(batch.num_columns(), 2);
        assert_eq!(
            batch.schema().field(0).data_type(),
            &DataType::Timestamp(TimeUnit::Nanosecond, Some("+08:00".into()))
        );
        let ts = batch
            .column(0)
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .expect("casted timestamp column");
        assert_eq!(ts.timezone(), Some("+08:00"));
        let hour = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("date_part hour column");
        for row in 0..batch.num_rows() {
            rows.push((
                ts.value(row),
                ts.timezone().map(str::to_owned),
                hour.value(row),
            ));
        }
    }
    rows
}

#[tokio::test]
async fn arrow_cast_udf_survives_substrait_transport_with_timezone() {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "ts",
        DataType::Timestamp(TimeUnit::Millisecond, None),
        false,
    )]));
    let ts_column: Arc<dyn Array> = Arc::new(TimestampMillisecondArray::from(vec![SOURCE_TS_MS]));
    let batch = RecordBatch::try_new(schema.clone(), vec![ts_column]).unwrap();
    let provider = Arc::new(MemTable::try_new(schema, vec![vec![batch]]).unwrap());
    let state = SessionStateBuilder::new()
        .with_default_features()
        .with_serializer_registry(Arc::new(ExtensionSerializer))
        .build();
    let context = SessionContext::new_with_state(state);
    context
        .register_table(TABLE_NAME, provider.clone())
        .unwrap();

    let state = context.state();
    let arrow_cast_udf = state.udf("arrow_cast").expect("built-in arrow_cast UDF");
    let date_part_udf = state.udf("date_part").expect("built-in date_part UDF");

    let casted = Expr::ScalarFunction(ScalarFunction::new_udf(
        arrow_cast_udf,
        vec![col("ts"), lit(TARGET_TYPE)],
    ));
    let hour = Expr::ScalarFunction(ScalarFunction::new_udf(
        date_part_udf,
        vec![lit("hour"), casted.clone()],
    ));
    let plan = LogicalPlanBuilder::scan(TABLE_NAME, provider_as_source(provider), None)
        .unwrap()
        .project(vec![casted.alias("casted_ts"), hour.alias("hour")])
        .unwrap()
        .build()
        .unwrap();

    let converter = DFLogicalSubstraitConvertor;
    let bytes = converter.encode(&plan, ExtensionSerializer).unwrap();
    let decoded = converter.decode(bytes, state).await.unwrap();

    let LogicalPlan::Projection(projection) = &decoded else {
        panic!("expected decoded projection, got: {decoded:?}");
    };
    assert_eq!(projection.expr.len(), 2);
    let Expr::ScalarFunction(cast_fn) = strip_alias(&projection.expr[0]) else {
        panic!(
            "expected decoded arrow_cast to stay a scalar UDF call before optimization, got: {:?}",
            projection.expr[0]
        );
    };
    assert_eq!(cast_fn.name(), "arrow_cast");
    assert_eq!(cast_fn.args.len(), 2);
    assert!(matches!(&cast_fn.args[0], Expr::Column(column) if column.name == "ts"));
    assert!(matches!(
        &cast_fn.args[1],
        Expr::Literal(ScalarValue::Utf8(Some(target)), _) if target == TARGET_TYPE
    ));
    let Expr::ScalarFunction(hour_fn) = strip_alias(&projection.expr[1]) else {
        panic!(
            "expected decoded date_part scalar function, got: {:?}",
            projection.expr[1]
        );
    };
    assert_eq!(hour_fn.name(), "date_part");
    assert!(matches!(
        &hour_fn.args[0],
        Expr::Literal(ScalarValue::Utf8(Some(part)), _) if part == "hour"
    ));
    let Expr::ScalarFunction(inner_cast) = strip_alias(&hour_fn.args[1]) else {
        panic!(
            "expected date_part to wrap decoded arrow_cast, got: {:?}",
            hour_fn.args[1]
        );
    };
    assert_eq!(inner_cast.name(), "arrow_cast");
    assert_eq!(
        decoded.schema().field(0).data_type(),
        &DataType::Timestamp(TimeUnit::Nanosecond, Some("+08:00".into()))
    );
    assert_eq!(decoded.schema().field(1).data_type(), &DataType::Int32);

    let pre = context
        .execute_logical_plan(plan)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let post = context
        .execute_logical_plan(decoded)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let expected = vec![(
        EXPECTED_RAW_TS_NS,
        Some("+08:00".to_string()),
        EXPECTED_HOUR,
    )];
    assert_eq!(probe_rows(&pre), expected);
    assert_eq!(probe_rows(&post), expected);
}
