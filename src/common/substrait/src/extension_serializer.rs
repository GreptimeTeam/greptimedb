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

use datafusion::error::Result;
use datafusion::execution::registry::SerializerRegistry;
use datafusion_common::DataFusionError;
use datafusion_expr::UserDefinedLogicalNode;
use promql::extension_plan::{
    Absent, EmptyMetric, FusedSeries, HistogramFold, InstantManipulate, RangeManipulate,
    RawSeriesSource, ScalarCalculate, SeriesDivide, SeriesNormalize, UnionDistinctOn,
};

#[derive(Debug)]
pub struct ExtensionSerializer;

impl SerializerRegistry for ExtensionSerializer {
    /// Serialize this node to a byte array. This serialization should not include
    /// input plans.
    fn serialize_logical_plan(&self, node: &dyn UserDefinedLogicalNode) -> Result<Vec<u8>> {
        match node.name() {
            name if name == FusedSeries::name() => {
                let fused = node
                    .as_any()
                    .downcast_ref::<FusedSeries>()
                    .expect("Failed to downcast to FusedSeries");
                fused.serialize()
            }
            name if name == InstantManipulate::name() => {
                let instant_manipulate = node
                    .as_any()
                    .downcast_ref::<InstantManipulate>()
                    .expect("Failed to downcast to InstantManipulate");
                Ok(instant_manipulate.serialize())
            }
            name if name == SeriesNormalize::name() => {
                let series_normalize = node
                    .as_any()
                    .downcast_ref::<SeriesNormalize>()
                    .expect("Failed to downcast to SeriesNormalize");
                Ok(series_normalize.serialize())
            }
            name if name == RangeManipulate::name() => {
                let range_manipulate = node
                    .as_any()
                    .downcast_ref::<RangeManipulate>()
                    .expect("Failed to downcast to RangeManipulate");
                Ok(range_manipulate.serialize())
            }
            name if name == ScalarCalculate::name() => {
                let scalar_calculate = node
                    .as_any()
                    .downcast_ref::<ScalarCalculate>()
                    .expect("Failed to downcast to ScalarCalculate");
                Ok(scalar_calculate.serialize())
            }
            name if name == SeriesDivide::name() => {
                let series_divide = node
                    .as_any()
                    .downcast_ref::<SeriesDivide>()
                    .expect("Failed to downcast to SeriesDivide");
                Ok(series_divide.serialize())
            }
            name if name == Absent::name() => {
                let absent = node
                    .as_any()
                    .downcast_ref::<Absent>()
                    .expect("Failed to downcast to Absent");
                Ok(absent.serialize())
            }
            name if name == HistogramFold::name() => {
                let histogram_fold = node
                    .as_any()
                    .downcast_ref::<HistogramFold>()
                    .expect("Failed to downcast to HistogramFold");
                histogram_fold.serialize()
            }
            name if name == UnionDistinctOn::name() => {
                let union_distinct_on = node
                    .as_any()
                    .downcast_ref::<UnionDistinctOn>()
                    .expect("Failed to downcast to UnionDistinctOn");
                Ok(union_distinct_on.serialize())
            }
            name if name == RawSeriesSource::name() => {
                let raw_series_source = node
                    .as_any()
                    .downcast_ref::<RawSeriesSource>()
                    .expect("Failed to downcast to RawSeriesSource");
                Ok(raw_series_source.serialize())
            }
            name if name == EmptyMetric::name() => Err(DataFusionError::Substrait(
                "EmptyMetric should not be serialized".to_string(),
            )),
            other => Err(DataFusionError::NotImplemented(format!(
                "Serizlize logical plan for {}",
                other
            ))),
        }
    }

    /// Deserialize user defined logical plan node ([UserDefinedLogicalNode]) from
    /// bytes.
    fn deserialize_logical_plan(
        &self,
        name: &str,
        bytes: &[u8],
    ) -> Result<Arc<dyn UserDefinedLogicalNode>> {
        match name {
            name if name == FusedSeries::name() => Ok(Arc::new(FusedSeries::deserialize(bytes)?)),
            name if name == InstantManipulate::name() => {
                let instant_manipulate = InstantManipulate::deserialize(bytes)?;
                Ok(Arc::new(instant_manipulate))
            }
            name if name == SeriesNormalize::name() => {
                let series_normalize = SeriesNormalize::deserialize(bytes)?;
                Ok(Arc::new(series_normalize))
            }
            name if name == RangeManipulate::name() => {
                let range_manipulate = RangeManipulate::deserialize(bytes)?;
                Ok(Arc::new(range_manipulate))
            }
            name if name == SeriesDivide::name() => {
                let series_divide = SeriesDivide::deserialize(bytes)?;
                Ok(Arc::new(series_divide))
            }
            name if name == ScalarCalculate::name() => {
                let scalar_calculate = ScalarCalculate::deserialize(bytes)?;
                Ok(Arc::new(scalar_calculate))
            }
            name if name == Absent::name() => {
                let absent = Absent::deserialize(bytes)?;
                Ok(Arc::new(absent))
            }
            name if name == HistogramFold::name() => {
                let histogram_fold = HistogramFold::deserialize(bytes)?;
                Ok(Arc::new(histogram_fold))
            }
            name if name == UnionDistinctOn::name() => {
                let union_distinct_on = UnionDistinctOn::deserialize(bytes)?;
                Ok(Arc::new(union_distinct_on))
            }
            name if name == RawSeriesSource::name() => {
                Ok(Arc::new(RawSeriesSource::deserialize(bytes)?))
            }
            name if name == EmptyMetric::name() => Err(DataFusionError::Substrait(
                "EmptyMetric should not be deserialized".to_string(),
            )),
            other => Err(DataFusionError::NotImplemented(format!(
                "Deserialize logical plan for {}",
                other
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{
        Array, Int32Array, TimestampMillisecondArray, TimestampNanosecondArray,
    };
    use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::common::ScalarValue;
    use datafusion::datasource::{MemTable, provider_as_source};
    use datafusion::execution::SessionStateBuilder;
    use datafusion::functions::datetime::date_part;
    use datafusion::logical_expr::{
        Cast, Expr, Extension, LogicalPlan, LogicalPlanBuilder, TryCast, col, lit,
    };
    use datafusion::prelude::SessionContext;

    use super::*;
    use crate::{DFLogicalSubstraitConvertor, SubstraitPlan};

    #[tokio::test]
    async fn raw_series_source_substrait_roundtrip_restores_scan() {
        let table_name = "raw_source_input";
        let input_schema = Arc::new(Schema::new(vec![
            Field::new("z", DataType::Utf8, false),
            Field::new("value_b", DataType::Float64, false),
            Field::new("value_a", DataType::Float64, false),
            Field::new("a", DataType::Utf8, false),
            Field::new("unused", DataType::Utf8, true),
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
        ]));
        let provider = Arc::new(MemTable::try_new(input_schema, vec![vec![]]).unwrap());
        let filter = col("raw_source_input.z").eq(lit("web-1"));
        let input = LogicalPlanBuilder::scan_with_filters(
            table_name,
            provider_as_source(provider.clone()),
            Some(vec![0, 3, 2, 1, 5]),
            vec![filter],
        )
        .unwrap()
        .build()
        .unwrap();
        let LogicalPlan::TableScan(expected_scan) = &input else {
            panic!("expected table scan");
        };
        let expected_projection = expected_scan.projection.clone();
        let expected_schema = Arc::clone(&expected_scan.projected_schema);
        let expected_filters = expected_scan.filters.clone();
        let source = RawSeriesSource::try_new(
            Arc::from("http_requests_total"),
            vec!["z".into(), "a".into()],
            vec!["value_b".into(), "value_a".into()],
            input,
        )
        .unwrap();
        let expected_source_schema = Arc::clone(source.schema());
        let plan = LogicalPlan::Extension(Extension {
            node: Arc::new(source),
        });
        let converter = DFLogicalSubstraitConvertor;
        let bytes = converter.encode(&plan, ExtensionSerializer).unwrap();
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_serializer_registry(Arc::new(ExtensionSerializer))
            .build();
        let context = SessionContext::new_with_state(state);
        context.register_table(table_name, provider).unwrap();
        let decoded = converter.decode(bytes, context.state()).await.unwrap();

        let LogicalPlan::Extension(extension) = decoded else {
            panic!("expected restored RawSeriesSource extension");
        };
        let restored = extension
            .node
            .as_any()
            .downcast_ref::<RawSeriesSource>()
            .expect("expected RawSeriesSource");
        assert_eq!(restored.metric_name(), "http_requests_total");
        assert_eq!(restored.tags(), ["z", "a"]);
        assert_eq!(restored.fields(), ["value_b", "value_a"]);
        assert_eq!(restored.schema(), &expected_source_schema);
        let inputs = extension.node.inputs();
        assert_eq!(inputs.len(), 1);
        let LogicalPlan::TableScan(scan) = inputs[0] else {
            panic!("expected restored table scan child, got: {inputs:?}");
        };
        assert_eq!(scan.table_name.to_string(), table_name);
        assert_eq!(scan.projection, expected_projection);
        assert_eq!(scan.projected_schema, expected_schema);
        assert_eq!(scan.filters, expected_filters);
    }

    fn timezone_fixture(
        table_name: &str,
        input_ms: i64,
        timestamp: impl FnOnce(&DataType) -> Expr,
    ) -> (SessionContext, LogicalPlan, DataType) {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(TimestampMillisecondArray::from(vec![input_ms])) as _],
        )
        .unwrap();
        let provider = Arc::new(MemTable::try_new(schema, vec![vec![batch]]).unwrap());
        let expected_type = DataType::Timestamp(TimeUnit::Nanosecond, Some("+08:00".into()));
        let timestamp = timestamp(&expected_type);
        let hour = date_part().call(vec![lit("hour"), timestamp.clone()]);
        let projection =
            LogicalPlanBuilder::scan(table_name, provider_as_source(provider.clone()), None)
                .unwrap()
                .project(vec![timestamp.alias("local_ts"), hour.alias("local_hour")])
                .unwrap()
                .build()
                .unwrap();
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_serializer_registry(Arc::new(ExtensionSerializer))
            .build();
        let context = SessionContext::new_with_state(state);
        context.register_table(table_name, provider).unwrap();
        (context, projection, expected_type)
    }

    async fn substrait_roundtrip(context: &SessionContext, plan: &LogicalPlan) -> LogicalPlan {
        let bytes = DFLogicalSubstraitConvertor
            .encode(plan, ExtensionSerializer)
            .unwrap();
        DFLogicalSubstraitConvertor
            .decode(bytes, context.state())
            .await
            .unwrap()
    }

    async fn execute_single_batch(context: &SessionContext, plan: LogicalPlan) -> RecordBatch {
        let batches = context
            .execute_logical_plan(plan)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(batches.len(), 1);
        let batch = batches.into_iter().next().unwrap();
        assert_eq!(batch.num_rows(), 1);
        batch
    }

    async fn execute_single_row(
        context: &SessionContext,
        plan: LogicalPlan,
    ) -> (DataType, i64, i32) {
        let batch = execute_single_batch(context, plan).await;
        assert!(!batch.column(0).is_null(0));
        assert!(!batch.column(1).is_null(0));
        let ts = batch
            .column(0)
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .unwrap();
        let hour = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        (
            batch.schema().field(0).data_type().clone(),
            ts.value(0),
            hour.value(0),
        )
    }

    #[tokio::test]
    async fn values_roundtrip_keeps_timestamp_zone_and_local_hour() {
        let context = SessionContext::new();
        let ty = DataType::Timestamp(TimeUnit::Nanosecond, Some("+08:00".into()));
        let local = lit("1970-01-01 08:00:01.002");
        for ts in [
            lit(ScalarValue::TimestampNanosecond(
                Some(1_002_000_000),
                Some("+08:00".into()),
            )),
            Expr::Cast(Cast::new(Box::new(local.clone()), ty.clone())),
            datafusion::functions::core::arrow_cast().call(vec![local, lit(ty.to_string())]),
        ] {
            let hour = date_part().call(vec![lit("hour"), ts.clone()]);
            let values = LogicalPlanBuilder::values(vec![vec![ts, hour]])
                .unwrap()
                .build()
                .unwrap();
            let decoded = substrait_roundtrip(&context, &values).await;
            let twice = substrait_roundtrip(&context, &decoded).await;
            for plan in [values, decoded, twice] {
                assert_eq!(
                    execute_single_row(&context, plan).await,
                    (ty.clone(), 1_002_000_000, 8)
                );
            }
        }
        let invalid = Expr::TryCast(TryCast::new(Box::new(lit("not a timestamp")), ty.clone()));
        let values = LogicalPlanBuilder::values(vec![vec![invalid]])
            .unwrap()
            .build()
            .unwrap();
        let decoded = substrait_roundtrip(&context, &values).await;
        let batch = execute_single_batch(&context, decoded).await;
        assert_eq!(batch.schema().field(0).data_type(), &ty);
        assert!(batch.column(0).is_null(0));
    }

    #[tokio::test]
    async fn timestamp_timezone_cast_roundtrip_preserves_value_and_local_hour() {
        let table_name = "local_timestamp_input";
        // Wall clock 08:00:01.002: the +08:00 cast shifts the raw value to 1002 ms in nanoseconds.
        let (context, projection, expected_type) =
            timezone_fixture(table_name, 8 * 3_600_000 + 1_002, |expected_type| {
                Expr::Cast(Cast::new(Box::new(col("ts")), expected_type.clone()))
            });
        let expected_raw_ns = 1_002_000_000;
        let expected_hour = 8;
        let expected = (expected_type, expected_raw_ns, expected_hour);

        let decoded = substrait_roundtrip(&context, &projection).await;
        for (label, plan) in [("native", projection), ("decoded", decoded)] {
            assert_eq!(
                execute_single_row(&context, plan).await,
                expected,
                "{label} cast type/epoch/hour"
            );
        }
    }

    #[tokio::test]
    async fn timestamp_timezone_literal_roundtrip_preserves_value_and_hour() {
        let table_name = "timezone_literal_input";
        let (context, projection, expected_type) = timezone_fixture(table_name, 0, |_| {
            lit(ScalarValue::TimestampNanosecond(
                Some(1_002_000_000),
                Some("+08:00".into()),
            ))
        });
        let expected_raw_ns = 1_002_000_000;
        let expected_hour = 8;
        let expected = (expected_type, expected_raw_ns, expected_hour);

        let decoded = substrait_roundtrip(&context, &projection).await;
        for (label, plan) in [("native", projection), ("decoded", decoded)] {
            assert_eq!(
                execute_single_row(&context, plan).await,
                expected,
                "{label} literal type/epoch/hour"
            );
        }
    }

    #[tokio::test]
    async fn timestamp_timezone_typed_null_literal_roundtrip_preserves_type() {
        let table_name = "timezone_typed_null_input";
        let (context, projection, expected_type) = timezone_fixture(table_name, 0, |_| {
            lit(ScalarValue::TimestampNanosecond(
                None,
                Some("+08:00".into()),
            ))
        });

        let decoded = substrait_roundtrip(&context, &projection).await;
        for plan in [projection, decoded] {
            let batch = execute_single_batch(&context, plan).await;
            assert_eq!(batch.schema().field(0).data_type(), &expected_type);
            assert!(batch.column(0).is_null(0));
            assert!(batch.column(1).is_null(0));
        }
    }

    #[tokio::test]
    async fn timestamp_timezone_try_cast_roundtrip_preserves_value_and_hour() {
        let table_name = "timezone_try_cast_input";
        let (context, projection, expected_type) =
            timezone_fixture(table_name, 8 * 3_600_000 + 1_002, |expected_type| {
                Expr::TryCast(TryCast::new(Box::new(col("ts")), expected_type.clone()))
            });
        let expected_raw_ns = 1_002_000_000;
        let expected_hour = 8;
        let expected = (expected_type, expected_raw_ns, expected_hour);

        let decoded = substrait_roundtrip(&context, &projection).await;
        for (label, plan) in [("native", projection), ("decoded", decoded)] {
            assert_eq!(
                execute_single_row(&context, plan).await,
                expected,
                "{label} try cast type/epoch/hour"
            );
        }
    }

    #[tokio::test]
    async fn timestamp_timezone_try_cast_roundtrip_returns_null_on_invalid() {
        let table_name = "timezone_try_cast_invalid";
        let (context, projection, expected_type) =
            timezone_fixture(table_name, 0, |expected_type| {
                Expr::TryCast(TryCast::new(
                    Box::new(lit("not a timestamp")),
                    expected_type.clone(),
                ))
            });

        let decoded = substrait_roundtrip(&context, &projection).await;
        for plan in [projection, decoded] {
            let batch = execute_single_batch(&context, plan).await;
            assert_eq!(batch.schema().field(0).data_type(), &expected_type);
            assert!(batch.column(0).is_null(0));
            assert!(batch.column(1).is_null(0));
        }
    }

    #[tokio::test]
    async fn timestamp_noncanonical_utc_literal_roundtrip_preserves_type_and_ticks() {
        let table_name = "noncanonical_utc_literal_input";
        let ticks = 1_002_000_000;
        let lowercase_utc = DataType::Timestamp(TimeUnit::Nanosecond, Some("utc".into()));
        let (context, projection, _) = timezone_fixture(table_name, 0, |_| {
            lit(ScalarValue::TimestampNanosecond(
                Some(ticks),
                Some("utc".into()),
            ))
        });

        let decoded = substrait_roundtrip(&context, &projection).await;
        let LogicalPlan::Projection(decoded_projection) = decoded else {
            panic!("expected decoded projection");
        };
        assert_eq!(
            decoded_projection.schema.field(0).data_type(),
            &lowercase_utc,
            "decoded literal type"
        );

        let value_plan = LogicalPlanBuilder::from(decoded_projection.input.as_ref().clone())
            .project(vec![decoded_projection.expr[0].clone()])
            .unwrap()
            .build()
            .unwrap();
        let batch = execute_single_batch(&context, value_plan).await;
        assert_eq!(batch.schema().field(0).data_type(), &lowercase_utc);
        assert!(!batch.column(0).is_null(0));
        let ts = batch
            .column(0)
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .unwrap();
        assert_eq!(ts.value(0), ticks);
    }

    #[tokio::test]
    async fn timestamp_timezone_cast_below_extension_roundtrip_preserves_value_and_hour() {
        let table_name = "timezone_cast_under_extension";
        // Naive 00:00:01.002 at +08:00 is the previous UTC day.
        let (context, projection, expected_type) =
            timezone_fixture(table_name, 1_002, |expected_type| {
                Expr::Cast(Cast::new(Box::new(col("ts")), expected_type.clone()))
            });
        let expected_raw_ns = -28_798_998_000_000;
        let expected_hour = 0;
        let expected = (expected_type, expected_raw_ns, expected_hour);

        let source = RawSeriesSource::try_new(
            Arc::from("timezone_cast_extension"),
            vec![],
            vec!["local_ts".into(), "local_hour".into()],
            projection.clone(),
        )
        .unwrap();
        let plan = LogicalPlan::Extension(Extension {
            node: Arc::new(source),
        });

        let native = execute_single_row(&context, projection).await;
        assert_eq!(native, expected, "native cast type/epoch/hour");

        let decoded = substrait_roundtrip(&context, &plan).await;
        let LogicalPlan::Extension(extension) = decoded else {
            panic!("expected restored extension");
        };
        let inputs = extension.node.inputs();
        assert_eq!(inputs.len(), 1);
        let LogicalPlan::Projection(projection) = inputs[0] else {
            panic!("expected restored child projection, got: {:?}", inputs[0]);
        };

        let post = execute_single_row(&context, LogicalPlan::Projection(projection.clone())).await;
        assert_eq!(post, expected, "decoded cast type/epoch/hour");
    }
}
