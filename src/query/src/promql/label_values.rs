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

use std::time::{SystemTime, UNIX_EPOCH};

use common_time::Timestamp;
use common_time::timestamp::TimeUnit;
use datafusion::functions_aggregate::count::count_udaf;
use datafusion::functions_aggregate::sum::sum_udaf;
use datafusion_common::{Column, ScalarValue};
use datafusion_expr::expr::AggregateFunction;
use datafusion_expr::utils::conjunction;
use datafusion_expr::{Expr, LogicalPlan, LogicalPlanBuilder, col, lit};
use promql_parser::label::METRIC_NAME;
use snafu::{OptionExt, ResultExt};
use table::TableRef;

use crate::promql::error::{
    DataFusionPlanningSnafu, Result, SystemTimeOutOfRangeSnafu, TimeIndexNotFoundSnafu,
    TimestampOutOfRangeSnafu,
};

/// Converts a [`SystemTime`] to signed milliseconds since the Unix epoch, rejecting instants
/// outside the `i64` millisecond range.
///
/// Sub-millisecond parts round down, also before the epoch, like Prometheus'
/// `timestamp.FromTime`.
pub fn signed_millis_since_epoch(time: SystemTime) -> Result<i64> {
    let (millis, before_epoch) = match time.duration_since(UNIX_EPOCH) {
        Ok(duration) => (duration.as_millis(), false),
        Err(earlier) => (earlier.duration().as_nanos().div_ceil(1_000_000), true),
    };
    signed_millis(millis, before_epoch).with_context(|| SystemTimeOutOfRangeSnafu { time })
}

fn millis_since_epoch(time: SystemTime) -> Result<Timestamp> {
    Ok(Timestamp::new_millisecond(signed_millis_since_epoch(time)?))
}

/// Converts a millisecond magnitude and epoch direction without platform time limits.
fn signed_millis(millis: u128, before_epoch: bool) -> Option<i64> {
    let millis = i64::try_from(millis).ok()?;
    Some(if before_epoch { -millis } else { millis })
}

/// Converts a time bound to the table's time index unit.
///
/// `round_up` rounds toward positive infinity for a lower bound; otherwise the
/// value rounds toward negative infinity for an upper bound.
fn time_bound(time: SystemTime, unit: TimeUnit, round_up: bool) -> Result<Timestamp> {
    let (duration, before_epoch) = match time.duration_since(UNIX_EPOCH) {
        Ok(duration) => (duration, false),
        Err(earlier) => (earlier.duration(), true),
    };
    let nanos =
        i128::from(duration.as_secs()) * 1_000_000_000 + i128::from(duration.subsec_nanos());
    let nanos = if before_epoch { -nanos } else { nanos };
    let factor = i128::from(unit.factor());
    let quotient = nanos.div_euclid(factor);
    let value = if round_up && nanos.rem_euclid(factor) != 0 {
        quotient + 1
    } else {
        quotient
    };
    let value = i64::try_from(value)
        .ok()
        .with_context(|| SystemTimeOutOfRangeSnafu { time })?;
    Ok(Timestamp::new(value, unit))
}

fn timestamp_to_scalar_value(timestamp: Timestamp) -> ScalarValue {
    let value = timestamp.value();
    match timestamp.unit() {
        TimeUnit::Second => ScalarValue::TimestampSecond(Some(value), None),
        TimeUnit::Millisecond => ScalarValue::TimestampMillisecond(Some(value), None),
        TimeUnit::Microsecond => ScalarValue::TimestampMicrosecond(Some(value), None),
        TimeUnit::Nanosecond => ScalarValue::TimestampNanosecond(Some(value), None),
    }
}

/// Rewrite label values query to DataFusion logical plan.
pub fn rewrite_label_values_query(
    table: TableRef,
    scan_plan: LogicalPlan,
    conditions: Vec<Expr>,
    label_name: String,
    start: SystemTime,
    end: SystemTime,
) -> Result<LogicalPlan> {
    let (ts_name, unit) = time_index_column(&table)?;
    let start = millis_since_epoch(start)?;
    let start = start.convert_to(unit).context(TimestampOutOfRangeSnafu {
        timestamp: start.value(),
        unit,
    })?;
    let end = millis_since_epoch(end)?;
    let end = end.convert_to(unit).context(TimestampOutOfRangeSnafu {
        timestamp: end.value(),
        unit,
    })?;
    build_distinct_plan(
        scan_plan,
        conditions,
        vec![col(Column::from_name(label_name))],
        &ts_name,
        Some(start),
        Some(end),
    )
}

/// Rewrite label values query to DataFusion logical plan with optional inclusive
/// time bounds.
///
/// An absent bound omits its time predicate.
pub fn rewrite_label_values_query_with_bounds(
    table: TableRef,
    scan_plan: LogicalPlan,
    conditions: Vec<Expr>,
    label_name: String,
    start: Option<SystemTime>,
    end: Option<SystemTime>,
) -> Result<LogicalPlan> {
    rewrite_distinct_query(
        table,
        scan_plan,
        conditions,
        vec![col(Column::from_name(label_name))],
        start,
        end,
    )
}

/// Rewrite series labels query to DataFusion logical plan.
///
/// Projects `tag_names` and deduplicates the tuples. With no tags it projects a
/// constant so a visible matching row still yields one row.
pub fn rewrite_series_labels_query(
    table: TableRef,
    scan_plan: LogicalPlan,
    conditions: Vec<Expr>,
    tag_names: Vec<String>,
    start: Option<SystemTime>,
    end: Option<SystemTime>,
) -> Result<LogicalPlan> {
    let projections = if tag_names.is_empty() {
        vec![lit("")]
    } else {
        tag_names
            .into_iter()
            .map(|name| col(Column::from_name(name)))
            .collect::<Vec<_>>()
    };
    rewrite_distinct_query(table, scan_plan, conditions, projections, start, end)
}

/// One label whose nonempty row presence a label-name query aggregates.
pub struct LabelPresence {
    pub name: String,
    /// An optional predicate restricting which rows can contribute this label.
    pub row_filter: Option<Expr>,
}

/// Rewrites a label-name query to one bounded presence aggregation.
///
/// The plan yields a single row with one filtered count per label, named after
/// the label, plus a row-existence count named `__name__`. Without an
/// `existence_column` the existence count sums literals so it does not classify
/// as a metadata statistic aggregate.
pub fn rewrite_label_names_query(
    table: TableRef,
    scan_plan: LogicalPlan,
    conditions: Vec<Expr>,
    label_presences: Vec<LabelPresence>,
    existence_column: Option<&str>,
    start: Option<SystemTime>,
    end: Option<SystemTime>,
) -> Result<LogicalPlan> {
    let (ts_name, start, end) = optional_time_bounds(&table, start, end)?;

    let mut aggregates = Vec::with_capacity(label_presences.len() + 1);
    for presence in label_presences {
        let label = col(Column::from_name(&presence.name));
        let mut predicate = label.clone().not_eq(lit(""));
        if let Some(row_filter) = presence.row_filter {
            predicate = predicate.and(row_filter);
        }
        aggregates.push(
            Expr::AggregateFunction(AggregateFunction::new_udf(
                count_udaf(),
                vec![label],
                false,
                Some(Box::new(predicate)),
                vec![],
                None,
            ))
            .alias(presence.name.as_str()),
        );
    }
    let existence = match existence_column {
        Some(column) => count_udaf().call(vec![col(Column::from_name(column))]),
        None => sum_udaf().call(vec![lit(1_i64)]),
    };
    aggregates.push(existence.alias(METRIC_NAME));

    filtered_scan_builder(scan_plan, conditions, &ts_name, start, end)?
        .aggregate(Vec::<Expr>::new(), aggregates)
        .context(DataFusionPlanningSnafu)?
        .build()
        .context(DataFusionPlanningSnafu)
}

fn time_index_column(table: &TableRef) -> Result<(String, TimeUnit)> {
    let schema = table.schema();
    let ts_column = schema
        .timestamp_column()
        .with_context(|| TimeIndexNotFoundSnafu {
            table: table.table_info().full_table_name(),
        })?;
    let unit = ts_column
        .data_type
        .as_timestamp()
        .map(|data_type| data_type.unit())
        .with_context(|| TimeIndexNotFoundSnafu {
            table: table.table_info().full_table_name(),
        })?;
    Ok((ts_column.name.clone(), unit))
}

fn optional_time_bounds(
    table: &TableRef,
    start: Option<SystemTime>,
    end: Option<SystemTime>,
) -> Result<(String, Option<Timestamp>, Option<Timestamp>)> {
    let (ts_name, unit) = time_index_column(table)?;
    let start = start
        .map(|start| time_bound(start, unit, true))
        .transpose()?;
    let end = end.map(|end| time_bound(end, unit, false)).transpose()?;
    Ok((ts_name, start, end))
}

fn filtered_scan_builder(
    scan_plan: LogicalPlan,
    mut conditions: Vec<Expr>,
    ts_name: &str,
    start: Option<Timestamp>,
    end: Option<Timestamp>,
) -> Result<LogicalPlanBuilder> {
    let time_index_expr = col(Column::from_name(ts_name));

    if let Some(start) = start {
        conditions.push(
            time_index_expr
                .clone()
                .gt_eq(Expr::Literal(timestamp_to_scalar_value(start), None)),
        );
    }
    if let Some(end) = end {
        conditions.push(time_index_expr.lt_eq(Expr::Literal(timestamp_to_scalar_value(end), None)));
    }

    let mut builder = LogicalPlanBuilder::from(scan_plan);
    if let Some(filter) = conjunction(conditions) {
        builder = builder.filter(filter).context(DataFusionPlanningSnafu)?;
    }
    Ok(builder)
}

fn rewrite_distinct_query(
    table: TableRef,
    scan_plan: LogicalPlan,
    conditions: Vec<Expr>,
    projections: Vec<Expr>,
    start: Option<SystemTime>,
    end: Option<SystemTime>,
) -> Result<LogicalPlan> {
    let (ts_name, start, end) = optional_time_bounds(&table, start, end)?;
    build_distinct_plan(scan_plan, conditions, projections, &ts_name, start, end)
}

fn build_distinct_plan(
    scan_plan: LogicalPlan,
    conditions: Vec<Expr>,
    projections: Vec<Expr>,
    ts_name: &str,
    start: Option<Timestamp>,
    end: Option<Timestamp>,
) -> Result<LogicalPlan> {
    filtered_scan_builder(scan_plan, conditions, ts_name, start, end)?
        .project(projections)
        .context(DataFusionPlanningSnafu)?
        .distinct()
        .context(DataFusionPlanningSnafu)?
        .build()
        .context(DataFusionPlanningSnafu)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use datafusion::datasource::provider_as_source;
    use datafusion_expr::Operator;
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{ColumnSchema, Schema};
    use store_api::metric_engine_consts::DATA_SCHEMA_TABLE_ID_COLUMN_NAME;
    use table::metadata::{TableInfoBuilder, TableMetaBuilder};
    use table::table::adapter::DfTableProviderAdapter;
    use table::test_util::EmptyTable;

    use super::*;

    #[test]
    fn millis_before_the_epoch_are_negative() {
        // `SystemTime::duration_since` reports these as an error; unwrapping it
        // panicked on any request whose RFC3339 start named a pre-epoch instant.
        let time = UNIX_EPOCH - Duration::from_millis(1);
        assert_eq!(signed_millis_since_epoch(time).unwrap(), -1);
        assert_eq!(signed_millis_since_epoch(UNIX_EPOCH).unwrap(), 0);

        let time = UNIX_EPOCH + Duration::from_millis(1);
        assert_eq!(signed_millis_since_epoch(time).unwrap(), 1);
    }

    #[test]
    fn millis_beyond_i64_are_rejected() {
        let limit = i64::MAX as u128;
        assert_eq!(signed_millis(limit, false), Some(i64::MAX));
        assert_eq!(signed_millis(limit, true), Some(-i64::MAX));
        assert_eq!(signed_millis(limit + 1, false), None);
        assert_eq!(signed_millis(limit + 1, true), None);

        // Windows cannot represent this SystemTime. The conversion boundary is
        // tested above on every platform; exercise the wrapper where possible.
        if let Some(time) = UNIX_EPOCH.checked_add(Duration::from_millis(i64::MAX as u64 + 1)) {
            assert!(signed_millis_since_epoch(time).is_err());
        }
    }

    #[test]
    fn time_bound_rounds_to_the_column_unit_and_direction() {
        let positive = UNIX_EPOCH + Duration::from_nanos(1_500_000);
        let negative = UNIX_EPOCH - Duration::from_nanos(100_000);
        let before = UNIX_EPOCH - Duration::from_millis(1);
        for (time, unit, round_up, expected) in [
            (positive, TimeUnit::Millisecond, true, 2),
            (positive, TimeUnit::Millisecond, false, 1),
            (positive, TimeUnit::Second, true, 1),
            (positive, TimeUnit::Second, false, 0),
            (positive, TimeUnit::Microsecond, true, 1500),
            (positive, TimeUnit::Nanosecond, true, 1_500_000),
            (negative, TimeUnit::Millisecond, true, 0),
            (negative, TimeUnit::Millisecond, false, -1),
            (negative, TimeUnit::Nanosecond, true, -100_000),
            (negative, TimeUnit::Nanosecond, false, -100_000),
            (before, TimeUnit::Second, true, 0),
            (before, TimeUnit::Second, false, -1),
            (before, TimeUnit::Millisecond, false, -1),
        ] {
            assert_eq!(
                time_bound(time, unit, round_up).unwrap().value(),
                expected,
                "{time:?} {unit:?} {round_up}"
            );
        }
    }

    #[test]
    fn time_bound_rejects_instants_outside_the_column_unit() {
        let late = UNIX_EPOCH + Duration::from_secs(10_000_000_000);
        let early = UNIX_EPOCH - Duration::from_secs(10_000_000_000);
        for (time, round_up, expected) in [
            (late, false, 10_000_000_000),
            (early, true, -10_000_000_000),
        ] {
            assert_eq!(
                time_bound(time, TimeUnit::Second, round_up)
                    .unwrap()
                    .value(),
                expected
            );
            assert!(time_bound(time, TimeUnit::Nanosecond, round_up).is_err());
        }
    }

    fn metric_table(tag_names: &[&str], unit: TimeUnit) -> TableRef {
        metric_table_with_table_id(tag_names, unit, false)
    }

    fn physical_metric_table(tag_names: &[&str], unit: TimeUnit) -> TableRef {
        metric_table_with_table_id(tag_names, unit, true)
    }

    fn metric_table_with_table_id(
        tag_names: &[&str],
        unit: TimeUnit,
        with_table_id: bool,
    ) -> TableRef {
        let mut columns = tag_names
            .iter()
            .map(|name| ColumnSchema::new(*name, ConcreteDataType::string_datatype(), false))
            .collect::<Vec<_>>();
        let time_type = match unit {
            TimeUnit::Second => ConcreteDataType::timestamp_second_datatype(),
            TimeUnit::Millisecond => ConcreteDataType::timestamp_millisecond_datatype(),
            TimeUnit::Microsecond => ConcreteDataType::timestamp_microsecond_datatype(),
            TimeUnit::Nanosecond => ConcreteDataType::timestamp_nanosecond_datatype(),
        };
        columns.push(ColumnSchema::new("ts", time_type, false).with_time_index(true));
        columns.push(ColumnSchema::new(
            "value",
            ConcreteDataType::float64_datatype(),
            true,
        ));
        let value_index = tag_names.len() + 1;
        if with_table_id {
            columns.push(ColumnSchema::new(
                DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
                ConcreteDataType::uint32_datatype(),
                false,
            ));
        }
        let schema = Arc::new(Schema::new(columns));
        let next_column_id = if with_table_id {
            value_index + 2
        } else {
            value_index + 1
        };
        let meta = TableMetaBuilder::empty()
            .schema(schema)
            .primary_key_indices((0..tag_names.len()).collect())
            .value_indices(vec![value_index])
            .next_column_id(next_column_id as u32)
            .build()
            .unwrap();
        let info = TableInfoBuilder::default()
            .name("metric")
            .meta(meta)
            .build()
            .unwrap();
        EmptyTable::from_table_info(&info)
    }

    fn scan_plan(table: &TableRef) -> LogicalPlan {
        let source = provider_as_source(Arc::new(DfTableProviderAdapter::new(table.clone())));
        LogicalPlanBuilder::scan("metric", source, None)
            .unwrap()
            .build()
            .unwrap()
    }

    fn distinct_input(plan: &LogicalPlan) -> &LogicalPlan {
        let LogicalPlan::Distinct(distinct) = plan else {
            panic!("expected distinct, got {plan:?}");
        };
        distinct.input().as_ref()
    }

    fn projection_input(plan: &LogicalPlan) -> &LogicalPlan {
        let LogicalPlan::Projection(projection) = plan else {
            panic!("expected projection, got {plan:?}");
        };
        projection.input.as_ref()
    }

    fn filter_below_distinct(plan: &LogicalPlan) -> Option<&Expr> {
        match projection_input(distinct_input(plan)) {
            LogicalPlan::Filter(filter) => Some(&filter.predicate),
            _ => None,
        }
    }

    fn aggregate_input(plan: &LogicalPlan) -> &LogicalPlan {
        let LogicalPlan::Aggregate(aggregate) = plan else {
            panic!("expected aggregate, got {plan:?}");
        };
        aggregate.input.as_ref()
    }

    fn filter_below_aggregate(plan: &LogicalPlan) -> Option<&Expr> {
        match aggregate_input(plan) {
            LogicalPlan::Filter(filter) => Some(&filter.predicate),
            _ => None,
        }
    }

    fn bound_literals(predicate: &Expr, unit: TimeUnit) -> Vec<(Operator, i64)> {
        datafusion_expr::utils::split_conjunction(predicate)
            .into_iter()
            .map(|term| {
                let Expr::BinaryExpr(binary) = term else {
                    panic!("expected a bound comparison, got {term:?}");
                };
                let Expr::Literal(value, _) = binary.right.as_ref() else {
                    panic!("expected a literal bound, got {term:?}");
                };
                let value = match (unit, value) {
                    (TimeUnit::Second, ScalarValue::TimestampSecond(Some(value), _)) => *value,
                    (TimeUnit::Millisecond, ScalarValue::TimestampMillisecond(Some(value), _)) => {
                        *value
                    }
                    (TimeUnit::Microsecond, ScalarValue::TimestampMicrosecond(Some(value), _)) => {
                        *value
                    }
                    (TimeUnit::Nanosecond, ScalarValue::TimestampNanosecond(Some(value), _)) => {
                        *value
                    }
                    _ => panic!("unexpected bound {value:?} for {unit:?}"),
                };
                (binary.op, value)
            })
            .collect()
    }

    #[test]
    fn series_labels_plan_projects_only_tags_without_time_bounds() {
        let tag_table = metric_table(&["host", "zone"], TimeUnit::Millisecond);
        let physical_table = physical_metric_table(&["host", "zone"], TimeUnit::Millisecond);

        for (table, tags, expected) in [
            (
                tag_table,
                vec!["host".to_string(), "zone".to_string()],
                vec!["host", "zone"],
            ),
            (
                physical_table,
                vec![
                    DATA_SCHEMA_TABLE_ID_COLUMN_NAME.to_string(),
                    "host".to_string(),
                    "zone".to_string(),
                ],
                vec![DATA_SCHEMA_TABLE_ID_COLUMN_NAME, "host", "zone"],
            ),
        ] {
            let plan = rewrite_series_labels_query(
                table.clone(),
                scan_plan(&table),
                vec![],
                tags,
                None,
                None,
            )
            .unwrap();

            let names = plan
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>();
            assert_eq!(names, expected);
            assert!(matches!(&plan, LogicalPlan::Distinct(_)));
            assert!(filter_below_distinct(&plan).is_none());
            assert!(matches!(
                projection_input(distinct_input(&plan)),
                LogicalPlan::TableScan(_)
            ));
        }
    }

    #[test]
    fn series_labels_plan_has_optional_one_sided_time_bounds() {
        let instant = UNIX_EPOCH + Duration::from_nanos(1_001_500_000);
        let pre_epoch = UNIX_EPOCH - Duration::from_millis(1_500);

        for (unit, start, end, expected) in [
            (
                TimeUnit::Millisecond,
                Some(instant),
                None,
                vec![(Operator::GtEq, 1002)],
            ),
            (
                TimeUnit::Millisecond,
                None,
                Some(instant),
                vec![(Operator::LtEq, 1001)],
            ),
            (
                TimeUnit::Millisecond,
                Some(instant),
                Some(instant),
                vec![(Operator::GtEq, 1002), (Operator::LtEq, 1001)],
            ),
            (
                TimeUnit::Second,
                Some(pre_epoch),
                None,
                vec![(Operator::GtEq, -1)],
            ),
            (
                TimeUnit::Second,
                None,
                Some(pre_epoch),
                vec![(Operator::LtEq, -2)],
            ),
        ] {
            let table = metric_table(&["host"], unit);
            let plan = rewrite_series_labels_query(
                table.clone(),
                scan_plan(&table),
                vec![],
                vec!["host".to_string()],
                start,
                end,
            )
            .unwrap();
            let predicate = filter_below_distinct(&plan).expect("time bound adds a filter");
            assert_eq!(bound_literals(predicate, unit), expected);
        }
    }

    #[test]
    fn series_labels_plan_without_tags_projects_constant_distinct() {
        let table = metric_table(&[], TimeUnit::Millisecond);
        let plan = rewrite_series_labels_query(
            table.clone(),
            scan_plan(&table),
            vec![],
            vec![],
            None,
            None,
        )
        .unwrap();

        assert!(matches!(&plan, LogicalPlan::Distinct(_)));
        let LogicalPlan::Projection(projection) = distinct_input(&plan) else {
            panic!("expected projection below distinct, got {plan:?}");
        };
        assert_eq!(projection.expr.len(), 1);
        assert!(matches!(
            &projection.expr[0],
            Expr::Literal(ScalarValue::Utf8(Some(value)), _) if value.is_empty()
        ));
        assert_eq!(plan.schema().fields().len(), 1);
    }

    #[test]
    fn label_values_off_floors_sub_millisecond_bounds() {
        let instant = UNIX_EPOCH + Duration::from_nanos(1_000_100_000);
        let table = metric_table(&["host"], TimeUnit::Millisecond);

        let legacy = rewrite_label_values_query(
            table.clone(),
            scan_plan(&table),
            vec![],
            "host".to_string(),
            instant,
            instant,
        )
        .unwrap();
        let predicate = filter_below_distinct(&legacy).expect("time bounds add a filter");
        assert_eq!(
            bound_literals(predicate, TimeUnit::Millisecond),
            vec![(Operator::GtEq, 1000), (Operator::LtEq, 1000)]
        );

        let optional = rewrite_label_values_query_with_bounds(
            table.clone(),
            scan_plan(&table),
            vec![],
            "host".to_string(),
            Some(instant),
            Some(instant),
        )
        .unwrap();
        let predicate = filter_below_distinct(&optional).expect("time bounds add a filter");
        assert_eq!(
            bound_literals(predicate, TimeUnit::Millisecond),
            vec![(Operator::GtEq, 1001), (Operator::LtEq, 1000)]
        );
    }

    #[test]
    fn label_values_plan_skips_filter_without_conditions() {
        let table = metric_table(&["host"], TimeUnit::Millisecond);
        let plan = rewrite_label_values_query_with_bounds(
            table.clone(),
            scan_plan(&table),
            vec![],
            "host".to_string(),
            None,
            None,
        )
        .unwrap();
        assert!(filter_below_distinct(&plan).is_none());
        assert_eq!(plan.schema().fields()[0].name(), "host");

        let plan = rewrite_label_values_query_with_bounds(
            table,
            scan_plan(&metric_table(&["host"], TimeUnit::Millisecond)),
            vec![],
            "host".to_string(),
            Some(UNIX_EPOCH),
            None,
        )
        .unwrap();
        let predicate = filter_below_distinct(&plan).expect("start bound adds a filter");
        assert_eq!(
            bound_literals(predicate, TimeUnit::Millisecond),
            vec![(Operator::GtEq, 0)]
        );
    }

    #[test]
    fn physical_metadata_plan_without_tags_projects_only_table_id() {
        let table = physical_metric_table(&[], TimeUnit::Millisecond);
        let plan = rewrite_series_labels_query(
            table.clone(),
            scan_plan(&table),
            vec![],
            vec![DATA_SCHEMA_TABLE_ID_COLUMN_NAME.to_string()],
            None,
            None,
        )
        .unwrap();

        let names = plan
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>();
        assert_eq!(names, vec![DATA_SCHEMA_TABLE_ID_COLUMN_NAME]);
        assert!(matches!(&plan, LogicalPlan::Distinct(_)));
    }

    #[test]
    fn label_names_plan_aggregates_nonempty_presence_and_existence() {
        let table = metric_table(&["host", "zone"], TimeUnit::Millisecond);
        let plan = rewrite_label_names_query(
            table.clone(),
            scan_plan(&table),
            vec![col("host").eq(lit("api"))],
            vec![
                LabelPresence {
                    name: "host".to_string(),
                    row_filter: None,
                },
                LabelPresence {
                    name: "zone".to_string(),
                    row_filter: None,
                },
            ],
            None,
            None,
            None,
        )
        .unwrap();

        let names = plan
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>();
        assert_eq!(names, vec!["host", "zone", METRIC_NAME]);
        let LogicalPlan::Aggregate(aggregate) = &plan else {
            panic!("expected aggregate, got {plan:?}");
        };
        assert_eq!(aggregate.aggr_expr.len(), 3);
        for expr in &aggregate.aggr_expr[..2] {
            let Expr::AggregateFunction(function) = expr.clone().unalias() else {
                panic!("expected aggregate function, got {expr:?}");
            };
            let filter = function
                .params
                .filter
                .as_ref()
                .expect("presence counts filter nonempty labels");
            let text = filter.to_string();
            assert!(!text.contains("IS NOT NULL"), "{text}");
            assert!(text.contains("!="), "{text}");
        }
        let LogicalPlan::Filter(filter) = aggregate.input.as_ref() else {
            panic!("expected condition filter below aggregate, got {plan:?}");
        };
        assert!(filter.predicate.to_string().contains("api"));
        assert!(matches!(filter.input.as_ref(), LogicalPlan::TableScan(_)));
    }

    #[test]
    fn label_names_plan_without_tags_checks_row_existence() {
        let table = metric_table(&[], TimeUnit::Millisecond);
        let plan = rewrite_label_names_query(
            table.clone(),
            scan_plan(&table),
            vec![],
            vec![],
            None,
            None,
            None,
        )
        .unwrap();

        let names = plan
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>();
        assert_eq!(names, vec![METRIC_NAME]);
        let LogicalPlan::Aggregate(aggregate) = &plan else {
            panic!("expected aggregate, got {plan:?}");
        };
        assert_eq!(aggregate.aggr_expr.len(), 1);
        let Expr::AggregateFunction(function) = aggregate.aggr_expr[0].clone().unalias() else {
            panic!(
                "expected aggregate function, got {:?}",
                aggregate.aggr_expr[0]
            );
        };
        assert!(function.params.filter.is_none());
        assert!(matches!(aggregate_input(&plan), LogicalPlan::TableScan(_)));
    }

    #[test]
    fn label_names_plan_has_optional_time_bounds() {
        let instant = UNIX_EPOCH + Duration::from_nanos(1_001_500_000);
        let table = metric_table(&["host"], TimeUnit::Millisecond);
        let plan = rewrite_label_names_query(
            table.clone(),
            scan_plan(&table),
            vec![],
            vec![LabelPresence {
                name: "host".to_string(),
                row_filter: None,
            }],
            None,
            Some(instant),
            Some(instant),
        )
        .unwrap();
        let predicate = filter_below_aggregate(&plan).expect("time bounds add a filter");
        assert_eq!(
            bound_literals(predicate, TimeUnit::Millisecond),
            vec![(Operator::GtEq, 1002), (Operator::LtEq, 1001)]
        );
    }

    #[test]
    fn physical_label_names_plan_keeps_table_id_and_member_filter() {
        let table = physical_metric_table(&["host"], TimeUnit::Millisecond);
        let member_filter = col(DATA_SCHEMA_TABLE_ID_COLUMN_NAME).in_list(vec![lit(2u32)], false);
        let plan = rewrite_label_names_query(
            table.clone(),
            scan_plan(&table),
            vec![],
            vec![LabelPresence {
                name: "host".to_string(),
                row_filter: Some(member_filter),
            }],
            Some(DATA_SCHEMA_TABLE_ID_COLUMN_NAME),
            None,
            None,
        )
        .unwrap();

        let names = plan
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>();
        assert_eq!(names, vec!["host", METRIC_NAME]);
        let LogicalPlan::Aggregate(aggregate) = &plan else {
            panic!("expected aggregate, got {plan:?}");
        };
        let Expr::AggregateFunction(presence) = aggregate.aggr_expr[0].clone().unalias() else {
            panic!(
                "expected presence aggregate, got {:?}",
                aggregate.aggr_expr[0]
            );
        };
        let filter = presence
            .params
            .filter
            .as_ref()
            .expect("presence includes nonempty and member filters");
        let text = filter.to_string();
        assert!(text.contains("host"), "{text}");
        assert!(text.contains(DATA_SCHEMA_TABLE_ID_COLUMN_NAME), "{text}");
        let Expr::AggregateFunction(existence) = aggregate.aggr_expr[1].clone().unalias() else {
            panic!(
                "expected existence aggregate, got {:?}",
                aggregate.aggr_expr[1]
            );
        };
        assert!(matches!(
            existence.params.args.as_slice(),
            [Expr::Column(column)] if column.name == DATA_SCHEMA_TABLE_ID_COLUMN_NAME
        ));
    }

    #[test]
    fn physical_metadata_plan_keeps_conditions_and_bounds_below_distinct() {
        let table = physical_metric_table(&["host"], TimeUnit::Millisecond);
        let conditions = vec![
            col(DATA_SCHEMA_TABLE_ID_COLUMN_NAME).in_list(vec![lit(2u32), lit(3u32)], false),
            col("host").eq(lit("api")),
        ];
        let instant = UNIX_EPOCH + Duration::from_nanos(1_001_500_000);
        let plan = rewrite_series_labels_query(
            table.clone(),
            scan_plan(&table),
            conditions,
            vec![
                DATA_SCHEMA_TABLE_ID_COLUMN_NAME.to_string(),
                "host".to_string(),
            ],
            Some(instant),
            Some(instant),
        )
        .unwrap();

        let names = plan
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>();
        assert_eq!(names, vec![DATA_SCHEMA_TABLE_ID_COLUMN_NAME, "host"]);
        let predicate = filter_below_distinct(&plan).expect("conditions add a filter");
        let terms = datafusion_expr::utils::split_conjunction(predicate);
        assert_eq!(terms.len(), 4);
        assert!(matches!(terms[0], Expr::InList(_)), "{:?}", terms[0]);
        let text = predicate.to_string();
        assert!(text.contains("host"), "{text}");
        assert!(text.contains(DATA_SCHEMA_TABLE_ID_COLUMN_NAME), "{text}");
    }
}
