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

//! SQL surface of series sampling: `FROM <table> SAMPLE SERIES (<fraction>)`.
//!
//! What the clause keeps depends on the engine of the table it names, see
//! [`sample_method`]: a fraction of the *series* of a metric-engine table (a kept
//! series returns every one of its rows, a dropped one returns none), or one
//! contiguous range of the encoded primary key of a mito-engine table (the rows
//! outside the range are pruned). It is not row-level `TABLESAMPLE` in either
//! case.
//!
//! # How the clause is recognized
//!
//! sqlparser has no node for a series fraction. It parses any `SAMPLE`/`TABLESAMPLE`
//! clause into [`TableSample`] and accepts a sample method word only from the
//! fixed set `ROW`/`BERNOULLI`/`SYSTEM`/`BLOCK`. `SERIES` is not one of them, so
//! the method word falls through to the sample *quantity*, which is parsed as an
//! expression:
//!
//! ```text
//! SELECT * FROM metrics SAMPLE SERIES (1/16)
//!   => TableFactor::Table {
//!        sample: Some(AfterTableAlias(TableSample {
//!          modifier: SAMPLE,
//!          name: None,
//!          quantity: Some(TableSampleQuantity {
//!            parenthesized: false,                       // `SERIES` is not `(`
//!            value: Function { name: SERIES, args: [1/16] }, // so it parses as a call
//!            unit: None,
//!          }),
//!        })) }
//! ```
//!
//! [`SeriesSampleRelationPlanner`] recognizes that shape on a [`TableFactor`].
//! It removes the clause and the factor's alias, then hands the bare factor back
//! to DataFusion's relation planning through [`RelationPlannerContext::plan`], so
//! CTE shadowing and catalog resolution stay DataFusion's own. Only a real
//! `TableScan` is sampled; its engine is read from
//! the table source the scan actually resolved to.
//!
//! Everything else (`TABLESAMPLE (10 PERCENT)`, `SAMPLE SYSTEM (25 PERCENT)`,
//! `REPEATABLE (42)`, ...) is left untouched: those forms are still planned by
//! DataFusion the same way as before, so this module never silently reinterprets
//! a row-level sampling clause as a series fraction.
//!
//! # Where the fraction goes
//!
//! The fraction rides in the plan, as a [`scan::SeriesSampleScan`] node over
//! exactly the scan the clause was written on, and is lowered to the
//! [`store_api::storage::ScanRequest`] of the region that runs that scan: the
//! [`scan`] module explains why it cannot be a table-keyed hint instead.
//!
//! The node carries the *method* too: [`sample_method`] picks
//! [`scan::SampleMethod::Series`] for a metric-engine table and
//! [`scan::SampleMethod::PrimaryKey`] for a mito-engine table, because those are
//! the keys the region can prune on. The method is chosen while the resolved
//! table source is at hand, so nothing downstream has to guess the engine back
//! from the plan.

pub mod scan;

use std::sync::Arc;

use datafusion::datasource::DefaultTableSource;
use datafusion::logical_expr::{LogicalPlan, TableSource};
use datafusion_common::{DataFusionError, Result as DfResult};
use datafusion_expr::planner::{
    PlannedRelation, RelationPlanner, RelationPlannerContext, RelationPlanning,
};
use sqlparser::ast::{
    BinaryOperator, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, TableAlias, TableFactor,
    TableSample, TableSampleKind, TableSampleModifier, Value,
};
use store_api::storage::SeriesSample;
use table::table::adapter::DfTableProviderAdapter;

use crate::series_sample::scan::{SampleMethod, SeriesSampleScan};

/// The sample method word of `SAMPLE SERIES (<fraction>)`.
pub const SERIES_METHOD: &str = "SERIES";

/// Plans a table factor carrying a `SAMPLE SERIES (<fraction>)` clause.
///
/// The clause is removed together with the factor alias before the factor is
/// replayed through DataFusion's full relation planning. That keeps CTE
/// shadowing and catalog resolution in DataFusion's hands; the resolved scan's
/// own source decides which engine samples it. The original alias is returned
/// on the [`PlannedRelation`] so DataFusion applies it over the sampled plan.
#[derive(Debug)]
pub(crate) struct SeriesSampleRelationPlanner;

impl RelationPlanner for SeriesSampleRelationPlanner {
    fn plan_relation(
        &self,
        mut relation: TableFactor,
        context: &mut dyn RelationPlannerContext,
    ) -> DfResult<RelationPlanning> {
        let Some((alias, table_sample)) = take_series_sample(&mut relation) else {
            return Ok(RelationPlanning::Original(Box::new(relation)));
        };
        let fraction = decode_series_sample(&table_sample).map_err(DataFusionError::Plan)?;
        let plan = context.plan(relation)?;
        let LogicalPlan::TableScan(scan) = &plan else {
            return Err(unsupported_relation());
        };
        let engine = engine_of_source(&scan.source)?;
        let method = sample_method(&scan.table_name.to_string(), &engine, fraction)?;
        let sampled = SeriesSampleScan::new(plan, method).into_logical_plan();
        Ok(RelationPlanning::Planned(Box::new(PlannedRelation::new(
            sampled, alias,
        ))))
    }
}

/// Returns the source table's engine, rejecting scans DataFusion cannot map to
/// a GreptimeDB base table.
fn engine_of_source(source: &Arc<dyn TableSource>) -> DfResult<String> {
    let Some(source) = source.as_ref().downcast_ref::<DefaultTableSource>() else {
        return Err(unsupported_relation());
    };
    let Some(adapter) = source
        .table_provider
        .downcast_ref::<DfTableProviderAdapter>()
    else {
        return Err(unsupported_relation());
    };
    Ok(adapter.table().table_info().meta.engine.clone())
}

/// Whether `error` is a series-sample diagnostic that callers must surface
/// without the generic SQL planning wrapper.
pub(crate) fn is_plan_error(error: &DataFusionError) -> bool {
    matches!(
        error.find_root(),
        DataFusionError::Plan(message)
            if message.starts_with("SAMPLE SERIES ")
                || message.starts_with("invalid series sample")
    )
}

/// Rejects relations whose scan cannot be sampled.
fn unsupported_relation() -> DataFusionError {
    DataFusionError::Plan(
        "SAMPLE SERIES is not supported on this relation: it needs a base table of the \
         metric engine or the mito engine, whose regions can prune by series or by \
         primary-key range"
            .to_string(),
    )
}

/// Removes a `SAMPLE SERIES (<fraction>)` clause and the factor alias from
/// `relation`, returning both.
///
/// Returns `None` for a factor without a series sample, leaving it untouched so
/// other sampling syntax keeps its existing DataFusion planning.
fn take_series_sample(relation: &mut TableFactor) -> Option<(Option<TableAlias>, TableSample)> {
    let (alias, sample) = match relation {
        TableFactor::Table { alias, sample, .. } | TableFactor::Derived { alias, sample, .. } => {
            (alias, sample)
        }
        _ => return None,
    };
    let table_sample = match sample.as_ref()? {
        TableSampleKind::BeforeTableAlias(sample) | TableSampleKind::AfterTableAlias(sample) => {
            sample.as_ref()
        }
    };
    if !is_series_sample(table_sample) {
        return None;
    }
    let table_sample = table_sample.clone();
    let alias = alias.take();
    *sample = None;
    Some((alias, table_sample))
}

/// Rejects a table whose storage cannot honour a sample.
///
/// Returns the method that samples `table`, which depends on what the region can
/// prune: the series index of a metric-engine table (`tsid`), or the
/// encoded-primary-key order of a mito-engine table. Every other engine keeps no
/// ordered key a sample could restrict, so sampling it would read every row and
/// keep a fraction of them - the opposite of the pruning the clause exists for.
///
/// Rejecting those engines here means the user gets a planning error instead of a
/// full scan that was asked to be sampled.
pub fn sample_method(table: &str, engine: &str, sample: SeriesSample) -> DfResult<SampleMethod> {
    let method = match engine {
        common_catalog::consts::METRIC_ENGINE => SampleMethod::Series {
            num: sample.num,
            den: sample.den,
        },
        common_catalog::consts::MITO_ENGINE => SampleMethod::PrimaryKey {
            num: sample.num,
            den: sample.den,
        },
        _ => {
            return Err(DataFusionError::Plan(format!(
                "SAMPLE SERIES is not supported on table `{table}`: it uses the `{engine}` \
                 engine, but the clause samples by an ordered key, which only metric-engine \
                 tables (pruned by series) and mito-engine tables (pruned by primary-key range) \
                 keep; `{engine}` has no such key to prune, so the query would read every row"
            )));
        }
    };
    Ok(method)
}

/// Returns whether `table_sample` is the `SAMPLE SERIES ...` shape.
///
/// The SERIES method is recognized before its modifiers or arguments are
/// validated, so an invalid call is rejected by [`decode_series_sample`]
/// instead of being left for default planning to drop.
fn is_series_sample(table_sample: &TableSample) -> bool {
    if table_sample.modifier != TableSampleModifier::Sample || table_sample.name.is_some() {
        return false;
    }
    let Some(quantity) = table_sample.quantity.as_ref() else {
        return false;
    };
    is_series_method(&quantity.value)
}

/// Returns whether `expr` names the `SERIES` sample method.
fn is_series_method(expr: &Expr) -> bool {
    match expr {
        Expr::Function(function) => function
            .name
            .to_string()
            .eq_ignore_ascii_case(SERIES_METHOD),
        Expr::Identifier(identifier) => identifier.value.eq_ignore_ascii_case(SERIES_METHOD),
        _ => false,
    }
}

/// Returns the single argument of a valid `SERIES(1/16)` call.
///
/// Every unsupported function modifier is rejected here, as is an argument list
/// of any other shape.
fn series_method_args(expr: &Expr) -> Option<&Expr> {
    let Expr::Function(function) = expr else {
        return None;
    };
    if !is_series_method(expr)
        || function.uses_odbc_syntax
        || !matches!(&function.parameters, FunctionArguments::None)
        || function.filter.is_some()
        || function.null_treatment.is_some()
        || function.over.is_some()
        || !function.within_group.is_empty()
    {
        return None;
    }
    let FunctionArguments::List(list) = &function.args else {
        return None;
    };
    if list.duplicate_treatment.is_some() || !list.clauses.is_empty() || list.args.len() != 1 {
        return None;
    }
    let FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) = &list.args[0] else {
        return None;
    };
    Some(expr)
}

/// Decodes the fraction of a `SAMPLE SERIES (<fraction>)` clause.
///
/// The caller has already recognized the SERIES method. Every unsupported table
/// modifier is rejected here before the fraction and function arguments are
/// decoded.
fn decode_series_sample(table_sample: &TableSample) -> std::result::Result<SeriesSample, String> {
    if table_sample.modifier != TableSampleModifier::Sample || table_sample.name.is_some() {
        return Err("invalid series sample: expected `SAMPLE SERIES (<fraction>)`".to_string());
    }
    if table_sample.bucket.is_some() {
        return Err("invalid series sample: `SAMPLE SERIES` does not support BUCKET".to_string());
    }
    if table_sample.seed.is_some() {
        return Err(
            "invalid series sample: `SAMPLE SERIES` does not support REPEATABLE or SEED"
                .to_string(),
        );
    }
    if table_sample.offset.is_some() {
        return Err("invalid series sample: `SAMPLE SERIES` does not support OFFSET".to_string());
    }
    let Some(quantity) = table_sample.quantity.as_ref() else {
        return Err(
            "invalid series sample: `SAMPLE SERIES` needs a fraction, e.g. \
                    `SAMPLE SERIES (1/16)`"
                .to_string(),
        );
    };
    if quantity.parenthesized {
        return Err(
            "invalid series sample: `SAMPLE SERIES` does not accept a parenthesized quantity"
                .to_string(),
        );
    }
    if quantity.unit.is_some() {
        return Err(
            "invalid series sample: `SAMPLE SERIES` does not support ROWS or PERCENT".to_string(),
        );
    }
    let Some(expr) = series_method_args(&quantity.value) else {
        return Err(format!(
            "invalid series sample `{expr}`: `SAMPLE SERIES` takes one fraction, e.g. \
             `SAMPLE SERIES (1/16)` or `SAMPLE SERIES (0.0625)`",
            expr = quantity.value
        ));
    };
    fraction_from_expr(expr)
}

/// Decodes a fraction written as `num/den` or as a decimal.
fn fraction_from_expr(expr: &Expr) -> std::result::Result<SeriesSample, String> {
    match expr {
        Expr::Nested(inner) => fraction_from_expr(inner),
        Expr::BinaryOp {
            left,
            op: BinaryOperator::Divide,
            right,
        } => {
            let num = integer_literal(left)?;
            let den = integer_literal(right)?;
            validate_fraction(num.into(), den.into())
        }
        Expr::Value(value) => {
            let Value::Number(text, _) = &value.value else {
                return Err(format!(
                    "invalid series sample `{value}`: expected a fraction such as `1/16` or a \
                     decimal such as `0.0625`"
                ));
            };
            let Some((num, den)) = decimal_fraction(text) else {
                return Err(format!(
                    "invalid series sample `{text}`: expected a fraction such as `1/16` or a \
                     decimal such as `0.0625`"
                ));
            };
            validate_fraction(num, den)
        }
        other => Err(format!(
            "invalid series sample `{other}`: expected a fraction such as `1/16` or a decimal \
             such as `0.0625`"
        )),
    }
}

/// Reads `n` as an unsigned integer literal.
fn integer_literal(expr: &Expr) -> std::result::Result<u64, String> {
    match expr {
        Expr::Nested(inner) => integer_literal(inner),
        Expr::Value(value) => match &value.value {
            Value::Number(text, _) if text.chars().all(|c| c.is_ascii_digit()) => text
                .parse::<u64>()
                .map_err(|_| format!("invalid series sample `{text}`: the value is too large")),
            _ => Err(format!(
                "invalid series sample `{value}`: the numerator and the denominator must be \
                 unsigned integers"
            )),
        },
        other => Err(format!(
            "invalid series sample `{other}`: the numerator and the denominator must be \
             unsigned integers"
        )),
    }
}

/// Turns the digits of a decimal literal into an exact fraction.
fn decimal_fraction(text: &str) -> Option<(u128, u128)> {
    let (integral, fractional) = match text.split_once('.') {
        Some((integral, fractional)) => (integral, fractional),
        None => (text, ""),
    };
    if integral.is_empty() && fractional.is_empty() {
        return None;
    }
    if !integral.chars().all(|c| c.is_ascii_digit())
        || !fractional.chars().all(|c| c.is_ascii_digit())
    {
        return None;
    }
    // Trailing fractional zeros do not change the value, and stripping them
    // keeps a long literal such as `0.5000000000` exactly representable.
    let fractional = fractional.trim_end_matches('0');
    let digits = format!("{integral}{fractional}");
    let num = digits.parse::<u128>().ok()?;
    let den = 10u128.checked_pow(u32::try_from(fractional.len()).ok()?)?;
    Some((num, den))
}

/// Validates and reduces a fraction to the lowest terms.
fn validate_fraction(num: u128, den: u128) -> std::result::Result<SeriesSample, String> {
    if den == 0 {
        return Err(format!(
            "invalid series sample {num}/{den}: the denominator must be greater than 0"
        ));
    }
    if num == 0 {
        return Err(format!(
            "invalid series sample {num}/{den}: the fraction must be greater than 0 and less \
             than 1, e.g. `SAMPLE SERIES (1/16)`"
        ));
    }
    if num >= den {
        return Err(format!(
            "invalid series sample {num}/{den}: the fraction must be less than 1, e.g. \
             `SAMPLE SERIES (1/16)`; 1 or more would keep every series"
        ));
    }
    let divisor = gcd(num, den);
    let (num, den) = (num / divisor, den / divisor);
    if num > u128::from(u32::MAX) || den > u128::from(u32::MAX) {
        return Err(format!(
            "invalid series sample {num}/{den}: the numerator and the denominator must fit in 32 \
             bits"
        ));
    }
    Ok(SeriesSample {
        num: num as u32,
        den: den as u32,
    })
}

fn gcd(a: u128, b: u128) -> u128 {
    if b == 0 { a } else { gcd(b, a % b) }
}

#[cfg(test)]
mod tests {
    use std::ops::ControlFlow;

    use sql::dialect::GreptimeDbDialect;
    use sqlparser::ast::{Visit, Visitor};
    use sqlparser::parser::Parser;

    use super::*;

    fn parse_factor(sql: &str) -> TableFactor {
        struct FindFactor(Option<TableFactor>);

        impl Visitor for FindFactor {
            type Break = ();

            fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<()> {
                self.0 = Some(factor.clone());
                ControlFlow::Break(())
            }
        }

        let statement = Parser::parse_sql(&GreptimeDbDialect {}, sql)
            .unwrap()
            .pop()
            .unwrap();
        let mut finder = FindFactor(None);
        let _ = statement.visit(&mut finder);
        finder.0.expect("query has a table factor")
    }

    fn sample_of(sql: &str) -> (Option<String>, SeriesSample) {
        let mut factor = parse_factor(sql);
        let (alias, table_sample) =
            take_series_sample(&mut factor).expect("query carries a series sample");
        let sample = decode_series_sample(&table_sample).unwrap();
        (alias.map(|alias| alias.name.value), sample)
    }

    fn decode_error(sql: &str) -> String {
        let mut factor = parse_factor(sql);
        let (_, table_sample) =
            take_series_sample(&mut factor).expect("query carries a series sample");
        decode_series_sample(&table_sample).unwrap_err()
    }

    #[test]
    fn test_take_series_sample_division() {
        assert_eq!(
            (None, SeriesSample { num: 1, den: 16 }),
            sample_of("SELECT * FROM metrics SAMPLE SERIES (1/16)")
        );
    }

    #[test]
    fn test_take_series_sample_decimal() {
        assert_eq!(
            (None, SeriesSample { num: 1, den: 16 }),
            sample_of("SELECT ts, v FROM metrics SAMPLE SERIES (0.0625) WHERE v > 0")
        );
    }

    #[test]
    fn test_take_series_sample_decimal_long_and_trailing_zeros() {
        assert_eq!(
            (None, SeriesSample { num: 1, den: 1024 }),
            sample_of("SELECT * FROM metrics SAMPLE SERIES (0.0009765625)")
        );
        assert_eq!(
            (
                None,
                SeriesSample {
                    num: 1,
                    den: 1_048_576
                }
            ),
            sample_of("SELECT * FROM metrics SAMPLE SERIES (0.00000095367431640625)")
        );
        assert_eq!(
            (None, SeriesSample { num: 1, den: 2 }),
            sample_of("SELECT * FROM metrics SAMPLE SERIES (0.5000000000)")
        );
        let error =
            decode_error("SELECT * FROM metrics SAMPLE SERIES (0.123456789012345678901234567890)");
        assert!(error.contains("invalid series sample"), "{error}");
        let error = decode_error("SELECT * FROM metrics SAMPLE SERIES (0.0000000001)");
        assert!(error.contains("must fit in 32 bits"), "{error}");
        let error = decode_error(&format!(
            "SELECT * FROM metrics SAMPLE SERIES (0.{}1)",
            "0".repeat(40)
        ));
        assert!(error.contains("invalid series sample"), "{error}");
    }

    #[test]
    fn test_invalid_series_method_calls_are_rejected() {
        for sql in [
            "SELECT * FROM metrics SAMPLE SERIES ()",
            "SELECT * FROM metrics SAMPLE SERIES (1/4, 1/8)",
            "SELECT * FROM metrics SAMPLE SERIES",
            "SELECT * FROM metrics SAMPLE SERIES (1/4, 1/8) REPEATABLE (42)",
            "SELECT * FROM metrics SAMPLE SERIES () ROWS",
            "SELECT * FROM metrics SAMPLE SERIES (1/4) OVER ()",
            "SELECT * FROM metrics SAMPLE SERIES (1/4) OFFSET 1",
        ] {
            let mut factor = parse_factor(sql);
            let (_, table_sample) = take_series_sample(&mut factor)
                .unwrap_or_else(|| panic!("SERIES method must be recognized: {sql}"));
            let error = decode_series_sample(&table_sample).unwrap_err();
            assert!(error.contains("invalid series sample"), "{sql}: {error}");
        }
    }

    #[test]
    fn test_take_series_sample_after_alias() {
        assert_eq!(
            (Some("m".to_string()), SeriesSample { num: 1, den: 4 }),
            sample_of("SELECT m.v FROM metrics AS m SAMPLE SERIES (2/8)")
        );
    }

    #[test]
    fn test_take_series_sample_before_alias() {
        let mut factor = parse_factor("SELECT m.v FROM metrics AS m SAMPLE SERIES (1/16)");
        let TableFactor::Table { sample, .. } = &mut factor else {
            panic!("expected a table factor");
        };
        let TableSampleKind::AfterTableAlias(table_sample) = sample.take().unwrap() else {
            panic!("expected a sample after the alias");
        };
        *sample = Some(TableSampleKind::BeforeTableAlias(table_sample));
        let (alias, table_sample) =
            take_series_sample(&mut factor).expect("query carries a series sample");
        assert_eq!(Some("m".to_string()), alias.map(|alias| alias.name.value));
        assert_eq!(
            SeriesSample { num: 1, den: 16 },
            decode_series_sample(&table_sample).unwrap()
        );
    }

    #[test]
    fn test_take_series_sample_leaves_bare_factor() {
        let mut factor = parse_factor("SELECT m.v FROM metrics AS m SAMPLE SERIES (1/16)");
        take_series_sample(&mut factor).unwrap();
        let TableFactor::Table { alias, sample, .. } = factor else {
            panic!("expected a table factor");
        };
        assert!(alias.is_none());
        assert!(sample.is_none());
    }

    #[test]
    fn test_tablesample_is_left_alone() {
        for sql in [
            "SELECT COUNT(*) FROM t TABLESAMPLE (10 PERCENT)",
            "SELECT COUNT(*) FROM t TABLESAMPLE SYSTEM (25 PERCENT)",
            "SELECT COUNT(*) FROM t TABLESAMPLE (100 ROWS)",
            "SELECT COUNT(*) FROM t SAMPLE (10)",
            "SELECT COUNT(*) FROM t SAMPLE SYSTEM (25 PERCENT)",
        ] {
            let mut factor = parse_factor(sql);
            assert!(
                take_series_sample(&mut factor).is_none(),
                "TABLESAMPLE must stay on the factor: {sql}"
            );
            let TableFactor::Table { sample, .. } = factor else {
                panic!("expected a table factor");
            };
            assert!(sample.is_some(), "{sql}");
        }
    }

    #[test]
    fn test_invalid_fractions_are_rejected() {
        for (sql, expected) in [
            (
                "SELECT * FROM metrics SAMPLE SERIES (0)",
                "the fraction must be greater than 0 and less than 1",
            ),
            (
                "SELECT * FROM metrics SAMPLE SERIES (0/16)",
                "the fraction must be greater than 0 and less than 1",
            ),
            (
                "SELECT * FROM metrics SAMPLE SERIES (1/1)",
                "the fraction must be less than 1",
            ),
            (
                "SELECT * FROM metrics SAMPLE SERIES (3/2)",
                "the fraction must be less than 1",
            ),
            (
                "SELECT * FROM metrics SAMPLE SERIES (1.5)",
                "the fraction must be less than 1",
            ),
            (
                "SELECT * FROM metrics SAMPLE SERIES (1/0)",
                "the denominator must be greater than 0",
            ),
            (
                "SELECT * FROM metrics SAMPLE SERIES (x/16)",
                "the numerator and the denominator must be unsigned integers",
            ),
        ] {
            let error = decode_error(sql);
            assert!(error.contains(expected), "{sql}: {error}");
        }
    }
}
