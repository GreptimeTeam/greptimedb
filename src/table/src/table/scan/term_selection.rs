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

//! Reads the rows matching `matches_term` filters from postings instead of
//! evaluating the filters on the text column.

use std::sync::Arc;

use datafusion_common::arrow::datatypes::{Schema, SchemaRef};
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion_common::{Result, internal_err};
use datafusion_expr::utils::split_conjunction;
use datafusion_expr::{Expr, Operator};
use datafusion_physical_expr::{PhysicalExpr, conjunction};
use datafusion_physical_optimizer::PhysicalOptimizerRule;
use datafusion_physical_plan::ExecutionPlan;
use datafusion_physical_plan::execution_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};
use datafusion_physical_plan::expressions::Column;
use datafusion_physical_plan::filter::FilterExec;
use datafusion_physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion_physical_plan::projection::ProjectionExec;
use datafusion_physical_plan::repartition::RepartitionExec;
use datafusion_physical_plan::union::UnionExec;

use crate::table::scan::{PartialStatAggrRule, RegionScanExec};

/// Replaces `[projection] -> filter -> [projection] -> scan`, where the filter
/// holds the scan's `matches_term` filters and no output column or other
/// condition of the filter reads the filtered column, with the union of a
/// scan of the rows the engine proved from postings, filtered by the other
/// conditions, and the original plan over the remaining sources.
#[derive(Debug, Default)]
pub struct TermSelectionRule;

impl TermSelectionRule {
    /// Returns the column the term filters among `filters` read.
    fn term_column(filters: &[Expr]) -> Option<String> {
        let mut name: Option<String> = None;
        for expr in filters.iter().flat_map(split_conjunction) {
            let expr = match expr {
                Expr::Not(inner) => inner.as_ref(),
                expr => expr,
            };
            for expr in datafusion_expr::utils::split_binary(expr, Operator::Or) {
                let Expr::ScalarFunction(func) = expr else {
                    continue;
                };
                if func.name() != "matches_term" {
                    continue;
                }
                let Some(Expr::ScalarFunction(lower)) = func.args.first() else {
                    return None;
                };
                let [Expr::Column(column)] = lower.args.as_slice() else {
                    return None;
                };
                if name.get_or_insert_with(|| column.name.clone()) != &column.name {
                    return None;
                }
            }
        }
        name
    }

    /// Splits the scan of a statistics split's residual, which doesn't carry
    /// the `filters` pushed to the scan it replaced.
    pub(crate) fn select_residual(
        plan: Arc<dyn ExecutionPlan>,
        filters: &[Expr],
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Self::rewrite(plan, Some(filters)).data()
    }

    /// Also splits `projection -> limits -> filter`: without an order, a limit
    /// may keep any rows, so the limits stay above the union.
    fn rewrite(
        plan: Arc<dyn ExecutionPlan>,
        filters: Option<&[Expr]>,
    ) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
        let Some(projection) = plan.downcast_ref::<ProjectionExec>() else {
            return Self::rewrite_filter(plan, filters);
        };
        let mut limits = Vec::new();
        let mut child = projection.input();
        while child.is::<GlobalLimitExec>() || child.is::<LocalLimitExec>() {
            limits.push(child.clone());
            let [next] = child.children()[..] else {
                return Ok(Transformed::no(plan));
            };
            child = next;
        }
        if limits.is_empty() || !child.is::<FilterExec>() {
            return Self::rewrite_filter(plan, filters);
        }
        let below = Arc::new(ProjectionExec::try_new(
            projection.expr().to_vec(),
            child.clone(),
        )?);
        let split = Self::rewrite_filter(below, filters)?;
        if !split.transformed {
            return Ok(Transformed::no(plan));
        }
        let mut rewritten = split.data;
        for limit in limits.into_iter().rev() {
            rewritten = limit.replace_children(
                vec![rewritten],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )?;
        }
        Ok(Transformed::yes(rewritten))
    }

    fn rewrite_filter(
        plan: Arc<dyn ExecutionPlan>,
        filters: Option<&[Expr]>,
    ) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
        let projection = plan.downcast_ref::<ProjectionExec>();
        let filter = match projection {
            Some(projection) => projection.input().downcast_ref::<FilterExec>(),
            None => plan.downcast_ref::<FilterExec>(),
        };
        let Some(filter) = filter.filter(|filter| filter.fetch().is_none()) else {
            return Ok(Transformed::no(plan));
        };
        let mut chain = Vec::new();
        let mut child = filter.input();
        let scan = loop {
            if let Some(scan) = child.downcast_ref::<RegionScanExec>() {
                break scan;
            }
            if !child.is::<ProjectionExec>() && !child.is::<RepartitionExec>() {
                return Ok(Transformed::no(plan));
            }
            chain.push(child.as_ref());
            let [next] = child.children()[..] else {
                return Ok(Transformed::no(plan));
            };
            child = next;
        };
        let filters = filters.unwrap_or(&scan.request().filters);
        let scan_schema = scan.schema();
        let Some(rest) = PartialStatAggrRule::term_filter_rest(
            filters,
            &scan_schema,
            &chain,
            filter.predicate(),
        ) else {
            return Ok(Transformed::no(plan));
        };
        let Some(term_column) = Self::term_column(filters) else {
            return Ok(Transformed::no(plan));
        };
        // The proven scan reads the scan's columns except the term column.
        let proven_schema: SchemaRef = Arc::new(Schema::new(
            scan_schema
                .fields()
                .iter()
                .filter(|field| *field.name() != term_column)
                .cloned()
                .collect::<Vec<_>>(),
        ));
        let Some(rest) = rest
            .into_iter()
            .map(|expr| onto_scan(expr, &chain, 0, &proven_schema))
            .collect::<Option<Vec<_>>>()
        else {
            return Ok(Transformed::no(plan));
        };
        let input_schema = filter.input().schema();
        let mut outputs = Vec::new();
        for (i, field) in plan.schema().fields().iter().enumerate() {
            let index = match projection {
                Some(projection) => match projection.expr()[i].expr.downcast_ref::<Column>() {
                    Some(column) => column.index(),
                    None => return Ok(Transformed::no(plan)),
                },
                None => i,
            };
            let index = filter
                .projection()
                .as_ref()
                .map_or(index, |projection| projection[index]);
            let expr: Arc<dyn PhysicalExpr> =
                Arc::new(Column::new(input_schema.field(index).name(), index));
            let Some(expr) = onto_scan(&expr, &chain, 0, &proven_schema) else {
                return Ok(Transformed::no(plan));
            };
            outputs.push((expr, field.name().clone()));
        }

        let Some((proven, residual)) = scan.take_term_selection()? else {
            return Ok(Transformed::no(plan));
        };
        let mut proven: Arc<dyn ExecutionPlan> = Arc::new(proven);
        if !proven
            .schema()
            .fields()
            .iter()
            .map(|field| field.name())
            .eq(proven_schema.fields().iter().map(|field| field.name()))
        {
            return internal_err!(
                "proven scan schema {:?} is not the scan schema without {term_column}",
                proven.schema()
            );
        }
        if !rest.is_empty() {
            proven = Arc::new(FilterExec::try_new(conjunction(rest), proven)?);
        }
        let proven: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(outputs, proven)?);
        let residual = PartialStatAggrRule::replace_scan(&plan, Arc::new(residual))?;
        Ok(Transformed::yes(UnionExec::try_new(vec![
            proven, residual,
        ])?))
    }
}

/// Rewrites `expr`, evaluated on the output of `chain[level]`, onto `schema`,
/// which holds scan columns by name. Returns `None` if it reads a column
/// `schema` doesn't hold.
fn onto_scan(
    expr: &Arc<dyn PhysicalExpr>,
    chain: &[&dyn ExecutionPlan],
    level: usize,
    schema: &SchemaRef,
) -> Option<Arc<dyn PhysicalExpr>> {
    if expr.is::<Column>() {
        let (source, level) = PartialStatAggrRule::source_expr(expr, chain, level)?;
        return match source.downcast_ref::<Column>() {
            Some(column) if level == chain.len() => Some(Arc::new(Column::new(
                column.name(),
                schema.index_of(column.name()).ok()?,
            ))),
            Some(_) => None,
            None => onto_scan(source, chain, level, schema),
        };
    }
    let children = expr
        .children()
        .into_iter()
        .map(|child| onto_scan(child, chain, level, schema))
        .collect::<Option<Vec<_>>>()?;
    if children.is_empty() {
        return Some(expr.clone());
    }
    expr.clone().with_new_children(children).ok()
}

impl PhysicalOptimizerRule for TermSelectionRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|plan| Self::rewrite(plan, None)).data()
    }

    fn name(&self) -> &str {
        "term_selection"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use datafusion_common::arrow::datatypes::{DataType, Field};
    use datafusion_physical_plan::empty::EmptyExec;
    use datafusion_physical_plan::expressions::{IsNullExpr, col};

    use super::*;

    #[test]
    fn onto_scan_maps_by_name_and_declines_the_term_column() {
        let scan_schema = Arc::new(Schema::new(vec![
            Field::new("host", DataType::Utf8, true),
            Field::new("msg", DataType::Utf8, true),
            Field::new("ts", DataType::Int64, false),
        ]));
        // Common subexpression elimination projects a value computed from the
        // term column, like `lower(msg)`.
        let projection = ProjectionExec::try_new(
            vec![
                (col("ts", &scan_schema).unwrap(), "ts".to_string()),
                (
                    Arc::new(IsNullExpr::new(col("msg", &scan_schema).unwrap())) as _,
                    "__common_expr_1".to_string(),
                ),
            ],
            Arc::new(EmptyExec::new(scan_schema.clone())),
        )
        .unwrap();
        let proven: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("host", DataType::Utf8, true),
            Field::new("ts", DataType::Int64, false),
        ]));
        let chain: [&dyn ExecutionPlan; 1] = [&projection];

        let ts: Arc<dyn PhysicalExpr> = Arc::new(Column::new("ts", 0));
        let mapped = onto_scan(&ts, &chain, 0, &proven).unwrap();
        let mapped = mapped.downcast_ref::<Column>().unwrap();
        assert_eq!((mapped.name(), mapped.index()), ("ts", 1));

        let common: Arc<dyn PhysicalExpr> = Arc::new(Column::new("__common_expr_1", 1));
        assert!(onto_scan(&common, &chain, 0, &proven).is_none());
    }
}
