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

use datafusion_common::Result;
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion_expr::{Expr, Operator};
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_optimizer::PhysicalOptimizerRule;
use datafusion_physical_plan::ExecutionPlan;
use datafusion_physical_plan::expressions::Column;
use datafusion_physical_plan::filter::FilterExec;
use datafusion_physical_plan::projection::ProjectionExec;
use datafusion_physical_plan::repartition::RepartitionExec;
use datafusion_physical_plan::union::UnionExec;

use crate::table::scan::{PartialStatAggrRule, RegionScanExec};

/// Replaces `[projection] -> filter -> [projection] -> scan`, where the filter
/// is exactly the scan's `matches_term` filters and no output column reads the
/// filtered column, with the union of a scan of the rows the engine proved
/// from postings and the original plan over the remaining sources.
#[derive(Debug, Default)]
pub struct TermSelectionRule;

impl TermSelectionRule {
    /// Returns the column the scan's term filters read.
    fn term_column(scan: &RegionScanExec) -> Option<String> {
        let mut name: Option<String> = None;
        for expr in scan
            .request()
            .filters
            .iter()
            .flat_map(datafusion_expr::utils::split_conjunction)
        {
            let expr = match expr {
                Expr::Not(inner) => inner.as_ref(),
                expr => expr,
            };
            for expr in datafusion_expr::utils::split_binary(expr, Operator::Or) {
                let Expr::ScalarFunction(func) = expr else {
                    continue;
                };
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

    fn rewrite(plan: Arc<dyn ExecutionPlan>) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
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
        if !PartialStatAggrRule::is_term_filter(scan, &chain, filter.predicate()) {
            return Ok(Transformed::no(plan));
        }
        let Some(term_column) = Self::term_column(scan) else {
            return Ok(Transformed::no(plan));
        };

        // The scan column and output name of every output column.
        let input_schema = filter.input().schema();
        let mut columns = Vec::new();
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
            let Some(name) = PartialStatAggrRule::source_expr(&expr, &chain, 0)
                .filter(|(_, level)| *level == chain.len())
                .and_then(|(expr, _)| expr.downcast_ref::<Column>())
                .map(|column| column.name().to_string())
                .filter(|name| *name != term_column)
            else {
                return Ok(Transformed::no(plan));
            };
            columns.push((name, field.name().clone()));
        }
        if columns.is_empty() {
            return Ok(Transformed::no(plan));
        }

        let Some((proven, residual)) = scan.take_term_selection()? else {
            return Ok(Transformed::no(plan));
        };
        let proven: Arc<dyn ExecutionPlan> = Arc::new(proven);
        let proven_schema = proven.schema();
        let exprs = columns
            .into_iter()
            .map(|(name, alias)| {
                let column: Arc<dyn PhysicalExpr> =
                    Arc::new(Column::new(&name, proven_schema.index_of(&name)?));
                Ok((column, alias))
            })
            .collect::<Result<Vec<_>>>()?;
        let proven: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(exprs, proven)?);
        let residual = PartialStatAggrRule::replace_scan(&plan, Arc::new(residual))?;
        Ok(Transformed::yes(UnionExec::try_new(vec![
            proven, residual,
        ])?))
    }
}

impl PhysicalOptimizerRule for TermSelectionRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(Self::rewrite).data()
    }

    fn name(&self) -> &str {
        "term_selection"
    }

    fn schema_check(&self) -> bool {
        true
    }
}
