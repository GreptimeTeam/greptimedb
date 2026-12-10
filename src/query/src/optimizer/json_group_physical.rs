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

use arrow_schema::{DataType, Schema};
use common_function::scalars::json::json_get::{JsonGetWithType, json_object_path};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{Result, ScalarValue};
use datafusion_physical_expr::expressions::{CastExpr, Column as PhysicalColumn, Literal, lit};
use datafusion_physical_expr::utils::collect_columns;
use datafusion_physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datatypes::extension::json::is_json2_extension_type;
use datatypes::schema::{STRING_DICTIONARY_TYPE, dictionary_string_type};
use table::table::scan::RegionScanExec;

/// Keeps a dictionary-encoded string leaf as the key of a partial hash aggregate.
///
/// Matches a single grouping key such as `json_get(payload, '$.event.kind')` with a
/// literal object path and a planned result of `Utf8View`. This helps when many rows
/// share the same string because DataFusion can reuse the hash and group lookup for a
/// dictionary entry while consuming the input batches.
///
/// A direct region scan can supply a new physical layout for the JSON2 column.
/// If the scan declines, the original plan is retained. Other inputs qualify
/// if their schema already exposes the requested leaf as
/// `Dictionary(Int32, Utf8)`. Once the input schema confirms the layout, the rule
/// rebuilds `json_get` and the partial aggregate with a dictionary key. A projection
/// casts the key back to `Utf8View` on the partial output, so downstream exchanges
/// and final aggregates see the same schema even if regions choose different layouts.
///
/// Example plans for grouping by `json_get(payload, '$.event.kind') AS kind` and
/// computing `COUNT(*)`. The trees show the physical key types and omit other columns.
///
/// Before specialization
/// ```text
/// AggregateExec (FinalPartitioned, group by kind)
///   RepartitionExec (hash on kind: Utf8View)
///     AggregateExec (Partial, group by json_get(...) AS kind: Utf8View)
///       RegionScanExec (payload.event.kind: Utf8View)
/// ```
///
/// After specialization
/// ```text
/// AggregateExec (FinalPartitioned, group by kind)
///   RepartitionExec (hash on kind: Utf8View)
///     ProjectionExec (CAST(kind AS Utf8View) AS kind, pass through count state)
///       AggregateExec (Partial, group by json_get(...) AS kind: Dictionary(Int32, Utf8))
///         RegionScanExec (payload.event.kind: Dictionary(Int32, Utf8))
/// ```
///
/// TODO(LFC): This optimization may help for other types of columns, as long as they show up in
///   the `GROUP BY`. However, we'd better postpone doing it until we have an evidence to see it
///   (like a benchmark suite, etc).
#[derive(Debug)]
pub(crate) struct JsonGroupPhysicalRule;

impl PhysicalOptimizerRule for JsonGroupPhysicalRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(plan.transform_up(specialize_json_aggregate)?.data)
    }

    fn name(&self) -> &str {
        "JsonGroupPhysicalRule"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

fn specialize_json_aggregate(
    plan: Arc<dyn ExecutionPlan>,
) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    let Some(agg) = plan.downcast_ref::<AggregateExec>() else {
        return Ok(Transformed::no(plan));
    };
    let Some((get, name, path)) = json_string_group(agg) else {
        return Ok(Transformed::no(plan));
    };
    let Some(keys) = json_object_path(path)? else {
        return Ok(Transformed::no(plan));
    };
    let Some(input) = dictionary_input(agg, get, &keys)? else {
        return Ok(Transformed::no(plan));
    };
    let input_schema = input.schema();
    let root = get.args()[0].return_field(&input_schema)?;
    if nested_type(root.data_type(), &keys) != Some(&*STRING_DICTIONARY_TYPE) {
        return Ok(Transformed::no(plan));
    }

    let grouped = dictionary_aggregate(agg, get, name, input)?;
    Ok(Transformed::yes(Arc::new(restore_string_group(
        grouped,
        &agg.schema(),
    )?)))
}

fn json_string_group(agg: &AggregateExec) -> Option<(&ScalarFunctionExpr, &str, &str)> {
    if agg.mode() != &AggregateMode::Partial || !agg.group_expr().is_single() {
        return None;
    }
    let [(expr, name)] = agg.group_expr().expr() else {
        return None;
    };
    let get = expr.downcast_ref::<ScalarFunctionExpr>()?;
    if get.name() != JsonGetWithType::NAME || get.return_type() != &DataType::Utf8View {
        return None;
    }
    let path = get
        .args()
        .get(1)?
        .downcast_ref::<Literal>()?
        .value()
        .try_as_str()
        .flatten()?;
    Some((get, name, path))
}

fn dictionary_input(
    agg: &AggregateExec,
    get: &ScalarFunctionExpr,
    path: &[String],
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let Some(scan) = agg.input().downcast_ref::<RegionScanExec>() else {
        // Other inputs may already expose the dictionary in their schema.
        return Ok(Some(Arc::clone(agg.input())));
    };
    let args = get.args();
    let Some(root) = args[0].downcast_ref::<PhysicalColumn>() else {
        return Ok(None);
    };
    let schema = scan.schema();
    let field = schema.field(root.index());
    // Aggregate arguments, filters and ordering expressions retain their original
    // bindings. Changing a shared root's type could invalidate those bindings.
    if !is_json2_extension_type(field) || aggregate_reads_column(agg, root.index()) {
        return Ok(None);
    }
    if let Some(hint) = args.get(2)
        && !matches!(
            hint.downcast_ref::<Literal>().map(Literal::value),
            Some(ScalarValue::Utf8View(None))
        )
    {
        return Ok(None);
    }
    let Some(ty) = dictionary_string_type(field.data_type(), path) else {
        return Ok(None);
    };
    let metadata = scan.scanner_metadata();
    let Some(column) = metadata.column_by_name(field.name()) else {
        return Ok(None);
    };
    Ok(scan
        .with_output_field_type(column.column_id, &ty)?
        .map(|scan| Arc::new(scan) as _))
}

fn nested_type<'a>(mut ty: &'a DataType, path: &[String]) -> Option<&'a DataType> {
    for key in path {
        let DataType::Struct(fields) = ty else {
            return None;
        };
        ty = fields.find(key)?.1.data_type();
    }
    Some(ty)
}

fn dictionary_aggregate(
    agg: &AggregateExec,
    get: &ScalarFunctionExpr,
    name: &str,
    input: Arc<dyn ExecutionPlan>,
) -> Result<AggregateExec> {
    let input_schema = input.schema();
    let mut args = get.args()[..2].to_vec();
    // json_get uses the type of its third argument as the physical return type.
    args.push(lit(ScalarValue::try_from(&*STRING_DICTIONARY_TYPE)?));
    let key = ScalarFunctionExpr::try_new(
        JsonGetWithType::udf(),
        args,
        &input_schema,
        Arc::new(get.config_options().clone()),
    )?;
    Ok(AggregateExec::try_new(
        *agg.mode(),
        PhysicalGroupBy::new_single(vec![(Arc::new(key), name.to_owned())]),
        agg.aggr_expr().to_vec(),
        agg.filter_expr().to_vec(),
        input,
        input_schema,
    )?
    .with_limit_options(agg.limit_options()))
}

fn restore_string_group(grouped: AggregateExec, output_schema: &Schema) -> Result<ProjectionExec> {
    let columns = output_schema.fields().iter().enumerate().map(|(i, f)| {
        let column: Arc<dyn PhysicalExpr> = Arc::new(PhysicalColumn::new(f.name(), i));
        let expr = if i == 0 {
            Arc::new(CastExpr::new(column, DataType::Utf8View, None))
        } else {
            column
        };
        (expr, f.name().clone())
    });
    ProjectionExec::try_new(columns, Arc::new(grouped))
}

fn aggregate_reads_column(agg: &AggregateExec, index: usize) -> bool {
    let reads_root =
        |expr: &Arc<dyn PhysicalExpr>| collect_columns(expr).iter().any(|col| col.index() == index);
    agg.filter_expr().iter().flatten().any(reads_root)
        || agg.aggr_expr().iter().any(|expr| {
            expr.expressions().iter().any(reads_root)
                || expr.order_bys().iter().any(|sort| reads_root(&sort.expr))
        })
}

#[cfg(test)]
mod tests {
    use arrow_schema::Field;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion_common::plan_datafusion_err;

    use super::*;

    #[test]
    fn partial_group_key_follows_input_layout() -> Result<()> {
        let dictionary = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
        for leaf in [DataType::Utf8View, dictionary] {
            let payload = DataType::Struct(vec![Field::new("kind", leaf.clone(), true)].into());
            let schema = Arc::new(Schema::new(vec![Field::new("payload", payload, true)]));
            let input = Arc::new(EmptyExec::new(Arc::clone(&schema)));
            let get = ScalarFunctionExpr::try_new(
                JsonGetWithType::udf(),
                vec![
                    Arc::new(PhysicalColumn::new("payload", 0)),
                    Arc::new(Literal::new("$.kind".into())),
                ],
                &schema,
                Arc::new(ConfigOptions::default()),
            )?;
            let group = PhysicalGroupBy::new_single(vec![(Arc::new(get), "kind".into())]);
            let plan: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
                AggregateMode::Partial,
                group,
                vec![],
                vec![],
                input,
                schema,
            )?);
            let optimized =
                JsonGroupPhysicalRule.optimize(Arc::clone(&plan), &ConfigOptions::default())?;
            assert_eq!(optimized.schema(), plan.schema());
            assert_eq!(optimized.schema().field(0).data_type(), &DataType::Utf8View);
            if leaf == DataType::Utf8View {
                assert!(Arc::ptr_eq(&optimized, &plan));
                continue;
            }
            let aggregate = optimized
                .downcast_ref::<ProjectionExec>()
                .and_then(|projection| projection.input().downcast_ref::<AggregateExec>())
                .ok_or_else(|| {
                    plan_datafusion_err!("expected projection over partial aggregate")
                })?;
            assert_eq!(aggregate.mode(), &AggregateMode::Partial);
            assert_eq!(
                aggregate.group_expr().expr()[0]
                    .0
                    .data_type(&aggregate.input().schema())?,
                leaf
            );
        }
        Ok(())
    }
}
