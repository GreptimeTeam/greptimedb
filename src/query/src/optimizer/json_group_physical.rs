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

use arrow_schema::{DataType, Field, Schema};
use common_function::scalars::json::json_get::{JsonGetWithType, json_object_path};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{Result, ScalarValue};
use datafusion_physical_expr::expressions::{CastExpr, Column as PhysicalColumn, Literal};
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
/// Once the scan accepts, the rule rebuilds `json_get` and the partial aggregate
/// with a dictionary key. Aggregates with a group limit keep their bounded state. A projection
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
    let grouped = dictionary_aggregate(agg, get, name, input)?;
    Ok(Transformed::yes(Arc::new(restore_string_group(
        grouped,
        &agg.schema(),
    )?)))
}

fn json_string_group(agg: &AggregateExec) -> Option<(&ScalarFunctionExpr, &str, &str)> {
    if agg.mode() != &AggregateMode::Partial
        || agg.limit_options().is_some()
        || !agg.group_expr().is_single()
    {
        return None;
    }
    let [(expr, name)] = agg.group_expr().expr() else {
        return None;
    };
    let get = expr.downcast_ref::<ScalarFunctionExpr>()?;
    if get.name() != JsonGetWithType::NAME || get.return_type() != &DataType::Utf8View {
        return None;
    }
    let path = match get.args() {
        [_, path] => path,
        [_, path, hint]
            if matches!(
                hint.downcast_ref::<Literal>().map(Literal::value),
                Some(ScalarValue::Utf8View(None))
            ) =>
        {
            path
        }
        _ => return None,
    };
    let path = path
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
        return Ok(None);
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

fn dictionary_aggregate(
    agg: &AggregateExec,
    get: &ScalarFunctionExpr,
    name: &str,
    input: Arc<dyn ExecutionPlan>,
) -> Result<AggregateExec> {
    let input_schema = input.schema();
    // The scan has agreed to this layout. Keep the SQL arguments and set the physical result.
    let key = ScalarFunctionExpr::new(
        get.name(),
        JsonGetWithType::udf(),
        get.args().to_vec(),
        Arc::new(Field::new(get.name(), STRING_DICTIONARY_TYPE.clone(), true)),
        Arc::new(get.config_options().clone()),
    );
    AggregateExec::try_new(
        *agg.mode(),
        PhysicalGroupBy::new_single(vec![(Arc::new(key), name.to_owned())]),
        agg.aggr_expr().to_vec(),
        agg.filter_expr().to_vec(),
        input,
        input_schema,
    )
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
