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

use arrow_schema::DataType;
use common_function::scalars::json::json_get::JsonGetWithType;
use datafusion::config::ConfigOptions;
use datafusion_common::tree_node::Transformed;
use datafusion_common::{DFSchema, DFSchemaRef, Result, ScalarValue};
use datafusion_expr::logical_plan::{
    Distinct, Filter, Limit, Projection, Repartition, Sort, SubqueryAlias, Union,
};
use datafusion_expr::{Expr, LogicalPlan, UserDefinedLogicalNodeCore};
use datafusion_optimizer::analyzer::AnalyzerRule;
use datatypes::extension::json::{
    Json2ExtensionType, is_json2_extension_type, is_legacy_json2_extension_type,
};

use crate::dist_plan::MergeScanLogicalPlan;

/// Keeps JSON2 schemas consistent across distributed query boundaries.
///
/// An unresolved JSON2 column is represented as an empty `Struct`, while a remote stage always
/// emits a concrete Arrow array. DataFusion expects the schema declared by a logical node, the
/// schema used to build its physical plan, and the schema of its record batches to agree. This rule
/// gives each [`MergeScanLogicalPlan`] the concrete schema emitted by its remote stage and propagates
/// that schema through the local plan.
///
/// For example:
///
/// - `SELECT j FROM t` transfers the complete JSON2 value as `Binary` (`Variant`). A projection or
///   window above the MergeScan must therefore also describe `j` as `Binary`, not an empty `Struct`.
/// - `SELECT j.a FROM t` may transfer the complete `j` as `Binary` and extract `a` locally, or
///   transfer only the extracted scalar when the expression runs remotely. The boundary schema
///   must describe the remote output rather than the local expression that consumes it.
/// - `SELECT l.j, r.j FROM l JOIN r ON l.k = r.k` has two independent boundaries. Each input and the
///   join schema must agree on the concrete type of its JSON2 column.
///
/// Correcting only the physical MergeScan schema can make simple queries work because many
/// operators access columns by position, but it leaves the logical plan describing a different
/// type. Keeping the schemas consistent lets optimizers, physical planners, validators, and future
/// type-aware operators rely on the normal DataFusion contract. It also keeps the generic physical
/// MergeScan implementation independent of JSON2.
///
/// The boundary schema and the storage read layout answer different questions. For
/// `SELECT j.a::BIGINT FROM t`, the storage scan may use a structured `{a: Int64}` layout, while the
/// distributed boundary can still emit either the complete `j` as `Binary` or only `a` as `Int64`.
/// Therefore this rule cannot replace the separate JSON2 scan-type inference.
#[derive(Debug)]
pub(crate) struct JsonSchemaConcretizeRule;

impl AnalyzerRule for JsonSchemaConcretizeRule {
    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        let plan = plan.transform_up_with_subqueries(|plan| {
            let LogicalPlan::Extension(mut extension) = plan else {
                return Ok(Transformed::no(plan));
            };
            let Some(merge_scan) = extension
                .node
                .as_any()
                .downcast_ref::<MergeScanLogicalPlan>()
            else {
                return Ok(Transformed::no(LogicalPlan::Extension(extension)));
            };

            let schema = concretize_json2_schema(merge_scan.schema())?;
            if schema.as_ref() == merge_scan.schema().as_ref() {
                return Ok(Transformed::no(LogicalPlan::Extension(extension)));
            }

            extension.node = Arc::new(merge_scan.clone().with_output_schema(schema));
            Ok(Transformed::yes(LogicalPlan::Extension(extension)))
        })?;

        if plan.transformed {
            plan.data
                .transform_up_with_subqueries(|plan| {
                    if matches!(plan, LogicalPlan::Extension(_)) || plan.inputs().is_empty() {
                        return Ok(Transformed::no(plan));
                    }
                    let mut plan = plan.recompute_schema()?;
                    match &mut plan {
                        LogicalPlan::Projection(projection) => {
                            for expr in &mut projection.expr {
                                mark_json_get_for_pushdown(expr, projection.input.schema());
                            }
                        }
                        LogicalPlan::Union(union) => concretize_json2_union(union)?,
                        _ => {}
                    }
                    Ok(Transformed::yes(plan))
                })
                .map(|x| x.data)
        } else {
            Ok(plan.data)
        }
    }

    fn name(&self) -> &str {
        "JsonSchemaConcretizeRule"
    }
}

// Let DataFusion move a projected JSON2 extraction to the input that owns the column.
// Keep conditional expressions and remote scan predicates in their original evaluation scope.
fn mark_json_get_for_pushdown(expr: &mut Expr, schema: &DFSchema) {
    match expr {
        Expr::Alias(alias) => mark_json_get_for_pushdown(&mut alias.expr, schema),
        Expr::BinaryExpr(binary) if binary.op.is_numerical_operators() => {
            mark_json_get_for_pushdown(&mut binary.left, schema);
            mark_json_get_for_pushdown(&mut binary.right, schema);
        }
        Expr::Negative(inner) => mark_json_get_for_pushdown(inner, schema),
        Expr::ScalarFunction(f) if f.name() == JsonGetWithType::NAME => {
            if let [Expr::Column(column), Expr::Literal(_, _), rest @ ..] = f.args.as_slice()
                && matches!(rest, [] | [Expr::Literal(_, _)])
                && let Some(index) = schema.maybe_index_of_column(column)
                && is_json2_extension_type(schema.field(index))
            {
                f.func = JsonGetWithType::pushdown_udf();
            }
        }
        _ => {}
    }
}

// UNION coercion can turn SQL NULL into a null Struct before the distributed
// boundary resolves its JSON2 sibling to Binary. Retype only proven nulls.
fn concretize_json2_union(union: &mut Union) -> Result<()> {
    let mut targets = Vec::new();
    for (index, field) in union.schema.fields().iter().enumerate() {
        if !matches!(field.data_type(), DataType::Struct(_)) {
            continue;
        }
        let json_field = union
            .inputs
            .iter()
            .map(|input| input.schema().field(index))
            .find(|f| f.data_type() == &DataType::Binary && is_json2_extension_type(f));
        if let Some(json_field) = json_field
            && union.inputs.iter().all(|input| {
                input.schema().field(index).data_type() == &DataType::Binary
                    || is_null_output(input, index)
            })
        {
            targets.push((index, Arc::clone(json_field)));
        }
    }
    if targets.is_empty() {
        return Ok(());
    }

    for input in &mut union.inputs {
        let mut exprs = None;
        for (index, target) in &targets {
            let index = *index;
            let (qualifier, field) = input.schema().qualified_field(index);
            if field.data_type() == &DataType::Binary {
                continue;
            }
            let exprs = exprs
                .get_or_insert_with(|| input.schema().iter().map(Expr::from).collect::<Vec<_>>());
            exprs[index] = Expr::Literal(ScalarValue::Binary(None), Some(target.as_ref().into()))
                .alias_qualified(qualifier.cloned(), field.name());
        }
        if let Some(exprs) = exprs {
            *input = Arc::new(LogicalPlan::Projection(Projection::try_new(
                exprs,
                Arc::clone(input),
            )?));
        }
    }
    union.schema = Union::try_new(union.inputs.clone())?.schema;
    Ok(())
}

fn is_null_output(plan: &LogicalPlan, index: usize) -> bool {
    if plan.schema().field(index).data_type() == &DataType::Null {
        return true;
    }
    match plan {
        LogicalPlan::Projection(projection) => {
            let mut expr = &projection.expr[index];
            loop {
                match expr {
                    Expr::Alias(alias) => expr = &alias.expr,
                    Expr::Cast(cast) => expr = &cast.expr,
                    Expr::Literal(value, _) => return value.is_null(),
                    Expr::Column(column) => {
                        return projection
                            .input
                            .schema()
                            .maybe_index_of_column(column)
                            .is_some_and(|i| is_null_output(&projection.input, i));
                    }
                    _ => return false,
                }
            }
        }
        LogicalPlan::SubqueryAlias(SubqueryAlias { input, .. })
        | LogicalPlan::Sort(Sort { input, .. })
        | LogicalPlan::Limit(Limit { input, .. })
        | LogicalPlan::Filter(Filter { input, .. })
        | LogicalPlan::Repartition(Repartition { input, .. })
        | LogicalPlan::Distinct(Distinct::All(input)) => is_null_output(input, index),
        LogicalPlan::Extension(ext) => ext
            .node
            .as_any()
            .downcast_ref::<MergeScanLogicalPlan>()
            .is_some_and(|scan| is_null_output(scan.input(), index)),
        _ => false,
    }
}

fn concretize_json2_schema(schema: &DFSchemaRef) -> Result<DFSchemaRef> {
    if !schema.fields().iter().any(|f| is_json2_extension_type(f)) {
        return Ok(schema.clone());
    }
    let mut changed = false;
    let fields = schema
        .iter()
        .map(|(qualifier, field)| {
            if !is_json2_extension_type(field) {
                return (qualifier.cloned(), field.clone());
            }
            // A JSON2 output crosses the remote boundary as a complete value.
            let data_type = DataType::Binary;
            if field.data_type() == &data_type {
                return (qualifier.cloned(), field.clone());
            }

            changed = true;

            // Before type hints, JSON2 used the `greptime.json` marker together with
            // `json_structure_settings`. Once concretized to `Binary`, that field no longer
            // matches the legacy JSON2 shape and could be mistaken for JSONB, so upgrade its
            // marker. Do not replace modern markers because that would discard their JSON
            // settings and layout version.
            let legacy = is_legacy_json2_extension_type(field);
            let mut field = field.as_ref().clone().with_data_type(data_type);
            if legacy {
                field = field.with_extension_type(Json2ExtensionType::default());
            }
            (qualifier.cloned(), Arc::new(field))
        })
        .collect();

    if changed {
        let schema = DFSchema::new_with_metadata(fields, schema.metadata().clone())?
            .with_functional_dependencies(schema.functional_dependencies().clone())?;
        Ok(Arc::new(schema))
    } else {
        Ok(schema.clone())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use arrow_schema::extension::{
        EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY, ExtensionType,
    };
    use arrow_schema::{DataType, Field, Fields, Schema};
    use datafusion_common::DFSchema;
    use datafusion_expr::{LogicalPlanBuilder, col};
    use datatypes::extension::json::{JsonExtensionType, is_json2_extension_type};

    use super::*;

    #[test]
    fn test_json_schema_concretize_rule_updates_merge_scan() -> Result<()> {
        let field = Field::new("j", DataType::Struct(Fields::empty()), true).with_metadata(
            HashMap::from([
                (
                    EXTENSION_TYPE_NAME_KEY.to_string(),
                    JsonExtensionType::NAME.to_string(),
                ),
                (
                    EXTENSION_TYPE_METADATA_KEY.to_string(),
                    serde_json::json!({
                        "json_structure_settings": { "Structured": null }
                    })
                    .to_string(),
                ),
            ]),
        );
        let schema = Arc::new(DFSchema::try_from(Schema::new(vec![field]))?);
        let input = LogicalPlan::EmptyRelation(datafusion_expr::logical_plan::EmptyRelation {
            produce_one_row: false,
            schema,
        });
        let merge_scan = MergeScanLogicalPlan::new(input, false).into_logical_plan();
        let plan = LogicalPlanBuilder::from(merge_scan)
            .project(vec![col("j")])?
            .build()?;

        let plan = JsonSchemaConcretizeRule.analyze(plan, &ConfigOptions::default())?;
        let field = plan.schema().field(0);
        assert_eq!(&DataType::Binary, field.data_type());
        assert_eq!(Some(Json2ExtensionType::NAME), field.extension_type_name());
        assert!(is_json2_extension_type(field));
        Ok(())
    }
}
