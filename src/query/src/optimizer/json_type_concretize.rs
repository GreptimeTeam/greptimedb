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

use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::{DataType, Field};
use common_function::scalars::json::json_get::{
    JsonGetWithType, json_object_path, parse_json_get_path,
};
use datafusion::datasource::{DefaultTableSource, provider_as_source};
use datafusion::functions::core::expr_fn::get_field;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, DFSchema, Result, plan_datafusion_err, plan_err};
use datafusion_expr::{Expr, Filter, LogicalPlan, TableScan};
use datafusion_optimizer::{OptimizerConfig, OptimizerRule};
use datatypes::data_type::DataType as _;
use datatypes::extension::json::is_json2_extension_type;
use datatypes::schema::{STRING_DICTIONARY_TYPE, replace_single_json_leaf};
use datatypes::types::json_type::{JsonNativeType, JsonObjectType};
use jsonb::jsonpath::Path;
use store_api::storage::JsonKeyProjection;

use crate::dummy_catalog::DummyTableProvider;
use crate::optimizer::apply_scan_type_hint;

/// Concretize (deduce) the expected JSON type from query.
///
/// For example, we can concretize a JSON type of `{ a: { b: Number } }` from
/// `select j.a.b::Int64`. The JSON type will be later set into the scan request,
/// for converting the JSON arrays.
#[derive(Debug)]
pub(crate) struct JsonTypeConcretizeRule;

impl OptimizerRule for JsonTypeConcretizeRule {
    fn name(&self) -> &str {
        "JsonTypeConcretizeRule"
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let hints = plan
            .schema()
            .iter()
            .filter(|(_, field)| is_json2_extension_type(field))
            .map(|field| (Column::from(field), JsonNativeType::Variant))
            .collect();
        rewrite_json_scans(plan, hints)
    }
}

/// Pass each input only the hints for its output columns. Aliases and unions
/// preserve field positions but can change their names or qualifiers.
fn rewrite_json_scans(
    plan: LogicalPlan,
    mut hints: HashMap<Column, JsonNativeType>,
) -> Result<Transformed<LogicalPlan>> {
    if let LogicalPlan::Projection(projection) = &plan {
        // Translate pass-through columns, including renames, into the input schema.
        let mut output_hints = std::mem::take(&mut hints);
        for (field, expr) in projection.schema.iter().zip(&projection.expr) {
            let Some(column) = projected_column(expr) else {
                collect_expr_hints(expr, &mut hints)?;
                continue;
            };
            let Some(hint) = output_hints.remove(&Column::from(field)) else {
                continue;
            };
            merge_column_hint(&mut hints, column, hint);
        }
    } else {
        plan.apply_expressions(|expr| collect_expr_hints(expr, &mut hints))?;
    }

    if let LogicalPlan::TableScan(scan) = plan {
        return apply_json_type_hint(scan, hints);
    }

    let positional_schema = match &plan {
        LogicalPlan::SubqueryAlias(_) | LogicalPlan::Union(_) => Some(Arc::clone(plan.schema())),
        _ => None,
    };
    plan.map_children(|input| {
        let output = positional_schema.as_ref().unwrap_or_else(|| input.schema());
        let mut input_hints = HashMap::<Column, JsonNativeType>::new();
        for (column, hint) in &hints {
            if let Some(index) = output.maybe_index_of_column(column) {
                let field = input.schema().qualified_field(index);
                if is_json2_extension_type(field.1) {
                    input_hints
                        .entry(Column::from(field))
                        .or_default()
                        .merge(hint);
                }
            }
        }
        rewrite_json_scans(input, input_hints)
    })
}

/// Give each hinted scan its own request, including when a self-join shares a provider.
fn apply_json_type_hint(
    mut scan: TableScan,
    hints: HashMap<Column, JsonNativeType>,
) -> Result<Transformed<LogicalPlan>> {
    let schema = scan.source.schema();
    let mut json_types = HashMap::<String, JsonNativeType>::new();
    for (column, hint) in hints {
        if schema
            .field_with_name(&column.name)
            .is_ok_and(is_json2_extension_type)
        {
            json_types.entry(column.name).or_default().merge(&hint);
        }
    }
    if json_types.is_empty() {
        return Ok(Transformed::no(LogicalPlan::TableScan(scan)));
    }

    let changed = apply_scan_type_hint(&mut scan, |p| p.with_json_type_hint(json_types))?;
    Ok(Transformed::new_transformed(
        LogicalPlan::TableScan(scan),
        changed,
    ))
}

fn collect_expr_hints(
    expr: &Expr,
    hints: &mut HashMap<Column, JsonNativeType>,
) -> Result<TreeNodeRecursion> {
    expr.apply(|expr| {
        if let Some((column, json_type)) = deduce_json_type(expr)? {
            // Skip the document (otherwise it gets a whole-column hint), but
            // still visit variables and silent flags, even when they reuse it.
            if matches!(json_type, JsonNativeType::ProjectedVariant(_))
                && let Expr::ScalarFunction(f) = expr
            {
                for arg in f.args.iter().skip(2) {
                    collect_expr_hints(arg, hints)?;
                }
            }
            merge_column_hint(hints, column, json_type);
            Ok(TreeNodeRecursion::Jump)
        } else {
            Ok(TreeNodeRecursion::Continue)
        }
    })?;
    Ok(TreeNodeRecursion::Continue)
}

fn merge_column_hint(
    hints: &mut HashMap<Column, JsonNativeType>,
    column: &Column,
    hint: JsonNativeType,
) {
    if let Some(existing) = hints.get_mut(column) {
        existing.merge(&hint);
    } else {
        hints.insert(column.clone(), hint);
    }
}

fn projected_column(expr: &Expr) -> Option<&Column> {
    match expr {
        Expr::Column(column) => Some(column),
        Expr::Alias(alias) => projected_column(&alias.expr),
        _ => None,
    }
}

/// Preserve the projected object shape while changing only the string leaf.
pub(super) fn json_dictionary_hint(expr: &Expr) -> Result<Option<(&Column, DataType)>> {
    let Some((root, hint @ JsonNativeType::Object(_))) = deduce_json_type(expr)? else {
        return Ok(None);
    };
    Ok(replace_single_json_leaf(
        &hint.as_arrow_type(),
        &DataType::Utf8View,
        &STRING_DICTIONARY_TYPE,
    )
    .map(|ty| (root, ty)))
}

fn deduce_json_type(expr: &Expr) -> Result<Option<(&Column, JsonNativeType)>> {
    let f = match expr {
        Expr::ScalarFunction(f) if f.name().eq_ignore_ascii_case(JsonGetWithType::NAME) => f,
        Expr::ScalarFunction(f) => {
            use common_function::scalars::json::projected_json_path_members;

            if let [doc, path, ..] = f.args.as_slice()
                && let Some(column) = projected_column(doc)
                && let Some(path) = path.as_literal().and_then(|v| v.try_as_str()).flatten()
                && let Some(keys) = projected_json_path_members(f.name(), f.args.len(), path)
            {
                return Ok(Some((column, JsonNativeType::ProjectedVariant(keys))));
            }
            return Ok(None);
        }
        Expr::Column(c) => return Ok(Some((c, JsonNativeType::Variant))),
        _ => return Ok(None),
    };

    // DataFusion replaces a SELECT-list UNNEST inside json_get with an aliased
    // column. Follow the alias just as for a pass-through projection.
    let Some(column) = f.args.first().and_then(projected_column) else {
        // Pushing a projection into a UNION's NULL branch leaves no column to hint.
        if f.args
            .first()
            .and_then(Expr::as_literal)
            .is_some_and(|value| value.is_null())
        {
            return Ok(None);
        }
        return plan_err!(
            "First argument of {} is expected to be a column expr, actual: {:?}",
            JsonGetWithType::NAME,
            f.args.first()
        );
    };

    let Some(path) = json_get_path(f) else {
        return plan_err!(
            "Second argument of {} is expected to be a string literal, actual: {:?}",
            JsonGetWithType::NAME,
            f.args.get(1)
        );
    };

    let json_path = parse_json_get_path(path)
        .map_err(|e| plan_datafusion_err!("Invalid JSONPath {path:?}: {e}"))?;

    if json_path
        .paths
        .iter()
        .all(|segment| matches!(segment, Path::Root))
    {
        // A JSON-consuming parent can request the entire root as JSONB.
        let target = match f.args.get(2).and_then(Expr::as_literal) {
            Some(value) if value.data_type() == DataType::Binary => JsonNativeType::Variant,
            _ => JsonNativeType::String,
        };
        return Ok(Some((column, target)));
    }

    let with_type = f
        .args
        .get(2)
        .and_then(|expr| expr.as_literal())
        .map(|x| x.data_type())
        .map(|with_type| {
            JsonNativeType::try_from(&with_type).map_err(|e| plan_datafusion_err!("{e:?}"))
        })
        .transpose()?
        .unwrap_or(JsonNativeType::String);

    let mut root = with_type;
    for segment in json_path.paths.into_iter().rev() {
        let name = match segment {
            Path::Root => continue,
            Path::DotField(name) | Path::ColonField(name) | Path::ObjectField(name) => name,
            // A full JSONPath expression can select arrays or use filters/wildcards.
            // Keep the entire value when an object projection cannot represent it.
            _ => return Ok(Some((column, JsonNativeType::Variant))),
        };
        let mut object = JsonObjectType::new();
        object.insert(name.into_owned(), root);
        root = JsonNativeType::Object(object);
    }

    Ok(Some((column, root)))
}

/// Returns the literal JSON path argument of a `json_get` call.
fn json_get_path(function: &datafusion_expr::expr::ScalarFunction) -> Option<&str> {
    function
        .args
        .get(1)
        .and_then(|expr| expr.as_literal())
        .and_then(|value| value.try_as_str())
        .flatten()
}

/// Lower only a region-local projection or aggregate directly over a scan.
/// The temporary struct cannot escape into a join, union or MergeScan. Keep the
/// original call on the fallback arm, including its evaluation limit and errors.
pub(crate) fn project_json_array_result(plan: &LogicalPlan) -> Result<Option<LogicalPlan>> {
    use common_function::scalars::json::{JSON_PATH_QUERY, JSON_PATH_QUERY_TZ};
    use datatypes::types::json_type::{JsonArrayProjection, json_array_result_type};

    let input = match plan {
        LogicalPlan::Projection(p) => &p.input,
        LogicalPlan::Aggregate(a) => &a.input,
        _ => return Ok(None),
    };
    let LogicalPlan::TableScan(scan) = input.as_ref() else {
        return Ok(None);
    };
    if !scan.filters.is_empty() {
        return Ok(None);
    }
    let Some(provider) = scan
        .source
        .downcast_ref::<DefaultTableSource>()
        .and_then(|source| source.table_provider.downcast_ref::<DummyTableProvider>())
    else {
        return Ok(None);
    };
    let schema = &scan.projected_schema;
    for (index, (qualifier, field)) in schema.iter().enumerate() {
        if !is_json2_extension_type(field) {
            continue;
        }
        let hint = provider.json_type_hint(field.name())?;
        let Some(hint @ JsonNativeType::ProjectedVariant(projection)) = hint.as_ref() else {
            continue;
        };
        let Some(JsonArrayProjection::Field(name)) = projection.array.as_deref() else {
            continue;
        };
        let column = Column::from((qualifier, field));
        let mut rows = None;
        let mut compatible = true;
        let rewritten = plan
            .clone()
            .map_expressions(|expr| {
                let original = expr.name_for_alias()?;
                let rewritten = expr.transform_down(|expr| {
                    if let Expr::ScalarFunction(f) = &expr
                        && f.args.len() == 2
                        && matches!(
                            f.name(),
                            JSON_PATH_QUERY
                                | JSON_PATH_QUERY_TZ
                                | "json_path_query_array"
                                | "json_path_query_array_tz"
                        )
                        && let Some((root, ty)) = deduce_json_type(&expr)?
                        && root == &column
                        && &ty == hint
                    {
                        let expand = matches!(f.name(), JSON_PATH_QUERY | JSON_PATH_QUERY_TZ);
                        compatible &= rows.replace(expand).is_none_or(|old| old == expand);
                        let mut fallback = f.clone();
                        let doc = Expr::Column(column.clone());
                        fallback.args[0] = get_field(doc.clone(), "document");
                        let result = get_field(doc, "result");
                        let case = datafusion_expr::when(result.clone().is_not_null(), result)
                            .otherwise(Expr::ScalarFunction(fallback))?;
                        return Ok(Transformed::new(case, true, TreeNodeRecursion::Jump));
                    }
                    if matches!(&expr, Expr::Column(c) if c.name == column.name) {
                        compatible = false;
                    }
                    Ok(Transformed::no(expr))
                })?;
                rewritten.map_data(|expr| expr.alias_if_changed(original))
            })?
            .data;
        let Some(rows) = rows.filter(|_| compatible) else {
            continue;
        };
        let mut projection = projection.clone();
        projection.array = Some(Box::new(JsonArrayProjection::DirectField {
            field: name.clone(),
            rows,
        }));
        let Some(provider) = provider.for_json_array_result(
            column.name.clone(),
            JsonNativeType::ProjectedVariant(projection),
        )?
        else {
            return Ok(None);
        };
        let mut scan = scan.clone();
        scan.source = provider_as_source(Arc::new(provider));
        let mut fields = schema
            .iter()
            .map(|(q, f)| (q.cloned(), Arc::clone(f)))
            .collect::<Vec<_>>();
        fields[index].1 = Arc::new(Field::new(
            &column.name,
            json_array_result_type(rows).as_arrow_type(),
            field.is_nullable(),
        ));
        scan.projected_schema = Arc::new(DFSchema::new_with_metadata(
            fields,
            schema.metadata().clone(),
        )?);
        return rewritten
            .map_children(|_| Ok(Transformed::yes(LogicalPlan::TableScan(scan.clone()))))
            .map(|p| Some(p.data));
    }
    Ok(None)
}

/// Lower a region-local projection after logical optimization. The scan filters
/// still refer to the stored JSON2 column. Only the residual filter and output
/// projection see the internal struct, which must never cross MergeScan.
pub(crate) fn project_json_keys(plan: &LogicalPlan) -> Result<Option<LogicalPlan>> {
    let LogicalPlan::Projection(output) = plan else {
        return Ok(None);
    };
    let [expr] = output.expr.as_slice() else {
        return Ok(None);
    };
    let Some((column, path)) = object_keys_target(expr)? else {
        return Ok(None);
    };
    let (input, predicate) = match output.input.as_ref() {
        LogicalPlan::Filter(filter) => (filter.input.as_ref(), Some(&filter.predicate)),
        input => (input, None),
    };
    let LogicalPlan::TableScan(scan) = input else {
        return Ok(None);
    };
    let Some(source) = scan.source.downcast_ref::<DefaultTableSource>() else {
        return Ok(None);
    };
    let Some(provider) = source.table_provider.downcast_ref::<DummyTableProvider>() else {
        return Ok(None);
    };
    let schema = &scan.projected_schema;
    let Some(index) = schema.maybe_index_of_column(column) else {
        return Ok(None);
    };
    if !is_json2_extension_type(schema.field(index)) {
        return Ok(None);
    }

    let mut projection = JsonKeyProjection {
        path,
        ..Default::default()
    };
    // Mito only accepts exact filters on tags and timestamps. Every JSON2
    // predicate is therefore present in the residual, even after pushdown.
    let residual = if let Some(filter) = predicate {
        let Some(expr) = project_key_filter(filter, column, &mut projection)? else {
            return Ok(None);
        };
        Some(expr)
    } else {
        None
    };

    let ty = projection.output_type().as_arrow_type();
    let Some(provider) = provider.for_json_keys(column.name.clone(), projection)? else {
        return Ok(None);
    };
    let mut scan = scan.clone();
    scan.source = provider_as_source(Arc::new(provider));
    let mut fields = schema
        .iter()
        .map(|(q, f)| (q.cloned(), Arc::clone(f)))
        .collect::<Vec<_>>();
    fields[index].1 = Arc::new(Field::new(
        &column.name,
        ty,
        schema.field(index).is_nullable(),
    ));
    scan.projected_schema = Arc::new(DFSchema::new_with_metadata(
        fields,
        schema.metadata().clone(),
    )?);
    let mut input = LogicalPlan::TableScan(scan);
    if let Some(predicate) = residual {
        input = LogicalPlan::Filter(Filter::try_new(predicate, Arc::new(input))?);
    }
    let mut output = output.clone();
    output.input = Arc::new(input);
    output.expr =
        vec![get_field(Expr::Column(column.clone()), "keys").alias(output.schema.field(0).name())];
    Ok(Some(LogicalPlan::Projection(output)))
}

fn object_keys_target(expr: &Expr) -> Result<Option<(&Column, Vec<String>)>> {
    if let Expr::Alias(alias) = expr {
        return object_keys_target(&alias.expr);
    }
    let Expr::ScalarFunction(keys) = expr else {
        return Ok(None);
    };
    if keys.name() != "json_object_keys" {
        return Ok(None);
    }
    match keys.args.as_slice() {
        [Expr::Column(column)] => Ok(Some((column, Vec::new()))),
        [Expr::ScalarFunction(get)] if get.name() == JsonGetWithType::NAME => {
            if let [Expr::Column(column), _, hint] = get.args.as_slice()
                && hint
                    .as_literal()
                    .is_some_and(|v| v.data_type() == DataType::Binary)
                && let Some(path) = json_get_path(get)
            {
                return Ok(json_object_path(path)?.map(|path| (column, path)));
            }
            Ok(None)
        }
        _ => Ok(None),
    }
}

/// Stop at a successful extraction so its column is not counted as a raw
/// use. Any remaining use of this root requires the original JSON value.
fn project_key_filter(
    filter: &Expr,
    column: &Column,
    projection: &mut JsonKeyProjection,
) -> Result<Option<Expr>> {
    let rewritten = filter.clone().transform_down(|expr| {
        if let Expr::ScalarFunction(get) = &expr
            && get.name() == JsonGetWithType::NAME
            && let [Expr::Column(root), _, hint @ ..] = get.args.as_slice()
            && root.name == column.name
            && is_string_hint(hint)
            && let Some(path) = json_get_path(get)
            && let Some(names) = json_object_path(path)?
            && let [name] = names.as_slice()
        {
            projection.strings.insert(name.clone());
            let paths = get_field(Expr::Column(column.clone()), "paths");
            return Ok(Transformed::new(
                get_field(paths, name.as_str()),
                true,
                TreeNodeRecursion::Jump,
            ));
        }
        if matches!(&expr, Expr::Column(c) if c.name == column.name) {
            return Ok(Transformed::new(expr, false, TreeNodeRecursion::Stop));
        }
        Ok(Transformed::no(expr))
    })?;
    Ok((rewritten.tnr != TreeNodeRecursion::Stop).then_some(rewritten.data))
}

fn is_string_hint(hint: &[Expr]) -> bool {
    match hint {
        [] => true,
        [ty] => ty.as_literal().is_some_and(|v| {
            matches!(
                v.data_type(),
                DataType::Utf8View | DataType::Utf8 | DataType::LargeUtf8
            )
        }),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use api::v1::SemanticType;
    use arrow_schema::DataType;
    use common_catalog::consts::MITO_ENGINE;
    use common_function::function_registry::FUNCTION_REGISTRY;
    use datafusion::functions_aggregate::expr_fn::count;
    use datafusion_common::{Column, ScalarValue};
    use datafusion_expr::expr::ScalarFunction;
    use datafusion_expr::{LogicalPlanBuilder, col, lit};
    use datafusion_optimizer::OptimizerContext;
    use datatypes::extension::json::{Json2ExtensionType, JsonMetadata};
    use datatypes::json::JsonSettings;
    use datatypes::schema::ColumnSchema;
    use store_api::metadata::{ColumnMetadata, RegionMetadataBuilder};
    use store_api::storage::{ConcreteDataType, RegionId};

    use super::*;
    use crate::optimizer::test_util::{MetaRegionEngine, mock_table_provider};

    fn json_get_expr(base: Expr, path: Expr, with_type: Option<DataType>) -> Result<Expr> {
        let json_get = JsonGetWithType::udf();
        let mut args = vec![base, path];
        if let Some(with_type) = with_type {
            let with_type = ScalarValue::try_new_null(&with_type)?;
            args.push(Expr::Literal(with_type, None));
        }
        Ok(Expr::ScalarFunction(ScalarFunction::new_udf(
            json_get, args,
        )))
    }

    fn path_expr(path: &str) -> Expr {
        Expr::Literal(ScalarValue::Utf8(Some(path.to_string())), None)
    }

    fn build_plan(exprs: Vec<Expr>) -> Result<(Arc<DummyTableProvider>, LogicalPlan)> {
        let provider = Arc::new(mock_table_provider(RegionId::new(1024, 1)));
        let plan = LogicalPlanBuilder::scan("t", provider_as_source(provider.clone()), None)?
            .project(exprs)?
            .build()?;
        Ok((provider, plan))
    }

    fn build_json2_scan() -> Result<(Arc<DummyTableProvider>, LogicalPlanBuilder)> {
        build_json2_scan_with_settings(JsonSettings::default())
    }

    fn build_json2_scan_with_settings(
        settings: JsonSettings,
    ) -> Result<(Arc<DummyTableProvider>, LogicalPlanBuilder)> {
        let region_id = RegionId::new(1024, 2);
        let mut builder = RegionMetadataBuilder::new(region_id);
        let mut json_column = ColumnSchema::new(
            "j",
            ConcreteDataType::json2(JsonNativeType::Object(JsonObjectType::new())),
            true,
        );
        json_column.with_extension_type(&Json2ExtensionType::new(Arc::new(JsonMetadata::new(
            settings,
        ))));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: json_column,
                semantic_type: SemanticType::Field,
                column_id: 1,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 2,
            });
        let metadata = Arc::new(builder.build().unwrap());
        let engine = Arc::new(MetaRegionEngine::with_name_and_metadata(
            MITO_ENGINE,
            metadata.clone(),
        ));
        let provider = Arc::new(DummyTableProvider::new(region_id, engine, metadata));
        let plan = LogicalPlanBuilder::scan("t", provider_as_source(provider.clone()), None)?;
        Ok((provider, plan))
    }

    fn build_json2_plan(exprs: Vec<Expr>) -> Result<(Arc<DummyTableProvider>, LogicalPlan)> {
        let (provider, plan) = build_json2_scan()?;
        let plan = plan.project(exprs)?.build()?;
        Ok((provider, plan))
    }

    fn keys_expr(arg: Expr) -> Result<Expr> {
        let keys = FUNCTION_REGISTRY
            .get_function("json_object_keys")
            .ok_or_else(|| plan_datafusion_err!("missing json_object_keys"))?
            .provide(Default::default());
        Ok(keys.call(vec![arg]))
    }

    #[test]
    fn test_array_result_region_projection() -> Result<()> {
        use datatypes::types::json_type::json_array_result_type;

        let call = |name: &str, path: &str| {
            FUNCTION_REGISTRY
                .get_function(name)
                .unwrap()
                .provide(Default::default())
                .call(vec![col("j"), lit(path)])
        };
        let array = call("json_path_query_array", "$.a[*].n");
        let rows = call("json_path_query", "$.a[*].n");
        let optimize = |plan| {
            JsonTypeConcretizeRule
                .rewrite(plan, &OptimizerContext::default())
                .map(|r| r.data)
        };
        for (expr, expand) in [(array.clone(), false), (rows.clone(), true)] {
            let (provider, plan) = build_json2_plan(vec![col("ts"), expr.alias("items")])?;
            let plan = optimize(plan)?;
            let lowered = project_json_array_result(&plan)?.unwrap();
            assert_eq!(plan.schema(), lowered.schema());
            let LogicalPlan::Projection(p) = &lowered else {
                unreachable!()
            };
            assert_eq!(
                p.input
                    .schema()
                    .field_with_unqualified_name("j")?
                    .data_type(),
                &json_array_result_type(expand).as_arrow_type()
            );
            assert!(p.expr[1].to_string().contains("CASE WHEN"));
            assert!(provider.scan_request().json_type_hint.is_empty());
            assert!(project_json_array_result(&lowered)?.is_none());
        }
        let (_, scan) = build_json2_scan()?;
        let plan = optimize(
            scan.aggregate(Vec::<Expr>::new(), [count(array.clone())])?
                .build()?,
        )?;
        assert_eq!(
            plan.schema(),
            project_json_array_result(&plan)?.unwrap().schema()
        );
        for exprs in [
            vec![array.clone(), rows],
            vec![array.clone(), col("j")],
            vec![array, call("json_path_query_array", "$.a[*].other")],
            vec![call("json_path_query_array", "strict $.a[*].n")],
        ] {
            let (_, plan) = build_json2_plan(exprs)?;
            assert!(project_json_array_result(&optimize(plan)?)?.is_none());
        }
        Ok(())
    }

    #[test]
    fn test_json_keys_region_projection() -> Result<()> {
        let (provider, scan) = build_json2_scan()?;
        let nested = json_get_expr(col("j"), path_expr(r#"$.a."b.c""#), Some(DataType::Binary))?;
        let tenant = json_get_expr(
            col("j"),
            path_expr(r#"$."tenant.id""#),
            Some(DataType::Utf8View),
        )?;
        let plan = scan
            .filter(tenant.eq(lit("a")))?
            .project([keys_expr(nested)?.alias("k")])?
            .build()?;
        let plan = JsonTypeConcretizeRule
            .rewrite(plan, &OptimizerContext::default())?
            .data;
        let lowered = project_json_keys(&plan)?
            .ok_or_else(|| plan_datafusion_err!("expected key projection"))?;
        assert_eq!(plan.schema(), lowered.schema());
        assert!(provider.scan_request().json_key_projections.is_empty());
        let LogicalPlan::Projection(output) = lowered else {
            return plan_err!("missing projection");
        };
        let LogicalPlan::Filter(filter) = output.input.as_ref() else {
            return plan_err!("missing filter");
        };
        assert!(!filter.predicate.to_string().contains("json_get"));
        let LogicalPlan::TableScan(scan) = filter.input.as_ref() else {
            return plan_err!("missing scan");
        };
        let request = scan
            .source
            .downcast_ref::<DefaultTableSource>()
            .and_then(|s| s.table_provider.downcast_ref::<DummyTableProvider>())
            .ok_or_else(|| plan_datafusion_err!("missing provider"))?
            .scan_request();
        assert!(request.json_type_hint.is_empty());
        assert_eq!(
            request.json_key_projections["j"],
            JsonKeyProjection {
                path: vec!["a".into(), "b.c".into()],
                strings: ["tenant.id".into()].into(),
            }
        );
        Ok(())
    }

    #[test]
    fn test_json_keys_fallback() -> Result<()> {
        let keys = keys_expr(col("j"))?;
        let (_, plan) = build_json2_plan(vec![keys.clone()])?;
        assert!(project_json_keys(&plan)?.is_some());
        let (_, plan) = build_json2_plan(vec![keys.clone(), col("j")])?;
        assert!(project_json_keys(&plan)?.is_none());
        let array = json_get_expr(col("j"), path_expr("$.items[0]"), Some(DataType::Binary))?;
        let (_, plan) = build_json2_plan(vec![keys_expr(array)?])?;
        assert!(project_json_keys(&plan)?.is_none());
        for (path, ty) in [("$.a.b", DataType::Utf8View), ("$.a", DataType::Int64)] {
            let (_, scan) = build_json2_scan()?;
            let predicate = json_get_expr(col("j"), path_expr(path), Some(ty))?.is_not_null();
            let plan = scan.filter(predicate)?.project([keys.clone()])?.build()?;
            assert!(project_json_keys(&plan)?.is_none());
        }
        Ok(())
    }

    fn scan_hints(plan: LogicalPlan) -> Result<Vec<HashMap<String, JsonNativeType>>> {
        let rewritten = JsonTypeConcretizeRule.rewrite(plan, &OptimizerContext::default())?;
        let mut hints = Vec::new();
        rewritten.data.apply(|node| {
            if let LogicalPlan::TableScan(scan) = node
                && let Some(source) = scan.source.downcast_ref::<DefaultTableSource>()
                && let Some(provider) = source.table_provider.downcast_ref::<DummyTableProvider>()
            {
                hints.push(provider.scan_request().json_type_hint);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(hints)
    }

    #[test]
    fn test_json_hint_preserves_physical_hint_and_is_idempotent() -> Result<()> {
        let (provider, scan) = build_json2_scan()?;
        let LogicalPlan::TableScan(mut scan) = scan.build()? else {
            return plan_err!("expected a table scan");
        };
        let expr = json_get_expr(col("j"), path_expr("kind"), None)?;
        let (_, ty) = json_dictionary_hint(&expr)?
            .ok_or_else(|| plan_datafusion_err!("expected a dictionary hint"))?;
        let hint = |scan: &mut TableScan| {
            apply_scan_type_hint(scan, |p| p.with_physical_type_hint("j".into(), ty.clone()))
        };
        assert!(hint(&mut scan)?);
        assert!(!hint(&mut scan)?);

        let plan = LogicalPlanBuilder::from(LogicalPlan::TableScan(scan))
            .project(vec![expr])?
            .build()?;
        let ctx = OptimizerContext::default();
        let first = JsonTypeConcretizeRule.rewrite(plan, &ctx)?;
        assert!(first.transformed);
        let second = JsonTypeConcretizeRule.rewrite(first.data, &ctx)?;
        assert!(!second.transformed);
        let LogicalPlan::TableScan(scan) = second.data.inputs()[0] else {
            return plan_err!("expected a table scan under projection");
        };
        let request = scan
            .source
            .downcast_ref::<DefaultTableSource>()
            .and_then(|s| s.table_provider.downcast_ref::<DummyTableProvider>())
            .ok_or_else(|| plan_datafusion_err!("expected a dummy provider"))?
            .scan_request();
        assert_eq!(request.physical_type_hints.get("j"), Some(&ty));
        assert!(request.json_type_hint.contains_key("j"));
        assert!(provider.scan_request().physical_type_hints.is_empty());
        Ok(())
    }

    #[test]
    fn test_self_join_scan_hints() -> Result<()> {
        let (provider, scan) = build_json2_scan()?;
        let left = scan.build()?;
        let right = LogicalPlanBuilder::from(left.clone()).alias("r")?.build()?;
        let join = LogicalPlanBuilder::from(left)
            .alias("l")?
            .cross_join(right)?;
        let left_path = json_get_expr(col("l.j"), path_expr("a"), Some(DataType::Int64))?;
        let right_path = json_get_expr(col("r.j"), path_expr("a"), None)?;
        let expected = |ty| {
            HashMap::from([(
                "j".to_string(),
                JsonNativeType::Object(JsonObjectType::from([("a".to_string(), ty)])),
            )])
        };
        let one_side = join.clone().project(vec![left_path.clone()])?.build()?;
        assert_eq!(
            scan_hints(one_side)?,
            vec![expected(JsonNativeType::i64()), HashMap::new()]
        );
        let both = join
            .project(vec![left_path.alias("x"), right_path.alias("y")])?
            .build()?;
        assert_eq!(
            scan_hints(both)?,
            vec![
                expected(JsonNativeType::i64()),
                expected(JsonNativeType::String)
            ]
        );
        assert!(provider.scan_request().json_type_hint.is_empty());
        Ok(())
    }

    #[test]
    fn test_union_scan_hints_follow_renamed_columns() -> Result<()> {
        let (_, scan) = build_json2_scan()?;
        let left = scan.clone().project(vec![col("j").alias("payload")])?;
        let right = scan.project(vec![col("j").alias("other")])?.build()?;
        let expr = json_get_expr(col("payload"), path_expr("x"), Some(DataType::Int64))?;
        let plan = left.union(right)?.project(vec![expr])?.build()?;
        let hint = HashMap::from([(
            "j".to_string(),
            JsonNativeType::Object(JsonObjectType::from([(
                "x".to_string(),
                JsonNativeType::i64(),
            )])),
        )]);
        assert_eq!(scan_hints(plan)?, vec![hint.clone(), hint]);
        Ok(())
    }

    #[test]
    fn test_json_type_concretize_rule_rewrite() -> Result<()> {
        let exprs = vec![
            json_get_expr(col("j"), path_expr("a.b"), Some(DataType::Int64))?.alias("ab"),
            json_get_expr(col("j"), path_expr("a.c"), None)?.alias("ac"),
            json_get_expr(col("j"), path_expr("d"), Some(DataType::Boolean))?.alias("d"),
        ];
        let (_, plan) = build_json2_plan(exprs)?;

        let hints = scan_hints(plan)?;

        let expected = JsonNativeType::Object(JsonObjectType::from([
            (
                "a".to_string(),
                JsonNativeType::Object(JsonObjectType::from([
                    ("b".to_string(), JsonNativeType::i64()),
                    ("c".to_string(), JsonNativeType::String),
                ])),
            ),
            ("d".to_string(), JsonNativeType::Bool),
        ]));

        assert_eq!(1, hints[0].len());
        assert_eq!(Some(&expected), hints[0].get("j"));
        Ok(())
    }

    #[test]
    fn test_deduce_json_type_object_paths() -> Result<()> {
        for paths in [
            ["a.b", r#"$."a"."b""#, r#"["a"]["b"]"#],
            [r#"$."a.b"."c.d""#, r#"["a.b"]["c.d"]"#, r#"$."a.b"["c.d"]"#],
        ] {
            let make_expr = |path| json_get_expr(col("j"), path_expr(path), Some(DataType::Int64));
            let first = make_expr(paths[0])?;
            let expected = deduce_json_type(&first)?;
            assert!(matches!(expected, Some((_, JsonNativeType::Object(_)))));
            for path in &paths[1..] {
                assert_eq!(deduce_json_type(&make_expr(path)?)?, expected);
            }
        }
        Ok(())
    }

    #[test]
    fn test_sql_json_member_hints() -> Result<()> {
        let query = |name: &str, path: Expr| {
            let func = common_function::function_registry::FUNCTION_REGISTRY
                .get_function(name)
                .unwrap()
                .provide(Default::default());
            Expr::ScalarFunction(ScalarFunction::new_udf(
                Arc::new(func),
                vec![col("j"), path],
            ))
        };
        let hint = |exprs| -> Result<JsonNativeType> {
            let (_, plan) = build_json2_plan(exprs)?;
            Ok(scan_hints(plan)?[0]["j"].clone())
        };
        let projected = |keys: &[&str]| {
            JsonNativeType::projected_variant(keys.iter().map(|k| k.to_string()).collect())
        };
        let first = query("json_path_query_first", path_expr("$.a[0].b"));
        let rows = query("json_path_query", path_expr("$.a[*]"));
        assert_eq!(hint(vec![first.clone(), rows])?, projected(&["a"]));
        assert_eq!(
            hint(vec![query(
                "json_path_query_array",
                path_expr(r#"strict $."a.b".x"#)
            )])?,
            projected(&["a.b"])
        );
        for path in [
            "$.a[$.b]",
            "$.a ? (@ > $.b)",
            "$.a == $.b",
            "$.a[$.b to $.b + 1]",
            "$.a ? (exists(@.c ? (@ > $.b)))",
        ] {
            assert_eq!(
                hint(vec![query("json_path_query_array", path_expr(path))])?,
                projected(&["a", "b"]),
                "{path}"
            );
        }
        for path in [
            "$",
            "$.*",
            "$.**.x",
            "$.a[$.*]",
            "$.a ? (@ > $)",
            "$.a == $.**.x",
            "$.a[",
        ] {
            assert_eq!(
                hint(vec![query("json_path_query_array", path_expr(path))])?,
                JsonNativeType::Variant,
                "{path}"
            );
        }
        use common_function::scalars::json::JsonPathCheck;
        let probe = |path| JsonPathCheck::Exists.operator(col("j"), path_expr(path));
        let path = "$.a[*] ? (@.n == 7)";
        let JsonNativeType::ProjectedVariant(projection) = hint(vec![probe(path)])? else {
            panic!("expected projected JSON2 input");
        };
        use datatypes::types::json_type::JsonArrayProjection;
        assert_eq!(
            projection.array.as_deref(),
            Some(&JsonArrayProjection::Probe {
                field: "n".into(),
                value: 7
            })
        );
        let extract = |p| query("json_path_query_array", path_expr(p));
        let names = extract("$.a[*].n");
        let JsonNativeType::ProjectedVariant(projection) = hint(vec![
            names.clone(),
            query("json_path_query", path_expr("$.a[*].n")),
        ])?
        else {
            panic!("expected shared array member projection");
        };
        assert_eq!(
            projection.array.as_deref(),
            Some(&JsonArrayProjection::Field("n".into()))
        );
        for other in [
            probe(path),
            extract("$.a[*].z"),
            extract("strict $.a[*].n"),
            extract("$.a[*].n.x"),
            extract("$.a[*]"),
            first.clone(),
        ] {
            assert_eq!(hint(vec![names.clone(), other.clone()])?, projected(&["a"]));
            assert_eq!(hint(vec![other, names.clone()])?, projected(&["a"]));
        }
        for other in [
            probe("$.a[*] ? (@.n == 8)"),
            probe("strict $.a[*] ? (@.n == 7)"),
            query("json_path_query_array", path_expr(path)),
            first.clone(),
            json_get_expr(col("j"), path_expr("a"), None)?,
        ] {
            assert_eq!(hint(vec![probe(path), other.clone()])?, projected(&["a"]));
            assert_eq!(hint(vec![other, probe(path)])?, projected(&["a"]));
        }
        let check = JsonPathCheck::Match.operator(col("j"), path_expr("$.c == 1 && $.b == 2"));
        assert_eq!(
            hint(vec![first.clone(), check])?,
            projected(&["a", "b", "c"])
        );
        assert_eq!(
            hint(vec![query("json_path_exists_tz", path_expr("$.a"))])?,
            projected(&["a"])
        );
        let mut vars =
            JsonPathCheck::Exists.operator(col("j"), path_expr("$.a ? (@ > $threshold)"));
        if let Expr::ScalarFunction(f) = &mut vars {
            f.args[2] = col("j");
        }
        let get = json_get_expr(col("j"), path_expr("b.c"), None)?;
        for exprs in [vec![get.clone(), first.clone()], vec![first.clone(), get]] {
            assert_eq!(hint(exprs)?, projected(&["a", "b"]));
        }
        for other in [
            col("j"),
            vars,
            json_get_expr(col("j"), path_expr("$"), None)?,
            json_get_expr(col("j"), path_expr("$.b[*]"), None)?,
        ] {
            assert_eq!(hint(vec![first.clone(), other])?, JsonNativeType::Variant);
        }
        // Legacy overloads take binary inputs, not the mock scan's unresolved
        // struct. Check hint collection without coercing their arguments.
        for name in ["json_path_match", "json_path_exists"] {
            let mut hints = HashMap::new();
            collect_expr_hints(&query(name, path_expr("$.a")), &mut hints)?;
            assert_eq!(hints[&Column::from_name("j")], JsonNativeType::Variant);
        }
        Ok(())
    }

    #[test]
    fn test_deduce_json_type_aliased_column() -> Result<()> {
        let expr = json_get_expr(col("item").alias("expanded"), path_expr("$.name"), None)?;
        let plain = json_get_expr(col("item"), path_expr("$.name"), None)?;
        assert_eq!(deduce_json_type(&expr)?, deduce_json_type(&plain)?);
        Ok(())
    }

    #[test]
    fn test_deduce_json_type_invalid_path() -> Result<()> {
        let expr = json_get_expr(col("j"), path_expr("$.a["), Some(DataType::Int64))?;
        let err = deduce_json_type(&expr).unwrap_err();
        assert!(err.to_string().contains("Invalid JSONPath"), "{err}");
        Ok(())
    }

    #[test]
    fn test_deduce_json_type_with_list_index() -> Result<()> {
        for path in [
            "l[0]",
            "$.l[0]",
            "$.l[*]",
            "$.o.*",
            "$.l[0 to 2]",
            "$.l ? (@.a == 1)",
        ] {
            let expr = json_get_expr(col("j"), path_expr(path), Some(DataType::Int64))?;
            assert_eq!(
                Some((&Column::new_unqualified("j"), JsonNativeType::Variant)),
                deduce_json_type(&expr)?,
                "{path}"
            );
        }
        Ok(())
    }

    #[test]
    fn test_json_type_concretize_rule_conflict_to_variant() -> Result<()> {
        let exprs = vec![
            json_get_expr(col("j"), path_expr("a"), Some(DataType::Int64))?.alias("a_num"),
            json_get_expr(col("j"), path_expr("a.b"), Some(DataType::Boolean))?.alias("a_obj"),
        ];
        let (_, plan) = build_json2_plan(exprs)?;

        let hints = scan_hints(plan)?;

        let expected = JsonNativeType::Object(JsonObjectType::from([(
            "a".to_string(),
            JsonNativeType::Variant,
        )]));
        assert_eq!(Some(&expected), hints[0].get("j"));
        Ok(())
    }

    #[test]
    fn test_json_type_concretize_rule_ignores_non_json2_columns() -> Result<()> {
        let exprs =
            vec![json_get_expr(col("k0"), path_expr("a.b"), Some(DataType::Int64))?.alias("ab")];
        let (provider, plan) = build_plan(exprs)?;

        assert!(
            !JsonTypeConcretizeRule
                .rewrite(plan, &OptimizerContext::default())?
                .transformed
        );
        assert!(provider.scan_request().json_type_hint.is_empty());
        Ok(())
    }

    #[test]
    fn test_json_type_concretize_rule_no_json_get() -> Result<()> {
        let (provider, plan) = build_plan(vec![col("k0"), col("v0")])?;

        assert!(
            !JsonTypeConcretizeRule
                .rewrite(plan, &OptimizerContext::default())?
                .transformed
        );
        assert!(provider.scan_request().json_type_hint.is_empty());
        Ok(())
    }

    #[test]
    fn test_allow_json2_path_use_in_intermediate_plan() -> Result<()> {
        let json_get = json_get_expr(col("j"), path_expr("a"), Some(DataType::Int64))?;
        let (_, plan) = build_json2_scan()?;
        let plan = plan
            .aggregate(vec![json_get], Vec::<Expr>::new())?
            .aggregate(Vec::<Expr>::new(), vec![count(lit(1))])?
            .build()?;

        let hints = scan_hints(plan)?;
        assert_eq!(
            Some(&JsonNativeType::Object(JsonObjectType::from([(
                "a".to_string(),
                JsonNativeType::i64(),
            )]))),
            hints[0].get("j")
        );
        Ok(())
    }

    #[test]
    fn test_allow_json2_projection_by_path() -> Result<()> {
        let expr = json_get_expr(col("j"), path_expr("a"), Some(DataType::Int64))?;
        let (_, plan) = build_json2_plan(vec![expr])?;

        let hints = scan_hints(plan)?;
        assert_eq!(
            Some(&JsonNativeType::Object(JsonObjectType::from([(
                "a".to_string(),
                JsonNativeType::i64(),
            )]))),
            hints[0].get("j")
        );
        Ok(())
    }

    #[test]
    fn test_allow_json2_filter_with_root_projection() -> Result<()> {
        let predicate =
            json_get_expr(col("j"), path_expr("a"), Some(DataType::Int64))?.eq(lit(1_i64));
        let (_, plan) = build_json2_scan()?;
        let plan = plan.filter(predicate)?.build()?;

        let hints = scan_hints(plan)?;
        assert_eq!(Some(&JsonNativeType::Variant), hints[0].get("j"));
        Ok(())
    }

    #[test]
    fn test_deduce_json_type_with_non_column_base() -> Result<()> {
        let expr = json_get_expr(
            Expr::Literal(ScalarValue::Utf8(Some("{}".to_string())), None),
            path_expr("a"),
            Some(DataType::Int64),
        )?;

        let err = deduce_json_type(&expr).unwrap_err();
        assert!(
            err.to_string()
                .contains("First argument of json_get is expected to be a column expr")
        );
        Ok(())
    }

    #[test]
    fn test_deduce_json_type_with_non_literal_path() -> Result<()> {
        let expr = json_get_expr(
            Expr::Column(Column::new_unqualified("k0")),
            Expr::Column(Column::new_unqualified("path_col")),
            Some(DataType::Int64),
        )?;

        let err = deduce_json_type(&expr).unwrap_err();
        assert!(
            err.to_string()
                .contains("Second argument of json_get is expected to be a string literal")
        );
        Ok(())
    }

    #[test]
    fn test_deduce_json_type_default_string() -> Result<()> {
        let expr = json_get_expr(
            Expr::Column(Column::new_unqualified("k0")),
            path_expr("a.b"),
            None,
        )?;

        let deduced = deduce_json_type(&expr)?;
        let expected = JsonNativeType::Object(JsonObjectType::from([(
            "a".to_string(),
            JsonNativeType::Object(JsonObjectType::from([(
                "b".to_string(),
                JsonNativeType::String,
            )])),
        )]));

        assert_eq!(Some((&Column::new_unqualified("k0"), expected)), deduced);
        Ok(())
    }
}
