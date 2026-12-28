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

use arrow_schema::DataType;
use common_function::scalars::json::json_get::{JsonGetWithType, parse_json_get_path};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, Result, plan_datafusion_err, plan_err};
use datafusion_expr::{Expr, LogicalPlan, TableScan};
use datafusion_optimizer::{OptimizerConfig, OptimizerRule};
use datatypes::extension::json::is_json2_extension_type;
use datatypes::schema::{STRING_DICTIONARY_TYPE, replace_single_json_leaf};
use datatypes::types::json_type::{JsonNativeType, JsonObjectType};
use jsonb::jsonpath::Path;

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
        Expr::Column(c) => return Ok(Some((c, JsonNativeType::Variant))),
        _ => return Ok(None),
    };

    let Some(Expr::Column(column)) = f.args.first() else {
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
        return Ok(Some((column, JsonNativeType::String)));
    }

    let with_type = f
        .args
        .get(2)
        .and_then(|expr| expr.as_literal())
        .map(|x| x.data_type());

    // JSON2 has no Float32 leaf, so a Float32 target would read the value as Float64 and round
    // it twice. Reading the value as Variant defers the only rounding to the requested type.
    let leaf_type = match with_type {
        Some(DataType::Float32) => JsonNativeType::Variant,
        Some(with_type) => {
            JsonNativeType::try_from(&with_type).map_err(|e| plan_datafusion_err!("{e:?}"))?
        }
        None => JsonNativeType::String,
    };

    let mut root = leaf_type;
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use api::v1::SemanticType;
    use arrow_schema::DataType;
    use datafusion::datasource::{DefaultTableSource, provider_as_source};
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
    use crate::dummy_catalog::DummyTableProvider;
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
        let engine = Arc::new(MetaRegionEngine::with_metadata(metadata.clone()));
        let provider = Arc::new(DummyTableProvider::new(region_id, engine, metadata));
        let plan = LogicalPlanBuilder::scan("t", provider_as_source(provider.clone()), None)?;
        Ok((provider, plan))
    }

    fn build_json2_plan(exprs: Vec<Expr>) -> Result<(Arc<DummyTableProvider>, LogicalPlan)> {
        let (provider, plan) = build_json2_scan()?;
        let plan = plan.project(exprs)?.build()?;
        Ok((provider, plan))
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
    fn test_float32_target_keeps_leaf_raw() -> Result<()> {
        let exprs = vec![
            json_get_expr(col("j"), path_expr("num"), Some(DataType::Float32))?.alias("num_f"),
            json_get_expr(col("j"), path_expr("count"), Some(DataType::Int64))?.alias("count"),
        ];
        let (_, plan) = build_json2_plan(exprs)?;

        let hints = scan_hints(plan)?;

        let expected = JsonNativeType::Object(JsonObjectType::from([
            ("num".to_string(), JsonNativeType::Variant),
            ("count".to_string(), JsonNativeType::i64()),
        ]));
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

    #[test]
    fn test_deduce_json_type_float_targets() -> Result<()> {
        let deduce = |target: DataType| {
            let expr = json_get_expr(
                Expr::Column(Column::new_unqualified("k0")),
                path_expr("num"),
                Some(target),
            )?;
            deduce_json_type(&expr).map(|deduced| deduced.map(|(_, ty)| ty))
        };
        let expected = |leaf| {
            Some(JsonNativeType::Object(JsonObjectType::from([(
                "num".to_string(),
                leaf,
            )])))
        };

        assert_eq!(
            expected(JsonNativeType::Variant),
            deduce(DataType::Float32)?
        );
        assert_eq!(expected(JsonNativeType::f64()), deduce(DataType::Float64)?);
        Ok(())
    }
}
