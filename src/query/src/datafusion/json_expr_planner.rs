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

use arrow_schema::Field;
use arrow_schema::extension::ExtensionType;
use common_function::scalars::json::json_get::{JsonGetWithType, parse_json_get_path};
use common_function::scalars::json::{JSON_PATH_QUERY, JSON_PATH_QUERY_TZ, JsonPathCheck};
use datafusion_common::arrow::datatypes::DataType;
use datafusion_common::{
    Column, DFSchema, DataFusionError, ExprSchema, Result, ScalarValue, TableReference,
    plan_datafusion_err,
};
use datafusion_expr::expr::{BinaryExpr, ScalarFunction};
use datafusion_expr::planner::{
    ExprPlanner, PlannerResult, RawAggregateExpr, RawBinaryExpr, RawFieldAccessExpr, RawScalarExpr,
    RawWindowExpr,
};
use datafusion_expr::type_coercion::functions::{UDFCoercionExt, fields_with_udf};
use datafusion_expr::{
    Expr, ExprSchemable, GetFieldAccess, Operator, WindowFunctionDefinition, try_cast,
};
use datatypes::extension::json::{
    Json2ExtensionType, is_any_json_extension_type, is_json2_extension_type,
    parse_legacy_json2_settings,
};
use datatypes::types::json_type::JsonNativeType;
use jsonb::jsonpath::Path;
use sqlparser::ast::BinaryOperator;

/// Rewrites JSON-aware SQL expressions into DataFusion expressions.
///
/// This planner handles the following cases:
/// - Lowers JSON `@?` and `@@` to silent SQL/JSON path checks.
/// - Expands `json_path_query` into one SQL row per matching JSON item.
/// - Rewrites compound identifiers on JSON extension columns into `json_get` function.
///   For example, `select a.b.c` => `select json_get(a, '$.b.c')`.
/// - Extends a JSON path with list indexes and fields following an index.
///   For example, `select a.b[0].c` => `select json_get(a, '$.b[0].c')`.
/// - Applies JSON2 path type hints to both compound identifiers and explicit `json_get` calls
///   before inferring types from their enclosing expressions.
/// - Pushes an "expected type" argument into the `json_get` function when it participates in a
///   binary operator. So that `json_get` knows the wanted data type when dealing with variant
///   JSON values.
///   For example, `select json_get(a, "b.c") + 1` => `select json_get(a, "b.c", NULL::Int64) + 1`.
/// - Infers the expected type from scalar, aggregate, and window function signatures.
///   For example, `select abs(a.b.c)` => `select abs(json_get(a, '$.b.c', NULL::Float64))`.
#[derive(Debug)]
pub(crate) struct JsonExprPlanner;

impl ExprPlanner for JsonExprPlanner {
    fn plan_binary_op(
        &self,
        expr: RawBinaryExpr,
        schema: &DFSchema,
    ) -> Result<PlannerResult<RawBinaryExpr>> {
        let RawBinaryExpr {
            op,
            mut left,
            mut right,
        } = expr;

        // Resolve JSON operators before coercion. Leave text @@ to
        // TranscribeAtatRule, including columns not yet resolved by JOIN USING.
        match op {
            BinaryOperator::AtQuestion => {
                return Ok(PlannerResult::Planned(
                    JsonPathCheck::Exists.operator(left, right),
                ));
            }
            BinaryOperator::AtAt
                if left
                    .get_type(schema)
                    .as_ref()
                    .is_ok_and(JsonPathCheck::accepts_document) =>
            {
                return Ok(PlannerResult::Planned(
                    JsonPathCheck::Match.operator(left, right),
                ));
            }
            _ => {}
        }

        if !is_untyped_json_get(&left) && !is_untyped_json_get(&right) {
            return Ok(PlannerResult::Original(RawBinaryExpr { op, left, right }));
        }

        let Some(expr_op) = parse_sql_op(&op) else {
            return Ok(PlannerResult::Original(RawBinaryExpr { op, left, right }));
        };

        let left_type = left.get_type(schema)?;
        let right_type = right.get_type(schema)?;
        let left_changed = push_json_get_type_arg(&mut left, &right_type)?;
        let right_changed = push_json_get_type_arg(&mut right, &left_type)?;
        if left_changed || right_changed {
            Ok(PlannerResult::Planned(Expr::BinaryExpr(BinaryExpr::new(
                Box::new(left),
                expr_op,
                Box::new(right),
            ))))
        } else {
            Ok(PlannerResult::Original(RawBinaryExpr { op, left, right }))
        }
    }

    /// Extends the path of an untyped `json_get` with one field access.
    ///
    /// For `j.o.l[1].inner.l[2]`, `plan_compound_identifier` first produces
    /// `json_get(j, '$.o.l')`. DataFusion then calls this method successively
    /// with a list index, two named fields, and another list index, producing
    /// the final path `$.o.l[1].inner.l[2]`.
    fn plan_field_access(
        &self,
        mut expr: RawFieldAccessExpr,
        _schema: &DFSchema,
    ) -> Result<PlannerResult<RawFieldAccessExpr>> {
        // See `normalize_field_access_after_subscript` for the reason why we construct the
        // "suffix" like this.
        let suffix = match &expr.field_access {
            GetFieldAccess::ListIndex { key } => {
                // DataFusion parses ordinary integer literals within the i64 range as Int64.
                let Expr::Literal(ScalarValue::Int64(Some(index)), _) = key.as_ref() else {
                    return Ok(PlannerResult::Original(expr));
                };
                format!("[{index}]")
            }
            GetFieldAccess::NamedStructField { name } => {
                let Some(name) = name.try_as_str().flatten() else {
                    return Ok(PlannerResult::Original(expr));
                };
                format!(".{}", json_path_field(name)?)
            }
            GetFieldAccess::ListRange { .. } => return Ok(PlannerResult::Original(expr)),
        };
        let Some(json_get) = extract_untyped_json_get(&mut expr.expr) else {
            return Ok(PlannerResult::Original(expr));
        };
        let Some(Expr::Literal(ScalarValue::Utf8(Some(path)), _)) = json_get.args.get_mut(1) else {
            return Ok(PlannerResult::Original(expr));
        };

        path.push_str(&suffix);
        Ok(PlannerResult::Planned(expr.expr))
    }

    fn plan_compound_identifier(
        &self,
        field: &Field,
        qualifier: Option<&TableReference>,
        nested_names: &[String],
    ) -> Result<PlannerResult<Vec<Expr>>> {
        if !is_any_json_extension_type(field)
            // SQL-created JSONB columns use Binary with greptime:type=Json, without an Arrow extension.
            && field
                .metadata()
                .get(datatypes::schema::TYPE_KEY)
                .is_none_or(|value| value != "Json")
        {
            return Ok(PlannerResult::Original(Vec::new()));
        }

        let mut path = "$".to_string();
        for name in nested_names {
            path.push('.');
            path.push_str(&json_path_field(name)?);
        }

        let mut args = vec![
            Expr::Column(Column::from((qualifier, field))),
            Expr::Literal(ScalarValue::Utf8(Some(path)), None),
        ];
        apply_json_type_hint(field, nested_names, &mut args)?;

        Ok(PlannerResult::Planned(Expr::ScalarFunction(
            ScalarFunction::new_udf(JsonGetWithType::udf(), args),
        )))
    }

    /// Plan set-returning JSON queries here, before DataFusion extracts UNNEST
    /// expressions from the SELECT list. Leave scalar calls to subsequent planners.
    fn plan_scalar(
        &self,
        mut expr: RawScalarExpr,
        schema: &DFSchema,
    ) -> Result<PlannerResult<RawScalarExpr>> {
        if matches!(expr.func.name(), JSON_PATH_QUERY | JSON_PATH_QUERY_TZ) {
            // Non-outer UNNEST skips null and empty lists but preserves JSON null,
            // which is a non-null binary item. Nested JSON arrays stay single items.
            return Ok(PlannerResult::Planned(datafusion_expr::unnest(
                expr.func.call(expr.args),
            )));
        }
        if expr.func.name().eq_ignore_ascii_case(JsonGetWithType::NAME) && expr.args.len() == 2 {
            let field = match &expr.args[0] {
                // Resolving an unqualified column may require JOIN USING information unavailable
                // in this schema. Skip hint injection if lookup fails and let DataFusion resolve
                // the column or report the error later.
                Expr::Column(column) => schema.field_from_column(column).ok().cloned(),
                // Outer references carry their field metadata from the outer query's schema.
                Expr::OuterReferenceColumn(field, _) => Some(Arc::clone(field)),
                _ => None,
            };
            if let Some(field) = field
                && let Some(path) = json_get_object_path(&expr.args[1])
            {
                apply_json_type_hint(&field, &path, &mut expr.args)?;
            }
        }
        // Object keys require the actual JSON value. Stringifying a subtree would
        // make a string containing "{}" indistinguishable from an empty object.
        if expr.func.name() == "json_object_keys"
            && let [arg] = expr.args.as_mut_slice()
        {
            push_json_get_type_arg(arg, &DataType::Binary)?;
        }
        push_function_arg_types(expr.func.as_ref(), &mut expr.args, schema)?;
        Ok(PlannerResult::Original(expr))
    }

    /// Rewrites JSON2 arguments while preserving subsequent aggregate planning.
    fn plan_aggregate(
        &self,
        mut expr: RawAggregateExpr,
    ) -> Result<PlannerResult<RawAggregateExpr>> {
        push_function_arg_types(expr.func.as_ref(), &mut expr.args, DFSchema::empty_ref())?;
        Ok(PlannerResult::Original(expr))
    }

    /// Rewrites JSON2 arguments while preserving subsequent window planning.
    fn plan_window(&self, mut expr: RawWindowExpr) -> Result<PlannerResult<RawWindowExpr>> {
        match &expr.func_def {
            WindowFunctionDefinition::AggregateUDF(func) => {
                push_function_arg_types(func.as_ref(), &mut expr.args, DFSchema::empty_ref())?;
            }
            WindowFunctionDefinition::WindowUDF(func) => {
                push_function_arg_types(func.as_ref(), &mut expr.args, DFSchema::empty_ref())?;
            }
        }
        Ok(PlannerResult::Original(expr))
    }
}

/// Sets the native read type for an exact hinted object path. Both SQL syntaxes use this before
/// an enclosing expression can infer a type or push down a cast.
fn apply_json_type_hint(field: &Field, path: &[String], args: &mut Vec<Expr>) -> Result<()> {
    if !is_json2_extension_type(field) || args.len() != 2 {
        return Ok(());
    }
    if let Some(json_type) = json_type_hint(field, path)? {
        args.push(Expr::Literal(
            ScalarValue::try_new_null(&json_type.as_arrow_type())?,
            None,
        ));
    }
    Ok(())
}

/// Resolves `json_get`'s second argument expression (the path) to object field names for type hint
/// lookup. For example, the string literal `'$.user.age'` resolves to `["user", "age"]`.
///
/// Returns `None` for non-string literals, non-literal expressions, invalid JSONPaths, or paths
/// containing array indexes, wildcards, or filters.
/// Returning `None` only skips hint injection; the original `json_get` expression is preserved.
fn json_get_object_path(expr: &Expr) -> Option<Vec<String>> {
    let path = expr.as_literal()?.try_as_str().flatten()?;
    // Invalid paths skip hint lookup here. Later planning still validates the path and reports
    // the error, preserving the existing JSONPath error behavior.
    let json_path = parse_json_get_path(path).ok()?;
    let mut names = Vec::new();
    for segment in json_path.paths {
        match segment {
            Path::Root => {}
            Path::DotField(name) | Path::ColonField(name) | Path::ObjectField(name) => {
                names.push(name.into_owned());
            }
            // Array indexes, wildcards and filters do not identify a hinted object path.
            _ => return None,
        }
    }
    Some(names)
}

/// Returns the configured native type for an exact JSON2 object path.
fn json_type_hint(field: &Field, path: &[String]) -> Result<Option<JsonNativeType>> {
    let settings = if field.extension_type_name() == Some(Json2ExtensionType::NAME) {
        let extension = field
            .try_extension_type::<Json2ExtensionType>()
            .map_err(|e| plan_datafusion_err!("invalid JSON2 extension metadata: {e}"))?;
        Some(extension.metadata().json_settings().clone())
    } else {
        parse_legacy_json2_settings(field.metadata())
            .map_err(|e| plan_datafusion_err!("invalid JSON2 extension metadata: {e}"))?
    };

    Ok(settings.and_then(|settings| {
        settings
            .type_hints()
            .iter()
            .find(|hint| hint.path == path)
            .map(|hint| hint.native_type())
    }))
}

/// Quotes field names containing JSONPath punctuation, preserving literal keys.
fn json_path_field(name: &str) -> Result<String> {
    if !name.is_empty() && name.chars().all(|c| c.is_alphanumeric() || c == '_') {
        Ok(name.to_string())
    } else {
        // Reuse serde_json's string escaping.
        serde_json::to_string(name).map_err(|e| DataFusionError::External(Box::new(e)))
    }
}

enum JsonGetTypeResolution {
    Fallback,
    Typed(Vec<(usize, DataType)>),
}

/// Infers static output types for untyped `json_get` arguments from a function signature.
///
/// DataFusion requires every expression to have one Arrow data type during planning. A JSON path
/// may contain heterogeneous values across rows, but it cannot expose those values as different
/// Arrow types in one result column. Preserving their runtime types would require a single
/// Variant-like data type and Variant-aware functions instead. Maybe we can wait for
/// https://github.com/apache/datafusion/issues/16116
///
/// Use the function's coercion rules to select a type. For native JSON projections, a typed
/// NULL argument makes `json_get` return NULL for incompatible values. Keep the two-argument
/// form for strings and cast its text output with `TRY_CAST` for decimals.
fn push_function_arg_types<F>(func: &F, args: &mut [Expr], schema: &DFSchema) -> Result<()>
where
    F: UDFCoercionExt,
{
    if !args.iter().any(is_untyped_json_get) {
        return Ok(());
    }

    let fields = args
        .iter()
        .map(|arg| function_arg_field(arg, schema))
        .collect::<Vec<_>>();
    match infer_json_get_types(func, args, &fields) {
        JsonGetTypeResolution::Fallback => {
            let Some(data_type) = fallback_json_get_type(func, args, &fields) else {
                return Ok(());
            };
            for arg in args.iter_mut() {
                if is_untyped_json_get(arg) {
                    let _ = push_json_get_type_arg(arg, &data_type)?;
                }
            }
        }
        JsonGetTypeResolution::Typed(types) => {
            for (index, data_type) in types {
                let arg = &mut args[index];
                if data_type.is_decimal() {
                    // JSON2 has no native Decimal projection. Parse the text directly to avoid
                    // rounding through Float64 and keep incompatible values nullable.
                    *arg = try_cast(std::mem::take(arg), data_type);
                } else {
                    let _ = push_json_get_type_arg(arg, &data_type)?;
                }
            }
        }
    }
    Ok(())
}

fn infer_json_get_types<F>(func: &F, args: &[Expr], fields: &[Arc<Field>]) -> JsonGetTypeResolution
where
    F: UDFCoercionExt,
{
    // Preserve known argument types because fields_with_udf performs contextual coercion.
    // Numeric signatures may preserve all-Null inputs, while Comparable signatures may default
    // them to Utf8. For example, retaining the Float64 peer in
    // coalesce(json_get(...), 1.0) lets DataFusion resolve json_get to Float64 instead of Utf8.
    //
    // This is a best-effort probe: a failure does not mean the actual function call is invalid, so
    // try concrete JSON types before leaving final validation to DataFusion's default planner.
    let Ok(coerced) = fields_with_udf(fields, func) else {
        return JsonGetTypeResolution::Fallback;
    };

    let mut inferred_types = Vec::with_capacity(coerced.len());
    for (index, (arg, field)) in args.iter().zip(coerced).enumerate() {
        if !is_untyped_json_get(arg) || field.data_type().is_null() {
            continue;
        }
        let Some(data_type) = json_get_output_type(field.data_type()) else {
            return JsonGetTypeResolution::Fallback;
        };
        inferred_types.push((index, data_type));
    }
    if inferred_types.is_empty() {
        JsonGetTypeResolution::Fallback
    } else {
        JsonGetTypeResolution::Typed(inferred_types)
    }
}

fn fallback_json_get_type<F>(func: &F, args: &[Expr], fields: &[Arc<Field>]) -> Option<DataType>
where
    F: UDFCoercionExt,
{
    // Prefer json_get's default Utf8View type. If the function rejects strings but accepts numeric
    // values, prefer Float64 so both integers and fractions remain usable.
    let mut candidate_fields = fields.to_vec();
    for data_type in [
        DataType::Utf8View,
        DataType::Float64,
        DataType::Int64,
        DataType::Boolean,
    ] {
        for (index, arg) in args.iter().enumerate() {
            if is_untyped_json_get(arg) {
                candidate_fields[index] = Arc::new(
                    fields[index]
                        .as_ref()
                        .clone()
                        .with_data_type(data_type.clone()),
                );
            }
        }
        if fields_with_udf(&candidate_fields, func).is_ok() {
            return Some(data_type);
        }
    }
    None
}

fn function_arg_field(expr: &Expr, schema: &DFSchema) -> Arc<Field> {
    let data_type = if is_untyped_json_get(expr) {
        DataType::Null
    } else if let Some(data_type) = extract_json_get_type(expr) {
        data_type
    } else {
        // Resolve peers before coercion. For example, nvl(json_get(...), double_col)
        // would otherwise match the Boolean overload for two Null inputs.
        // Aggregate and window planners still lack a schema, so inference is best effort.
        expr.get_type(schema).unwrap_or(DataType::Null)
    };
    Arc::new(Field::new("", data_type, true))
}

fn json_get_output_type(data_type: &DataType) -> Option<DataType> {
    let output_type = match data_type {
        DataType::Boolean => DataType::Boolean,
        data_type if data_type.is_signed_integer() => DataType::Int64,
        data_type if data_type.is_unsigned_integer() => DataType::UInt64,
        data_type if data_type.is_floating() => DataType::Float64,
        data_type if data_type.is_decimal() => data_type.clone(),
        data_type if data_type.is_string() => DataType::Utf8View,
        _ => return None,
    };
    Some(output_type)
}

macro_rules! is_untyped_json_get_func {
    ($func:expr) => {
        $func
            .func
            .name()
            .eq_ignore_ascii_case(JsonGetWithType::NAME)
            && $func.args.len() == 2
    };
}

macro_rules! is_typed_json_get_func {
    ($func:expr) => {
        $func
            .func
            .name()
            .eq_ignore_ascii_case(JsonGetWithType::NAME)
            && $func.args.len() == 3
    };
}

fn extract_untyped_json_get(expr: &mut Expr) -> Option<&mut ScalarFunction> {
    match expr {
        Expr::ScalarFunction(f) if is_untyped_json_get_func!(f) => Some(f),
        _ => None,
    }
}

fn extract_json_get_type(expr: &Expr) -> Option<DataType> {
    match expr {
        Expr::ScalarFunction(f) if is_typed_json_get_func!(f) => f
            .args
            .get(2)
            .and_then(|x| x.as_literal())
            .map(|x| x.data_type()),
        _ => None,
    }
}

fn is_untyped_json_get(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::ScalarFunction(f) if is_untyped_json_get_func!(f)
    )
}

fn push_json_get_type_arg(expr: &mut Expr, data_type: &DataType) -> Result<bool> {
    let Some(json_get) = extract_untyped_json_get(expr) else {
        return Ok(false);
    };

    // The two-argument form already returns Utf8View. Keep it so JsonGetRewriter can still absorb
    // a cast added by subsequent function coercion.
    if data_type.is_string() {
        return Ok(false);
    }
    let with_type = ScalarValue::try_new_null(data_type).map(|x| Expr::Literal(x, None))?;
    json_get.args.push(with_type);
    Ok(true)
}

fn parse_sql_op(op: &BinaryOperator) -> Option<Operator> {
    match *op {
        BinaryOperator::Plus => Some(Operator::Plus),
        BinaryOperator::Minus => Some(Operator::Minus),
        BinaryOperator::Multiply => Some(Operator::Multiply),
        BinaryOperator::Divide => Some(Operator::Divide),
        BinaryOperator::Modulo => Some(Operator::Modulo),
        BinaryOperator::Gt => Some(Operator::Gt),
        BinaryOperator::GtEq => Some(Operator::GtEq),
        BinaryOperator::Lt => Some(Operator::Lt),
        BinaryOperator::LtEq => Some(Operator::LtEq),
        BinaryOperator::Eq => Some(Operator::Eq),
        BinaryOperator::NotEq => Some(Operator::NotEq),
        BinaryOperator::And => Some(Operator::And),
        BinaryOperator::Or => Some(Operator::Or),
        BinaryOperator::BitwiseAnd => Some(Operator::BitwiseAnd),
        BinaryOperator::BitwiseOr => Some(Operator::BitwiseOr),
        BinaryOperator::BitwiseXor => Some(Operator::BitwiseXor),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use arrow_schema::Fields;
    use common_function::function_registry::FUNCTION_REGISTRY;
    use datafusion::functions_aggregate::count::count_udaf;
    use datafusion::functions_aggregate::sum::sum_udaf;
    use datafusion_expr::{WindowFrame, col, lit};
    use datafusion_functions::core::{coalesce, nvl};
    use datafusion_functions::math::{abs, power};
    use datatypes::extension::json::{Json2ExtensionType, JsonExtensionType, JsonMetadata};
    use datatypes::json::{JsonSettings, JsonTypeHint};
    use datatypes::prelude::ConcreteDataType;
    use std::collections::HashMap;

    use super::*;

    fn json_get_expr(base: Expr, path: &str) -> Expr {
        let json_get = JsonGetWithType::udf();
        Expr::ScalarFunction(ScalarFunction::new_udf(
            json_get,
            vec![
                base,
                Expr::Literal(ScalarValue::Utf8(Some(path.to_string())), None),
            ],
        ))
    }

    #[test]
    fn test_plan_json_path_query() -> Result<()> {
        let field = Field::new("doc", DataType::Struct(Fields::empty()), true)
            .with_extension_type(Json2ExtensionType::default());
        let schema =
            DFSchema::from_unqualified_fields(Fields::from(vec![field]), Default::default())?;
        let plan = |name: &str| {
            let func = common_function::function_registry::FUNCTION_REGISTRY
                .get_function(name)
                .unwrap()
                .provide(Default::default());
            JsonExprPlanner.plan_scalar(
                RawScalarExpr {
                    func: Arc::new(func),
                    args: vec![datafusion_expr::col("doc"), datafusion_expr::lit("$[*]")],
                },
                &schema,
            )
        };
        for name in [JSON_PATH_QUERY, JSON_PATH_QUERY_TZ] {
            let PlannerResult::Planned(rows) = plan(name)? else {
                panic!("expected row expansion");
            };
            assert_eq!(rows.get_type(&schema)?, DataType::BinaryView);
            let Expr::Unnest(unnest) = rows else {
                panic!("expected UNNEST");
            };
            assert!(!unnest.outer);
            assert_eq!(
                unnest.expr.get_type(&schema)?,
                DataType::new_list(DataType::BinaryView, true)
            );
        }
        for name in [
            "json_path_query_array",
            "json_path_query_first",
            "json_path_query_array_tz",
            "json_path_query_first_tz",
        ] {
            assert!(matches!(plan(name)?, PlannerResult::Original(_)));
        }
        Ok(())
    }

    #[test]
    fn test_plan_json_path_operators() -> Result<()> {
        use datafusion_expr::{col, lit};

        let schema = DFSchema::from_unqualified_fields(
            Fields::from(vec![
                Field::new("doc", DataType::Struct(Fields::empty()), true)
                    .with_extension_type(Json2ExtensionType::default()),
                Field::new("binary_doc", DataType::BinaryView, true),
                Field::new("lookup_path", DataType::Utf8, true),
                Field::new("plain", DataType::Struct(Fields::empty()), true),
            ]),
            Default::default(),
        )?;
        let plan = |left, op| {
            JsonExprPlanner.plan_binary_op(
                RawBinaryExpr {
                    op,
                    left,
                    right: col("lookup_path"),
                },
                &schema,
            )
        };
        for (op, name) in [
            (BinaryOperator::AtQuestion, "json_path_exists"),
            (BinaryOperator::AtAt, "json_path_match"),
        ] {
            for left in [col("doc"), col("binary_doc"), lit(ScalarValue::Null)] {
                let PlannerResult::Planned(expr) = plan(left.clone(), op.clone())? else {
                    panic!("expected SQL/JSON check");
                };
                assert_eq!(expr.get_type(&schema)?, DataType::Boolean);
                let Expr::ScalarFunction(check) = expr else {
                    panic!("expected scalar function");
                };
                assert_eq!(check.name(), name);
                let vars = "{}".parse::<jsonb::OwnedJsonb>().unwrap();
                assert_eq!(
                    check.args,
                    vec![left, col("lookup_path"), lit(vars.to_vec()), lit(true)]
                );
            }
            let PlannerResult::Planned(expr) = plan(col("plain"), op)? else {
                panic!("expected JSON2 validation");
            };
            assert!(expr.to_field(&schema).is_err());
        }
        for text in [
            col("lookup_path"),
            lit("cat!"),
            json_get_expr(col("doc"), "$.msg"),
        ] {
            assert!(matches!(
                plan(text, BinaryOperator::AtAt)?,
                PlannerResult::Original(_)
            ));
        }
        Ok(())
    }

    #[test]
    fn test_plan_binary_op() -> Result<()> {
        let planner = JsonExprPlanner;
        let schema = DFSchema::from_unqualified_fields(
            Fields::from(vec![Field::new("value", DataType::Int64, true)]),
            Default::default(),
        )?;

        let planned = planner.plan_binary_op(
            RawBinaryExpr {
                op: BinaryOperator::Eq,
                left: json_get_expr(
                    Expr::Literal(ScalarValue::Binary(Some(b"{\"a\": 1}".to_vec())), None),
                    "a",
                ),
                right: Expr::Column(Column::new_unqualified("value")),
            },
            &schema,
        )?;

        match planned {
            PlannerResult::Planned(Expr::BinaryExpr(expr)) => {
                assert_eq!(expr.op, Operator::Eq);

                match expr.left.as_ref() {
                    Expr::ScalarFunction(func) => {
                        assert_eq!(func.func.name(), JsonGetWithType::NAME);
                        assert_eq!(func.args.len(), 3);
                        assert_eq!(func.args[2], Expr::Literal(ScalarValue::Int64(None), None));
                    }
                    other => panic!("expected json_get on left side, got {other:?}"),
                }

                assert_eq!(
                    expr.right.as_ref(),
                    &Expr::Column(Column::new_unqualified("value"))
                );
            }
            other => panic!("expected planned binary expression, got {other:?}"),
        }

        let original = planner.plan_binary_op(
            RawBinaryExpr {
                op: BinaryOperator::StringConcat,
                left: Expr::Column(Column::new_unqualified("value")),
                right: Expr::Literal(ScalarValue::Utf8(Some("x".to_string())), None),
            },
            &schema,
        )?;

        match original {
            PlannerResult::Original(expr) => {
                assert!(matches!(expr.op, BinaryOperator::StringConcat));
                assert_eq!(expr.left, Expr::Column(Column::new_unqualified("value")));
                assert_eq!(
                    expr.right,
                    Expr::Literal(ScalarValue::Utf8(Some("x".to_string())), None)
                );
            }
            other => panic!(
                "expected original expression for unsupported operator, got {:?}",
                other,
            ),
        }

        Ok(())
    }

    #[test]
    fn test_plan_list_index() -> Result<()> {
        let planner = JsonExprPlanner;
        let planned = planner.plan_field_access(
            RawFieldAccessExpr {
                field_access: GetFieldAccess::ListIndex {
                    key: Box::new(Expr::Literal(ScalarValue::Int64(Some(0)), None)),
                },
                expr: json_get_expr(Expr::Column(Column::new_unqualified("j")), "list"),
            },
            &DFSchema::empty(),
        )?;
        let PlannerResult::Planned(Expr::ScalarFunction(func)) = planned else {
            unreachable!()
        };
        assert_eq!(func.func.name(), JsonGetWithType::NAME);
        assert_eq!(func.args.len(), 2);
        assert_eq!(
            func.args[1],
            Expr::Literal(ScalarValue::Utf8(Some("list[0]".to_string())), None)
        );
        Ok(())
    }

    #[test]
    fn test_plan_field_after_list_index() -> Result<()> {
        let planner = JsonExprPlanner;
        let planned = planner.plan_field_access(
            RawFieldAccessExpr {
                field_access: GetFieldAccess::NamedStructField {
                    name: ScalarValue::Utf8(Some("a.b".to_string())),
                },
                expr: json_get_expr(Expr::Column(Column::new_unqualified("j")), "list[0]"),
            },
            &DFSchema::empty(),
        )?;
        let PlannerResult::Planned(Expr::ScalarFunction(func)) = planned else {
            unreachable!()
        };
        assert_eq!(
            func.args[1],
            Expr::Literal(
                ScalarValue::Utf8(Some(r#"list[0]."a.b""#.to_string())),
                None
            )
        );
        Ok(())
    }

    #[test]
    fn test_plan_compound_identifier() -> Result<()> {
        let planner = JsonExprPlanner;
        let qualifier = TableReference::bare("events");
        let nested_names = vec!["payload".to_string(), "cpu".to_string()];

        for field in [
            Field::new("labels", DataType::Struct(Fields::empty()), true)
                .with_extension_type(Json2ExtensionType::default()),
            Field::new("labels", DataType::Binary, true).with_extension_type(JsonExtensionType),
            Field::new("labels", DataType::Binary, true).with_metadata(HashMap::from([(
                datatypes::schema::TYPE_KEY.to_string(),
                "Json".to_string(),
            )])),
        ] {
            let planned =
                planner.plan_compound_identifier(&field, Some(&qualifier), &nested_names)?;

            match planned {
                PlannerResult::Planned(Expr::ScalarFunction(func)) => {
                    assert_eq!(func.func.name(), JsonGetWithType::NAME);
                    assert_eq!(func.args.len(), 2);
                    assert_eq!(
                        func.args[0],
                        Expr::Column(Column::new(Some(qualifier.clone()), "labels"))
                    );
                    assert_eq!(
                        func.args[1],
                        Expr::Literal(ScalarValue::Utf8(Some("$.payload.cpu".to_string())), None)
                    );
                }
                other => panic!("expected json_get scalar function, got {other:?}"),
            }

            for (key, path) in [
                ("http.status_code", r#"$."http.status_code""#),
                ("a\"b", r#"$."a\"b""#),
                ("a\\b", r#"$."a\\b""#),
            ] {
                let planned = planner.plan_compound_identifier(
                    &field,
                    Some(&qualifier),
                    &[key.to_string()],
                )?;
                let PlannerResult::Planned(Expr::ScalarFunction(func)) = planned else {
                    unreachable!()
                };
                assert_eq!(
                    func.args[1],
                    Expr::Literal(ScalarValue::Utf8(Some(path.to_string())), None)
                );
            }

            let PlannerResult::Planned(Expr::ScalarFunction(func)) = planner
                .plan_compound_identifier(
                    &field,
                    Some(&qualifier),
                    &["resource".to_string(), "http.status_code".to_string()],
                )?
            else {
                unreachable!()
            };
            assert_eq!(
                func.args[1],
                Expr::Literal(
                    ScalarValue::Utf8(Some(r#"$.resource."http.status_code""#.to_string())),
                    None
                )
            );
        }

        for data_type in [DataType::Utf8, DataType::Binary] {
            let original = planner.plan_compound_identifier(
                &Field::new("plain", data_type, true),
                Some(&qualifier),
                &nested_names,
            )?;

            match original {
                PlannerResult::Original(exprs) => assert!(exprs.is_empty()),
                other => panic!(
                    "expected original empty result for non-json field, got {:?}",
                    other,
                ),
            }
        }

        Ok(())
    }

    #[test]
    fn test_plan_compound_identifier_applies_json2_type_hint() -> Result<()> {
        let settings = JsonSettings::try_new(
            vec![JsonTypeHint {
                path: vec!["payload".to_string(), "cpu".to_string()],
                data_type: ConcreteDataType::int64_datatype(),
                inverted_index: false,
                skipping_index: None,
                fulltext_index: None,
            }],
            None,
        )
        .unwrap();
        let field = Field::new("labels", DataType::Struct(Fields::empty()), true)
            .with_extension_type(Json2ExtensionType::new(Arc::new(JsonMetadata::new(
                settings,
            ))));

        let PlannerResult::Planned(Expr::ScalarFunction(func)) = JsonExprPlanner
            .plan_compound_identifier(
                &field,
                Some(&TableReference::bare("events")),
                &["payload".to_string(), "cpu".to_string()],
            )?
        else {
            unreachable!()
        };

        assert_eq!(
            Some(DataType::Int64),
            extract_json_get_type(&Expr::ScalarFunction(func))
        );
        Ok(())
    }

    #[test]
    fn test_plan_json_get_applies_type_hint() -> Result<()> {
        let settings = JsonSettings::try_new(
            vec![
                JsonTypeHint {
                    path: vec!["payload".to_string(), "cpu".to_string()],
                    data_type: ConcreteDataType::int64_datatype(),
                    inverted_index: false,
                    skipping_index: None,
                    fulltext_index: None,
                },
                JsonTypeHint {
                    path: vec!["payload.cpu".to_string()],
                    data_type: ConcreteDataType::string_datatype(),
                    inverted_index: false,
                    skipping_index: None,
                    fulltext_index: None,
                },
            ],
            None,
        )
        .unwrap();
        let field = Field::new("j", DataType::Struct(Fields::empty()), true).with_extension_type(
            Json2ExtensionType::new(Arc::new(JsonMetadata::new(settings))),
        );
        let relation = TableReference::bare("events");
        let schema = DFSchema::new_with_metadata(
            vec![
                (Some(relation.clone()), Arc::new(field.clone())),
                (
                    Some(TableReference::bare("other")),
                    Arc::new(Field::new("j", DataType::Binary, true)),
                ),
            ],
            Default::default(),
        )?;
        let base = Expr::Column(Column::new(Some(relation.clone()), "j"));

        for (path, names, expected) in [
            ("payload.cpu", vec!["payload", "cpu"], Some(DataType::Int64)),
            (
                "$.payload.cpu",
                vec!["payload", "cpu"],
                Some(DataType::Int64),
            ),
            (
                r#"$."payload.cpu""#,
                vec!["payload.cpu"],
                Some(DataType::Utf8View),
            ),
            ("missing", vec!["missing"], None),
        ] {
            let Expr::ScalarFunction(function) = json_get_expr(base.clone(), path) else {
                unreachable!();
            };
            let PlannerResult::Original(scalar) = JsonExprPlanner.plan_scalar(
                RawScalarExpr {
                    func: function.func,
                    args: function.args,
                },
                &schema,
            )?
            else {
                unreachable!();
            };
            let direct = Expr::ScalarFunction(ScalarFunction::new_udf(scalar.func, scalar.args));
            let names = names.into_iter().map(String::from).collect::<Vec<_>>();
            let PlannerResult::Planned(dotted) =
                JsonExprPlanner.plan_compound_identifier(&field, Some(&relation), &names)?
            else {
                unreachable!();
            };
            assert_eq!(expected, extract_json_get_type(&direct), "{path}");
            assert_eq!(
                extract_json_get_type(&dotted),
                extract_json_get_type(&direct)
            );

            // Outer function inference must not replace a declared hint.
            if expected.is_some() {
                let PlannerResult::Original(outer) = JsonExprPlanner.plan_scalar(
                    RawScalarExpr {
                        func: coalesce(),
                        args: vec![
                            direct.clone(),
                            Expr::Literal(ScalarValue::Float64(Some(1.0)), None),
                        ],
                    },
                    &schema,
                )?
                else {
                    unreachable!();
                };
                assert_eq!(direct, outer.args[0]);
            }
        }

        // Non-object paths cannot match an object type hint. A different table's unhinted
        // column must not inherit the same-named JSON2 column's hints either.
        for (base, path) in [
            (base.clone(), "$"),
            (base.clone(), "$.payload.*"),
            (base.clone(), "$.payload.cpu[0]"),
            (base.clone(), "$.payload["),
            (Expr::Column(Column::new(Some("other"), "j")), "payload.cpu"),
        ] {
            let Expr::ScalarFunction(function) = json_get_expr(base, path) else {
                unreachable!();
            };
            let PlannerResult::Original(scalar) = JsonExprPlanner.plan_scalar(
                RawScalarExpr {
                    func: function.func,
                    args: function.args,
                },
                &schema,
            )?
            else {
                unreachable!();
            };
            assert_eq!(2, scalar.args.len(), "{path}");
        }
        Ok(())
    }

    #[test]
    fn test_plan_nested_json_object_keys() -> Result<()> {
        let keys = FUNCTION_REGISTRY
            .get_function("json_object_keys")
            .ok_or_else(|| plan_datafusion_err!("missing json_object_keys"))?
            .provide(Default::default());
        let base = Expr::Column(Column::new_unqualified("j"));
        let PlannerResult::Original(scalar) = JsonExprPlanner.plan_scalar(
            RawScalarExpr {
                func: Arc::new(keys),
                args: vec![json_get_expr(base, "$.a.b")],
            },
            &DFSchema::empty(),
        )?
        else {
            return Err(plan_datafusion_err!("expected default scalar planning"));
        };
        assert_eq!(
            extract_json_get_type(&scalar.args[0]),
            Some(DataType::Binary)
        );
        Ok(())
    }

    #[test]
    fn test_plan_functions() -> Result<()> {
        let planner = JsonExprPlanner;
        let json_get = || json_get_expr(Expr::Column(Column::new_unqualified("j")), "a.b");

        let PlannerResult::Original(scalar) = planner.plan_scalar(
            RawScalarExpr {
                func: abs(),
                args: vec![json_get()],
            },
            &DFSchema::empty(),
        )?
        else {
            unreachable!();
        };
        assert_eq!(
            Some(DataType::Float64),
            extract_json_get_type(&scalar.args[0])
        );

        let PlannerResult::Original(scalar) = planner.plan_scalar(
            RawScalarExpr {
                func: power(),
                args: vec![
                    json_get(),
                    Expr::Column(Column::new_unqualified("exponent")),
                ],
            },
            &DFSchema::empty(),
        )?
        else {
            unreachable!();
        };
        assert_eq!(
            Some(DataType::Float64),
            extract_json_get_type(&scalar.args[0])
        );

        let PlannerResult::Original(aggregate) = planner.plan_aggregate(RawAggregateExpr {
            func: sum_udaf(),
            args: vec![json_get()],
            distinct: false,
            filter: None,
            order_by: vec![],
            null_treatment: None,
        })?
        else {
            unreachable!();
        };
        assert_eq!(
            Some(DataType::Float64),
            extract_json_get_type(&aggregate.args[0])
        );

        let PlannerResult::Original(count) = planner.plan_aggregate(RawAggregateExpr {
            func: count_udaf(),
            args: vec![json_get()],
            distinct: false,
            filter: None,
            order_by: vec![],
            null_treatment: None,
        })?
        else {
            unreachable!();
        };
        assert_eq!(None, extract_json_get_type(&count.args[0]));

        let PlannerResult::Original(window) = planner.plan_window(RawWindowExpr {
            func_def: WindowFunctionDefinition::AggregateUDF(sum_udaf()),
            args: vec![json_get()],
            partition_by: vec![],
            order_by: vec![],
            window_frame: WindowFrame::new(None),
            filter: None,
            null_treatment: None,
            distinct: false,
        })?
        else {
            unreachable!();
        };
        assert_eq!(
            Some(DataType::Float64),
            extract_json_get_type(&window.args[0])
        );
        Ok(())
    }

    #[test]
    fn test_plan_scalar_resolves_json_get_peers() -> Result<()> {
        let schema = DFSchema::from_unqualified_fields(
            Fields::from(vec![
                Field::new("fallback", DataType::Float64, true),
                Field::new("counter", DataType::UInt64, true),
                Field::new("enabled", DataType::Boolean, true),
            ]),
            Default::default(),
        )?;

        for (func, peer, expected) in [
            (nvl(), col("fallback"), DataType::Float64),
            (nvl(), col("fallback") + lit(1.0), DataType::Float64),
            (coalesce(), col("enabled"), DataType::Boolean),
            (coalesce(), col("counter"), DataType::UInt64),
        ] {
            let PlannerResult::Original(scalar) = JsonExprPlanner.plan_scalar(
                RawScalarExpr {
                    func,
                    args: vec![json_get_expr(col("j"), "a"), peer],
                },
                &schema,
            )?
            else {
                unreachable!();
            };
            assert_eq!(Some(expected), extract_json_get_type(&scalar.args[0]));
        }
        Ok(())
    }

    #[test]
    fn test_plan_function_with_mixed_json_get_types() -> Result<()> {
        let planner = JsonExprPlanner;
        let json_get = || json_get_expr(Expr::Column(Column::new_unqualified("j")), "a.b");
        let mut typed = json_get();
        push_json_get_type_arg(&mut typed, &DataType::Float64)?;

        let PlannerResult::Original(scalar) = planner.plan_scalar(
            RawScalarExpr {
                func: coalesce(),
                args: vec![json_get(), typed],
            },
            &DFSchema::empty(),
        )?
        else {
            unreachable!();
        };
        assert_eq!(
            Some(DataType::Float64),
            extract_json_get_type(&scalar.args[0])
        );
        assert_eq!(
            Some(DataType::Float64),
            extract_json_get_type(&scalar.args[1])
        );
        Ok(())
    }
}
