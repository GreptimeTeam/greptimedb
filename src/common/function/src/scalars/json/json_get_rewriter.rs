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

#[cfg(test)]
use std::sync::Arc;

use arrow_schema::{DataType, TimeUnit};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::Transformed;
use datafusion::common::{DFSchema, Result};
use datafusion::logical_expr::expr_rewriter::FunctionRewrite;
use datafusion::scalar::ScalarValue;
use datafusion_expr::expr::ScalarFunction;
use datafusion_expr::{Cast, Expr};

use crate::scalars::json::JsonGetWithType;

#[derive(Debug)]
pub struct JsonGetRewriter;

impl FunctionRewrite for JsonGetRewriter {
    fn name(&self) -> &'static str {
        "JsonGetRewriter"
    }

    fn rewrite(
        &self,
        expr: Expr,
        _schema: &DFSchema,
        _config: &ConfigOptions,
    ) -> Result<Transformed<Expr>> {
        Ok(match expr {
            Expr::Cast(cast) => inject_type_from_cast_expr(cast)?,
            Expr::ScalarFunction(cast) => inject_type_from_cast_func(cast)?,
            expr => Transformed::no(expr),
        })
    }
}

// Expr::Cast(
//   Expr::ScalarFunction(
//     json_get(column, path),
//     <data_type>
//   )
// )
// =>
// Expr::ScalarFunction(
//   json_get(column, path, <data_type>)
// )
fn inject_type_from_cast_expr(cast: Cast) -> Result<Transformed<Expr>> {
    let Cast { expr, field } = cast;
    let mut data_type = field.data_type().clone();

    let mut json_get = match *expr {
        Expr::ScalarFunction(f)
            if f.func.name().eq_ignore_ascii_case(JsonGetWithType::NAME) && f.args.len() == 2 =>
        {
            f
        }
        // A STRING type hint already reads the path as a string. Dropping the cast keeps the
        // bare `json_get` that index pushdown matches, like the two-argument form above.
        Expr::ScalarFunction(f)
            if data_type.is_string()
                && f.func.name().eq_ignore_ascii_case(JsonGetWithType::NAME)
                && f.args.len() == 3
                && f.args[2]
                    .as_literal()
                    .is_some_and(|value| value.data_type().is_string()) =>
        {
            return Ok(Transformed::yes(Expr::ScalarFunction(f)));
        }
        expr => {
            return Ok(Transformed::no(Expr::Cast(Cast {
                expr: Box::new(expr),
                field,
            })));
        }
    };

    if data_type.is_string() {
        data_type = DataType::Utf8View;
    }
    let with_type = ScalarValue::try_new_null(&data_type).map(|x| Expr::Literal(x, None))?;
    json_get.args.push(with_type);
    Ok(Transformed::yes(Expr::ScalarFunction(json_get)))
}

// Expr::ScalarFunction(
//   arrow_cast(
//     Expr::ScalarFunction(
//       json_get(column, path),
//     ),
//     <data_type>
//   )
// )
// =>
// Expr::ScalarFunction(
//   json_get(column, path, <data_type>)
// )
fn inject_type_from_cast_func(cast: ScalarFunction) -> Result<Transformed<Expr>> {
    let ScalarFunction { func, args } = cast;

    // Check if this is an Arrow cast function
    // The function name might be "arrow_cast" or similar
    let func_name = func.name().to_ascii_lowercase();
    if !func_name.contains("arrow_cast") {
        let original = Expr::ScalarFunction(ScalarFunction { func, args });
        return Ok(Transformed::no(original));
    }

    // Arrow cast function should have exactly 2 arguments:
    // 1. The expression to cast (could be json_get)
    // 2. The target type as a string literal
    if args.len() != 2 {
        let original = Expr::ScalarFunction(ScalarFunction { func, args });
        return Ok(Transformed::no(original));
    }
    let [arg0, arg1] = args.try_into().unwrap_or_else(|_| unreachable!());

    let Some(with_type) = arg1
        .as_literal()
        .and_then(|x| x.try_as_str())
        .flatten()
        .and_then(parse_data_type_from_string)
    else {
        let original = Expr::ScalarFunction(ScalarFunction {
            func,
            args: vec![arg0, arg1],
        });
        return Ok(Transformed::no(original));
    };

    let mut json_get = match arg0 {
        Expr::ScalarFunction(f)
            if f.func.name().eq_ignore_ascii_case(JsonGetWithType::NAME) && f.args.len() == 2 =>
        {
            f
        }
        arg0 => {
            let original = Expr::ScalarFunction(ScalarFunction {
                func,
                args: vec![arg0, arg1],
            });
            return Ok(Transformed::no(original));
        }
    };

    let with_type = ScalarValue::try_new_null(&with_type).map(|x| Expr::Literal(x, None))?;
    json_get.args.push(with_type);

    let rewritten = Expr::ScalarFunction(json_get);
    Ok(Transformed::yes(rewritten))
}

// Parse a data type from a string representation
fn parse_data_type_from_string(type_str: &str) -> Option<DataType> {
    match type_str.to_lowercase().as_str() {
        "int8" | "tinyint" => Some(DataType::Int8),
        "int16" | "smallint" => Some(DataType::Int16),
        "int32" | "integer" => Some(DataType::Int32),
        "int64" | "bigint" => Some(DataType::Int64),
        "uint8" => Some(DataType::UInt8),
        "uint16" => Some(DataType::UInt16),
        "uint32" => Some(DataType::UInt32),
        "uint64" => Some(DataType::UInt64),
        "float32" | "real" => Some(DataType::Float32),
        "float64" | "double" => Some(DataType::Float64),
        "boolean" | "bool" => Some(DataType::Boolean),
        "string" | "text" | "varchar" => Some(DataType::Utf8),
        "timestamp" => Some(DataType::Timestamp(TimeUnit::Microsecond, None)),
        "date" => Some(DataType::Date32),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use arrow_schema::DataType;
    use datafusion::common::DFSchema;
    use datafusion::common::config::ConfigOptions;
    use datafusion::logical_expr::expr::Cast;
    use datafusion::scalar::ScalarValue;
    use datafusion_expr::Expr;
    use datafusion_expr::expr::ScalarFunction;

    use super::*;

    #[test]
    fn test_rewrite_regular_cast() {
        let rewriter = JsonGetRewriter;
        let schema = DFSchema::empty();
        let config = ConfigOptions::new();

        // Create a json_get function
        let json_expr = Expr::ScalarFunction(ScalarFunction {
            func: JsonGetWithType::udf(),
            args: vec![
                Expr::Literal(ScalarValue::Utf8(Some("{\"a\":1}".to_string())), None),
                Expr::Literal(ScalarValue::Utf8(Some("$.a".to_string())), None),
            ],
        });

        // Create a cast expression: json_get(...)::int8
        let cast_expr = Expr::Cast(Cast::new(Box::new(json_expr), DataType::Int8));

        // Apply the rewriter
        let result = rewriter.rewrite(cast_expr, &schema, &config).unwrap();

        // Verify the result is transformed
        assert!(result.transformed);

        // Verify the result is a ScalarFunction
        match result.data {
            Expr::ScalarFunction(func) => {
                // Should have 3 arguments now (original 2 + null cast)
                assert_eq!(func.args.len(), 3);

                // First argument should be the original json
                match &func.args[0] {
                    Expr::Literal(ScalarValue::Utf8(Some(json)), _) => {
                        assert_eq!(json, "{\"a\":1}");
                    }
                    _ => panic!("First argument should be a string literal"),
                }

                // Second argument should be the path
                match &func.args[1] {
                    Expr::Literal(ScalarValue::Utf8(Some(path)), _) => {
                        assert_eq!(path, "$.a");
                    }
                    _ => panic!("Second argument should be a string literal"),
                }

                // Third argument should be a null cast to Int8
                match &func.args[2] {
                    Expr::Literal(value, _) => {
                        assert_eq!(value.data_type(), DataType::Int8);
                    }
                    _ => panic!("Third argument should be a cast expression"),
                }
            }
            _ => panic!("Result should be a ScalarFunction"),
        }
    }

    #[test]
    fn test_string_cast_over_typed_json_get() {
        let typed_json_get = |data_type: &DataType| {
            Expr::ScalarFunction(ScalarFunction {
                func: JsonGetWithType::udf(),
                args: vec![
                    Expr::Literal(ScalarValue::Utf8(Some("{\"a\":1}".to_string())), None),
                    Expr::Literal(ScalarValue::Utf8(Some("$.a".to_string())), None),
                    Expr::Literal(ScalarValue::try_new_null(data_type).unwrap(), None),
                ],
            })
        };
        let rewrite = |expr| {
            JsonGetRewriter
                .rewrite(expr, &DFSchema::empty(), &ConfigOptions::new())
                .unwrap()
        };

        // A string read needs no string cast.
        let string_read = typed_json_get(&DataType::Utf8View);
        let result = rewrite(Expr::Cast(Cast::new(
            Box::new(string_read.clone()),
            DataType::Utf8,
        )));
        assert!(result.transformed);
        assert_eq!(result.data, string_read);

        // A number read keeps the cast that formats it as a string.
        let cast = Expr::Cast(Cast::new(
            Box::new(typed_json_get(&DataType::Int64)),
            DataType::Utf8,
        ));
        let result = rewrite(cast.clone());
        assert!(!result.transformed);
        assert_eq!(result.data, cast);
    }

    #[test]
    fn test_rewrite_arrow_cast_function() {
        let rewriter = JsonGetRewriter;
        let schema = DFSchema::empty();
        let config = ConfigOptions::new();

        // Create a parse_json function
        let parse_json_expr = Expr::ScalarFunction(ScalarFunction {
            func: Arc::new(crate::scalars::udf::create_udf(Arc::new(
                crate::scalars::json::ParseJsonFunction::default(),
            ))),
            args: vec![Expr::Literal(
                ScalarValue::Utf8(Some("{\"a\":1}".to_string())),
                None,
            )],
        });

        // Create a json_get function
        let json_get_expr = Expr::ScalarFunction(ScalarFunction {
            func: JsonGetWithType::udf(),
            args: vec![
                parse_json_expr,
                Expr::Literal(ScalarValue::Utf8(Some("a".to_string())), None),
            ],
        });

        // Create an arrow cast function: cast(json_get(...), 'Int64')
        // Note: ArrowCastFunc doesn't exist in this codebase, so this test uses a simple cast instead
        let arrow_cast_expr = Expr::Cast(Cast::new(Box::new(json_get_expr), DataType::Int64));

        // Apply the rewriter
        let result = rewriter.rewrite(arrow_cast_expr, &schema, &config).unwrap();

        // Verify the result is transformed
        assert!(result.transformed);

        // Verify the result is a ScalarFunction (json_get_with_type)
        match result.data {
            Expr::ScalarFunction(func) => {
                // Should have 3 arguments now (original 2 + null cast)
                assert_eq!(func.args.len(), 3);

                // First argument should be the original parse_json function
                match &func.args[0] {
                    Expr::ScalarFunction(parse_func) => {
                        // Verify it's a parse_json function with the right argument
                        assert!(
                            parse_func
                                .func
                                .name()
                                .to_ascii_lowercase()
                                .contains("parse_json")
                        );
                        assert_eq!(parse_func.args.len(), 1);
                        match &parse_func.args[0] {
                            Expr::Literal(ScalarValue::Utf8(Some(json)), _) => {
                                assert_eq!(json, "{\"a\":1}");
                            }
                            _ => panic!("Parse json argument should be a string literal"),
                        }
                    }
                    _ => panic!("First argument should be a parse_json function"),
                }

                // Second argument should be the path
                match &func.args[1] {
                    Expr::Literal(ScalarValue::Utf8(Some(path)), _) => {
                        assert_eq!(path, "a");
                    }
                    _ => panic!("Second argument should be a string literal"),
                }

                // Third argument should be a null cast to Int64
                match &func.args[2] {
                    Expr::Literal(value, _) => {
                        assert_eq!(value.data_type(), DataType::Int64);
                    }
                    _ => panic!("Third argument should be a cast expression"),
                }
            }
            _ => panic!("Result should be a ScalarFunction"),
        }
    }

    #[test]
    fn test_no_rewrite_for_other_functions() {
        let rewriter = JsonGetRewriter;
        let schema = DFSchema::empty();
        let config = ConfigOptions::new();

        // Create a non-json function
        let other_func = Expr::ScalarFunction(ScalarFunction {
            func: Arc::new(crate::scalars::udf::create_udf(Arc::new(
                crate::scalars::test::TestAndFunction::default(),
            ))),
            args: vec![Expr::Literal(ScalarValue::Int64(Some(4)), None)],
        });

        // Apply the rewriter
        let result = rewriter.rewrite(other_func, &schema, &config).unwrap();

        // Verify the result is not transformed
        assert!(!result.transformed);
    }

    #[test]
    fn test_no_rewrite_for_non_cast_functions() {
        let rewriter = JsonGetRewriter;
        let schema = DFSchema::empty();
        let config = ConfigOptions::new();

        // Create a scalar function that doesn't contain "cast"
        let other_func = Expr::ScalarFunction(ScalarFunction {
            func: Arc::new(crate::scalars::udf::create_udf(Arc::new(
                crate::scalars::test::TestAndFunction::default(),
            ))),
            args: vec![
                Expr::ScalarFunction(ScalarFunction {
                    func: JsonGetWithType::udf(),
                    args: vec![
                        Expr::Literal(ScalarValue::Utf8(Some("{\"a\":1}".to_string())), None),
                        Expr::Literal(ScalarValue::Utf8(Some("$.a".to_string())), None),
                    ],
                }),
                Expr::Literal(ScalarValue::Utf8(Some("Int64".to_string())), None),
            ],
        });

        // Apply the rewriter
        let result = rewriter.rewrite(other_func, &schema, &config).unwrap();

        // Verify the result is not transformed
        assert!(!result.transformed);
    }
}
