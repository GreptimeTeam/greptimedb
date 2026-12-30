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

use api::v1::region::compact_request;
use common_macro::admin_fn;
use common_query::error::{
    InvalidFuncArgsSnafu, MissingTableMutationHandlerSnafu, Result, UnsupportedInputDataTypeSnafu,
};
use common_telemetry::info;
use datafusion_expr::{Signature, Volatility};
use datatypes::data_type::DataType;
use datatypes::prelude::*;
use session::context::QueryContextRef;
use snafu::ensure;
use store_api::region_request::RegionCompactRequest;
use store_api::storage::RegionId;

use crate::admin::flush_compact_table::{DEFAULT_COMPACTION_PARALLELISM, parse_compact_options};
use crate::handlers::TableMutationHandlerRef;
use crate::helper::cast_u64;

macro_rules! define_region_function {
    ($name: expr, $display_name_str: expr, $display_name: ident) => {
        /// A function to $display_name
        #[admin_fn(name = $name, display_name = $display_name_str, sig_fn = signature, ret = uint64)]
        pub(crate) async fn $display_name(
            table_mutation_handler: &TableMutationHandlerRef,
            query_ctx: &QueryContextRef,
            params: &[ValueRef<'_>],
        ) -> Result<Value> {
            ensure!(
                params.len() == 1,
                InvalidFuncArgsSnafu {
                    err_msg: format!(
                        "The length of the args is not correct, expect 1, have: {}",
                        params.len()
                    ),
                }
            );

            let Some(region_id) = cast_u64(&params[0])? else {
                return UnsupportedInputDataTypeSnafu {
                    function: stringify!($display_name_str),
                    datatypes: params.iter().map(|v| v.data_type()).collect::<Vec<_>>(),
                }
                .fail();
            };

            let affected_rows = table_mutation_handler
                .$display_name(RegionId::from_u64(region_id), query_ctx.clone())
                .await?;

            Ok(Value::from(affected_rows as u64))
        }
    };
}

define_region_function!(FlushRegionFunction, flush_region, flush_region);

#[admin_fn(
    name = CompactRegionFunction,
    display_name = compact_region,
    sig_fn = compact_region_signature,
    ret = uint64
)]
pub(crate) async fn compact_region(
    table_mutation_handler: &TableMutationHandlerRef,
    query_ctx: &QueryContextRef,
    params: &[ValueRef<'_>],
) -> Result<Value> {
    let (region_id, request) = parse_compact_region_request(params, query_ctx)?;
    info!("Compact region request: {region_id} {request:?}");

    let affected_rows = table_mutation_handler
        .compact_region(region_id, request, query_ctx.clone())
        .await?;

    Ok(Value::from(affected_rows as u64))
}

fn signature() -> Signature {
    Signature::uniform(
        1,
        ConcreteDataType::numerics()
            .into_iter()
            .map(|dt| dt.as_arrow_type())
            .collect(),
        Volatility::Immutable,
    )
}

fn compact_region_signature() -> Signature {
    Signature::variadic_any(Volatility::Immutable)
}

/// Parses `compact_region` UDF parameters. This function accepts following combinations:
/// - `[<region_id>]`: only region id provided, using default compaction type: regular
/// - `[<region_id>, <type>]`: specify region id and compaction type. The compaction options will be default.
/// - `[<region_id>, <type>, <options>]`: provides both type and type-specific options, see
///   [`parse_compact_options`] for the accepted options.
fn parse_compact_region_request(
    params: &[ValueRef<'_>],
    query_ctx: &QueryContextRef,
) -> Result<(RegionId, RegionCompactRequest)> {
    ensure!(
        !params.is_empty() && params.len() <= 3,
        InvalidFuncArgsSnafu {
            err_msg: format!(
                "The length of the args is not correct, expect 1-3, have: {}",
                params.len()
            ),
        }
    );

    let Some(region_id) = cast_u64(&params[0])? else {
        return UnsupportedInputDataTypeSnafu {
            function: "compact_region",
            datatypes: params.iter().map(|v| v.data_type()).collect::<Vec<_>>(),
        }
        .fail();
    };

    let timezone = query_ctx.timezone();
    let (options, parallelism, time_range) = match params {
        [_] => (
            compact_request::Options::Regular(Default::default()),
            DEFAULT_COMPACTION_PARALLELISM,
            None,
        ),
        [_, ValueRef::String(compact_ty_str)] => {
            parse_compact_options(compact_ty_str, None, &timezone)?
        }
        [
            _,
            ValueRef::String(compact_ty_str),
            ValueRef::String(options_str),
        ] => parse_compact_options(compact_ty_str, Some(options_str), &timezone)?,
        _ => {
            return UnsupportedInputDataTypeSnafu {
                function: "compact_region",
                datatypes: params.iter().map(|v| v.data_type()).collect::<Vec<_>>(),
            }
            .fail();
        }
    };

    Ok((
        RegionId::from_u64(region_id),
        RegionCompactRequest {
            options,
            parallelism: Some(parallelism),
            time_range,
        },
    ))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::UInt64Array;
    use arrow::datatypes::{DataType, Field};
    use datafusion_expr::ColumnarValue;
    use session::context::QueryContext;

    use super::*;
    use crate::function::FunctionContext;
    use crate::function_factory::ScalarFunctionFactory;

    macro_rules! define_region_function_test {
        ($name: ident, $func: ident) => {
            paste::paste! {
                #[test]
                fn [<test_ $name _misc>]() {
                    let factory: ScalarFunctionFactory = $func::factory().into();
                    let f = factory.provide(FunctionContext::mock());
                    assert_eq!(stringify!($name), f.name());
                    assert_eq!(
                        DataType::UInt64,
                        f.return_type(&[]).unwrap()
                    );
                    assert!(matches!(f.signature(),
                                     datafusion_expr::Signature {
                                         type_signature: datafusion_expr::TypeSignature::Uniform(1, valid_types),
                                         volatility: datafusion_expr::Volatility::Immutable,
                                         ..
                                     } if valid_types == &ConcreteDataType::numerics().into_iter().map(|dt| { use datatypes::data_type::DataType; dt.as_arrow_type() }).collect::<Vec<_>>()));
                }

                #[tokio::test]
                async fn [<test_ $name _missing_table_mutation>]() {
                    let factory: ScalarFunctionFactory = $func::factory().into();
                    let provider = factory.provide(FunctionContext::default());
                    let f = provider.as_async().unwrap();

                    let func_args = datafusion::logical_expr::ScalarFunctionArgs {
                        args: vec![
                            ColumnarValue::Array(Arc::new(UInt64Array::from(vec![99]))),
                        ],
                        arg_fields: vec![
                            Arc::new(Field::new("arg_0", DataType::UInt64, false)),
                        ],
                        return_field: Arc::new(Field::new("result", DataType::UInt64, true)),
                        number_rows: 1,
                        config_options: Arc::new(datafusion_common::config::ConfigOptions::default()),
                    };
                    let result = f.invoke_async_with_args(func_args).await.unwrap_err();
                    assert_eq!(
                        "Execution error: Missing TableMutationHandler, not expected",
                        result.to_string()
                    );
                }

                #[tokio::test]
                async fn [<test_ $name>]() {
                    let factory: ScalarFunctionFactory = $func::factory().into();
                    let provider = factory.provide(FunctionContext::mock());
                    let f = provider.as_async().unwrap();

                    let func_args = datafusion::logical_expr::ScalarFunctionArgs {
                        args: vec![
                            ColumnarValue::Array(Arc::new(UInt64Array::from(vec![99]))),
                        ],
                        arg_fields: vec![
                            Arc::new(Field::new("arg_0", DataType::UInt64, false)),
                        ],
                        return_field: Arc::new(Field::new("result", DataType::UInt64, true)),
                        number_rows: 1,
                        config_options: Arc::new(datafusion_common::config::ConfigOptions::default()),
                    };
                    let result = f.invoke_async_with_args(func_args).await.unwrap();

                    match result {
                        ColumnarValue::Array(array) => {
                            let result_array = array.as_any().downcast_ref::<UInt64Array>().unwrap();
                            assert_eq!(result_array.value(0), 42u64);
                        }
                        ColumnarValue::Scalar(scalar) => {
                            assert_eq!(scalar, datafusion_common::ScalarValue::UInt64(Some(42)));
                        }
                    }
                }
            }
        };
    }

    define_region_function_test!(flush_region, FlushRegionFunction);

    fn region_id() -> u64 {
        RegionId::new(1024, 1).as_u64()
    }

    fn parse(params: &[ValueRef<'_>]) -> (RegionId, RegionCompactRequest) {
        parse_compact_region_request(params, &QueryContext::arc()).unwrap()
    }

    #[test]
    fn test_compact_region_misc() {
        let factory: ScalarFunctionFactory = CompactRegionFunction::factory().into();
        let f = factory.provide(FunctionContext::mock());
        assert_eq!("compact_region", f.name());
        assert_eq!(DataType::UInt64, f.return_type(&[]).unwrap());
        assert!(matches!(
            f.signature(),
            datafusion_expr::Signature {
                type_signature: datafusion_expr::TypeSignature::VariadicAny,
                volatility: datafusion_expr::Volatility::Immutable,
                ..
            }
        ));
    }

    #[tokio::test]
    async fn test_compact_region_missing_table_mutation() {
        let factory: ScalarFunctionFactory = CompactRegionFunction::factory().into();
        let provider = factory.provide(FunctionContext::default());
        let f = provider.as_async().unwrap();

        let func_args = datafusion::logical_expr::ScalarFunctionArgs {
            args: vec![ColumnarValue::Array(Arc::new(UInt64Array::from(vec![99])))],
            arg_fields: vec![Arc::new(Field::new("arg_0", DataType::UInt64, false))],
            return_field: Arc::new(Field::new("result", DataType::UInt64, true)),
            number_rows: 1,
            config_options: Arc::new(datafusion_common::config::ConfigOptions::default()),
        };
        let result = f.invoke_async_with_args(func_args).await.unwrap_err();
        assert_eq!(
            "Execution error: Missing TableMutationHandler, not expected",
            result.to_string()
        );
    }

    #[tokio::test]
    async fn test_compact_region() {
        let factory: ScalarFunctionFactory = CompactRegionFunction::factory().into();
        let provider = factory.provide(FunctionContext::mock());
        let f = provider.as_async().unwrap();

        let func_args = datafusion::logical_expr::ScalarFunctionArgs {
            args: vec![ColumnarValue::Array(Arc::new(UInt64Array::from(vec![99])))],
            arg_fields: vec![Arc::new(Field::new("arg_0", DataType::UInt64, false))],
            return_field: Arc::new(Field::new("result", DataType::UInt64, true)),
            number_rows: 1,
            config_options: Arc::new(datafusion_common::config::ConfigOptions::default()),
        };
        let result = f.invoke_async_with_args(func_args).await.unwrap();

        match result {
            ColumnarValue::Array(array) => {
                let result_array = array.as_any().downcast_ref::<UInt64Array>().unwrap();
                assert_eq!(result_array.value(0), 42u64);
            }
            ColumnarValue::Scalar(scalar) => {
                assert_eq!(scalar, datafusion_common::ScalarValue::UInt64(Some(42)));
            }
        }
    }

    #[test]
    fn test_parse_compact_region_request() {
        // Only region id: regular compaction with default parallelism.
        let (id, request) = parse(&[ValueRef::UInt64(region_id())]);
        assert_eq!(RegionId::new(1024, 1), id);
        assert!(matches!(
            request.options,
            compact_request::Options::Regular(_)
        ));
        assert_eq!(Some(DEFAULT_COMPACTION_PARALLELISM), request.parallelism);
        assert!(request.time_range.is_none());

        // Region id and type.
        let (id, request) = parse(&[
            ValueRef::UInt64(region_id()),
            ValueRef::String("strict_window"),
        ]);
        assert_eq!(RegionId::new(1024, 1), id);
        assert!(matches!(
            request.options,
            compact_request::Options::StrictWindow(api::v1::region::StrictWindow {
                window_seconds: 0
            })
        ));

        // Region id, type and type-specific options.
        let (id, request) = parse(&[
            ValueRef::UInt64(region_id()),
            ValueRef::String("strict_window"),
            ValueRef::String("window=3600"),
        ]);
        assert_eq!(RegionId::new(1024, 1), id);
        assert!(matches!(
            request.options,
            compact_request::Options::StrictWindow(api::v1::region::StrictWindow {
                window_seconds: 3600
            })
        ));
        assert_eq!(Some(DEFAULT_COMPACTION_PARALLELISM), request.parallelism);

        let (_, request) = parse(&[
            ValueRef::UInt64(region_id()),
            ValueRef::String("swcs"),
            ValueRef::String("window=3600,parallelism=2"),
        ]);
        assert!(matches!(
            request.options,
            compact_request::Options::StrictWindow(api::v1::region::StrictWindow {
                window_seconds: 3600
            })
        ));
        assert_eq!(Some(2), request.parallelism);
    }

    #[test]
    fn test_parse_compact_region_request_invalid() {
        // Wrong arity.
        assert!(parse_compact_region_request(&[], &QueryContext::arc()).is_err());
        assert!(
            parse_compact_region_request(
                &[
                    ValueRef::UInt64(region_id()),
                    ValueRef::String("strict_window"),
                    ValueRef::String("window=3600"),
                    ValueRef::String("parallelism=2"),
                ],
                &QueryContext::arc(),
            )
            .is_err()
        );

        // Region id is not numeric, and the type argument is not a string.
        assert!(
            parse_compact_region_request(&[ValueRef::String("public")], &QueryContext::arc())
                .is_err()
        );
        assert!(
            parse_compact_region_request(
                &[ValueRef::UInt64(region_id()), ValueRef::UInt64(1)],
                &QueryContext::arc(),
            )
            .is_err()
        );

        // A bad type string, a bad option and an unknown option.
        assert!(
            parse_compact_region_request(
                &[
                    ValueRef::UInt64(region_id()),
                    ValueRef::String("regular"),
                    ValueRef::String("abcd"),
                ],
                &QueryContext::arc(),
            )
            .is_err()
        );
        assert!(
            parse_compact_region_request(
                &[
                    ValueRef::UInt64(region_id()),
                    ValueRef::String("strict_window"),
                    ValueRef::String("window=abc"),
                ],
                &QueryContext::arc(),
            )
            .is_err()
        );
        assert!(
            parse_compact_region_request(
                &[
                    ValueRef::UInt64(region_id()),
                    ValueRef::String("strict_window"),
                    ValueRef::String("invalid_key=1"),
                ],
                &QueryContext::arc(),
            )
            .is_err()
        );
    }
}
