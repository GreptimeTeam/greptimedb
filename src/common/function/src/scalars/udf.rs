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

use std::fmt::{Debug, Formatter};
use std::hash::{Hash, Hasher};

use datafusion::arrow::datatypes::DataType;
use datafusion::logical_expr::{ScalarFunctionArgs, ScalarUDFImpl};
use datafusion_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion_expr::{Expr, ExpressionPlacement, ScalarUDF};

use crate::function::FunctionRef;

struct ScalarUdf {
    function: FunctionRef,
    placement: ExpressionPlacement,
}

impl Debug for ScalarUdf {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScalarUdf")
            .field("function", &self.function.name())
            .finish()
    }
}

impl PartialEq for ScalarUdf {
    fn eq(&self, other: &Self) -> bool {
        // Identity first: many unrelated functions share one signature (for
        // example `Signature::any(1, Immutable)`), and DataFusion compares
        // expressions (and therefore `ScalarUDF`s) structurally, so matching on
        // the signature alone makes different functions interchangeable and
        // corrupts planning (see `rebase_expr`).
        self.placement == other.placement
            && self.function.name() == other.function.name()
            && self.function.signature() == other.function.signature()
    }
}

impl Eq for ScalarUdf {}

impl Hash for ScalarUdf {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.function.name().hash(state);
        self.function.signature().hash(state);
    }
}

impl ScalarUDFImpl for ScalarUdf {
    fn name(&self) -> &str {
        self.function.name()
    }

    fn placement(&self, _args: &[ExpressionPlacement]) -> ExpressionPlacement {
        self.placement
    }

    fn aliases(&self) -> &[String] {
        self.function.aliases()
    }

    fn simplify(
        &self,
        args: Vec<Expr>,
        _info: &SimplifyContext,
    ) -> datafusion_common::Result<ExprSimplifyResult> {
        self.function.simplify(args)
    }

    fn signature(&self) -> &datafusion_expr::Signature {
        self.function.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> datafusion_common::Result<DataType> {
        self.function.return_type(arg_types)
    }

    fn return_field_from_args(
        &self,
        args: datafusion_expr::ReturnFieldArgs,
    ) -> datafusion_common::Result<arrow_schema::FieldRef> {
        self.function.return_field_from_args(args)
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion_common::Result<datafusion_expr::ColumnarValue> {
        self.function.invoke_with_args(args)
    }
}

/// Create a ScalarUdf from function, query context and state.
pub fn create_udf(function: FunctionRef) -> ScalarUDF {
    create_udf_with_placement(function, ExpressionPlacement::KeepInPlace)
}

pub(super) fn create_udf_with_placement(
    function: FunctionRef,
    placement: ExpressionPlacement,
) -> ScalarUDF {
    ScalarUDF::new_from_impl(ScalarUdf {
        function,
        placement,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use common_query::prelude::ScalarValue;
    use datafusion::arrow::array::BooleanArray;
    use datafusion_common::arrow::array::AsArray;
    use datafusion_common::arrow::datatypes::DataType as ArrowDataType;
    use datafusion_common::config::ConfigOptions;
    use datatypes::arrow::datatypes::Field;
    use datatypes::data_type::{ConcreteDataType, DataType};

    use super::*;
    use crate::function::Function;
    use crate::scalars::test::TestAndFunction;

    #[test]
    fn test_create_udf() {
        let f = Arc::new(TestAndFunction::default());

        let args = ScalarFunctionArgs {
            args: vec![
                datafusion_expr::ColumnarValue::Array(Arc::new(BooleanArray::from(vec![
                    true, true, true,
                ]))),
                datafusion_expr::ColumnarValue::Array(Arc::new(BooleanArray::from(vec![
                    true, false, true,
                ]))),
            ],
            arg_fields: vec![],
            number_rows: 3,
            return_field: Arc::new(Field::new("x", ArrowDataType::Boolean, true)),
            config_options: Arc::new(Default::default()),
        };

        let result = f
            .invoke_with_args(args)
            .and_then(|x| x.to_array(3))
            .unwrap();
        let vector = result.as_boolean();
        assert_eq!(3, vector.len());

        assert!(vector.value(0));
        assert!(!vector.value(1));
        assert!(vector.value(2));

        // create a udf and test it again
        let udf = create_udf(f);

        assert_eq!("test_and", udf.name());
        assert_eq!(
            ConcreteDataType::boolean_datatype(),
            udf.return_type(&[])
                .map(|x| ConcreteDataType::from_arrow_type(&x))
                .unwrap()
        );

        let args = vec![
            datafusion_expr::ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))),
            datafusion_expr::ColumnarValue::Array(Arc::new(BooleanArray::from(vec![
                true, false, false, true,
            ]))),
        ];

        let arg_fields = vec![
            Arc::new(Field::new("a", args[0].data_type(), false)),
            Arc::new(Field::new("b", args[1].data_type(), false)),
        ];
        let return_field = Arc::new(Field::new(
            "x",
            ConcreteDataType::boolean_datatype().as_arrow_type(),
            false,
        ));
        let args = ScalarFunctionArgs {
            args,
            arg_fields,
            number_rows: 4,
            return_field,
            config_options: Arc::new(ConfigOptions::default()),
        };
        match udf.invoke_with_args(args).unwrap() {
            datafusion_expr::ColumnarValue::Array(x) => {
                let x = x.as_any().downcast_ref::<BooleanArray>().unwrap();
                assert_eq!(x.len(), 4);
                assert_eq!(
                    x.iter().flatten().collect::<Vec<bool>>(),
                    vec![true, false, false, true]
                );
            }
            _ => unreachable!(),
        }
    }
}
