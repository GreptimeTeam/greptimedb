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

mod cos;
mod dot;
mod l2sq;

pub const VEC_COS_DISTANCE: &str = "vec_cos_distance";
pub const VEC_L2SQ_DISTANCE: &str = "vec_l2sq_distance";
pub const VEC_DOT_PRODUCT: &str = "vec_dot_product";

use std::borrow::Cow;
use std::fmt::Display;
use std::sync::Arc;

use datafusion::logical_expr::ColumnarValue;
use datafusion_common::{DataFusionError, Result, ScalarValue, utils};
use datafusion_expr::{ScalarFunctionArgs, Signature};
use datatypes::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BinaryViewArray, Float32Builder, new_empty_array,
};
use datatypes::arrow::datatypes::DataType;

use crate::function::Function;
use crate::helper;
use crate::scalars::vector::ensure_same_length;
use crate::scalars::vector::impl_conv::{as_veclit, binlit_as_veclit};

/// A vector literal is decoded once. Borrow binary rows from Arrow when possible.
enum DistanceInput<'a> {
    Scalar(Option<Cow<'a, [f32]>>),
    Binary(&'a BinaryArray),
    BinaryView(&'a BinaryViewArray),
    Other(&'a ArrayRef),
}

impl<'a> DistanceInput<'a> {
    fn new(value: &'a ColumnarValue) -> Result<Self> {
        Ok(match value {
            ColumnarValue::Scalar(value) => Self::Scalar(as_veclit(value)?),
            ColumnarValue::Array(array) => match array.data_type() {
                DataType::Binary => Self::Binary(array.as_binary::<i32>()),
                DataType::BinaryView => Self::BinaryView(array.as_binary_view()),
                _ => Self::Other(array),
            },
        })
    }

    fn get(&self, i: usize) -> Result<Option<Cow<'_, [f32]>>> {
        let bytes = match self {
            Self::Scalar(v) => return Ok(v.as_deref().map(Cow::Borrowed)),
            Self::Binary(a) if a.is_valid(i) => a.value(i),
            Self::BinaryView(a) if a.is_valid(i) => a.value(i),
            Self::Binary(_) | Self::BinaryView(_) => return Ok(None),
            Self::Other(a) => {
                let value = ScalarValue::try_from_array(a, i)?;
                return Ok(as_veclit(&value)?.map(|v| Cow::Owned(v.into_owned())));
            }
        };
        Ok(Some(binlit_as_veclit(bytes)?))
    }
}

fn calculate_distance(
    name: &str,
    args: ScalarFunctionArgs,
    metric: impl Fn(&[f32], &[f32]) -> f32,
) -> Result<ColumnarValue> {
    let [lhs, rhs] = utils::take_function_args(name, &args.args)?;
    let distance = |lhs: Option<&[f32]>, rhs: Option<&[f32]>| {
        let (Some(a), Some(b)) = (lhs, rhs) else {
            return Ok(None);
        };
        if a.len() != b.len() {
            return Err(DataFusionError::Execution(format!(
                "vectors length not match: {name}"
            )));
        }
        Ok(Some(metric(a, b)))
    };
    if let (ColumnarValue::Scalar(a), ColumnarValue::Scalar(b)) = (lhs, rhs) {
        let value = distance(as_veclit(a)?.as_deref(), as_veclit(b)?.as_deref())?;
        return Ok(ColumnarValue::Scalar(ScalarValue::Float32(value)));
    }

    let len = ensure_same_length(&[lhs, rhs])?;
    if len == 0 {
        return Ok(ColumnarValue::Array(new_empty_array(
            args.return_field.data_type(),
        )));
    }
    let lhs = DistanceInput::new(lhs)?;
    let rhs = DistanceInput::new(rhs)?;
    let mut result = Float32Builder::with_capacity(len);
    for i in 0..len {
        // Decode both inputs even when the other is null.
        result.append_option(distance(lhs.get(i)?.as_deref(), rhs.get(i)?.as_deref())?);
    }
    Ok(ColumnarValue::Array(Arc::new(result.finish())))
}

macro_rules! define_distance_function {
    ($StructName:ident, $display_name:expr, $similarity_method:path) => {
        /// A function calculates the distance between two vectors.

        #[derive(Debug, Clone)]
        pub(crate) struct $StructName {
            signature: Signature,
        }

        impl Default for $StructName {
            fn default() -> Self {
                Self {
                    signature: helper::one_of_sigs2(
                        vec![
                            DataType::Utf8,
                            DataType::Utf8View,
                            DataType::Binary,
                            DataType::BinaryView,
                        ],
                        vec![
                            DataType::Utf8,
                            DataType::Utf8View,
                            DataType::Binary,
                            DataType::BinaryView,
                        ],
                    ),
                }
            }
        }

        impl Function for $StructName {
            fn name(&self) -> &str {
                $display_name
            }

            fn return_type(&self, _: &[DataType]) -> datafusion_common::Result<DataType> {
                Ok(DataType::Float32)
            }

            fn signature(&self) -> &Signature {
                &self.signature
            }

            fn invoke_with_args(
                &self,
                args: ScalarFunctionArgs,
            ) -> datafusion_common::Result<ColumnarValue> {
                calculate_distance(self.name(), args, $similarity_method)
            }
        }

        impl Display for $StructName {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "{}", $display_name.to_ascii_uppercase())
            }
        }
    };
}

define_distance_function!(CosDistanceFunction, VEC_COS_DISTANCE, cos::cos);
define_distance_function!(L2SqDistanceFunction, VEC_L2SQ_DISTANCE, l2sq::l2sq);
define_distance_function!(DotProductFunction, VEC_DOT_PRODUCT, dot::dot);

#[cfg(test)]
mod tests {
    use arrow_schema::Field;
    use datafusion::arrow::array::{Float32Array, StringViewArray};
    use datafusion::arrow::datatypes::Float32Type;
    use datafusion_common::config::ConfigOptions;

    use super::*;
    use crate::scalars::vector::impl_conv::veclit_to_binlit;

    fn dot(lhs: ColumnarValue, rhs: ColumnarValue) -> Result<ColumnarValue> {
        let number_rows = ensure_same_length(&[&lhs, &rhs])?;
        DotProductFunction::default().invoke_with_args(ScalarFunctionArgs {
            args: vec![lhs, rhs],
            arg_fields: vec![],
            number_rows,
            return_field: Arc::new(Field::new("x", DataType::Float32, true)),
            config_options: Arc::default(),
        })
    }

    #[test]
    fn test_distance_binary_views_and_unaligned_rows() {
        let bytes = veclit_to_binlit(&[1.0, 2.0, 3.0, 4.0]);
        // Slicing past a one-byte value leaves the next vector unaligned.
        let binary = BinaryArray::from(vec![Some(&[0][..]), Some(&bytes), None, Some(&bytes)]);
        let column = ColumnarValue::Array(Arc::new(binary.slice(1, 3)));
        let views = BinaryViewArray::from(vec![Some(bytes.as_slice()), Some(&bytes), None]);
        let other = ColumnarValue::Array(Arc::new(views));
        let scalar = ColumnarValue::Scalar(ScalarValue::Utf8(Some("[1,2,3,4]".into())));

        for (lhs, rhs) in [
            (column.clone(), scalar.clone()),
            (scalar.clone(), column.clone()),
        ] {
            let result = dot(lhs, rhs).unwrap().into_array(3).unwrap();
            assert_eq!(
                result.as_primitive::<Float32Type>(),
                &Float32Array::from(vec![Some(30.0), None, Some(30.0)])
            );
        }
        let result = dot(column, other).unwrap().into_array(3).unwrap();
        assert_eq!(
            result.as_primitive::<Float32Type>(),
            &Float32Array::from(vec![Some(30.0), None, None])
        );
        assert!(matches!(
            dot(scalar.clone(), scalar).unwrap(),
            ColumnarValue::Scalar(ScalarValue::Float32(Some(30.0)))
        ));
    }

    #[test]
    fn test_distance_decodes_invalid_binary_beside_null() {
        let invalid = ColumnarValue::Array(Arc::new(BinaryViewArray::from(vec![&[1, 2, 3][..]])));
        let null = ColumnarValue::Scalar(ScalarValue::Binary(None));
        let err = dot(null, invalid).unwrap_err();
        assert!(
            err.to_string()
                .contains("Invalid binary length of vector: 3")
        );
    }

    fn test_invoke(func: &dyn Function, args: &[ArrayRef]) -> datafusion_common::Result<ArrayRef> {
        let number_rows = args[0].len();
        let args = ScalarFunctionArgs {
            args: args
                .iter()
                .map(|x| ColumnarValue::Array(x.clone()))
                .collect::<Vec<_>>(),
            arg_fields: vec![],
            number_rows,
            return_field: Arc::new(Field::new("x", DataType::Float32, false)),
            config_options: Arc::new(ConfigOptions::new()),
        };
        func.invoke_with_args(args)
            .and_then(|x| x.to_array(number_rows))
    }

    #[test]
    fn test_distance_string_string() {
        let funcs = [
            Box::new(CosDistanceFunction::default()) as Box<dyn Function>,
            Box::new(L2SqDistanceFunction::default()) as Box<dyn Function>,
            Box::new(DotProductFunction::default()) as Box<dyn Function>,
        ];

        for func in funcs {
            let vec1: ArrayRef = Arc::new(StringViewArray::from(vec![
                Some("[0.0, 1.0]"),
                Some("[1.0, 0.0]"),
                None,
                Some("[1.0, 0.0]"),
            ]));
            let vec2: ArrayRef = Arc::new(StringViewArray::from(vec![
                Some("[0.0, 1.0]"),
                Some("[0.0, 1.0]"),
                Some("[0.0, 1.0]"),
                None,
            ]));

            let result = test_invoke(func.as_ref(), &[vec1.clone(), vec2.clone()]).unwrap();
            let result = result.as_primitive::<Float32Type>();

            assert!(!result.is_null(0));
            assert!(!result.is_null(1));
            assert!(result.is_null(2));
            assert!(result.is_null(3));

            let result = test_invoke(func.as_ref(), &[vec2, vec1]).unwrap();
            let result = result.as_primitive::<Float32Type>();

            assert!(!result.is_null(0));
            assert!(!result.is_null(1));
            assert!(result.is_null(2));
            assert!(result.is_null(3));
        }
    }

    #[test]
    fn test_distance_binary_binary() {
        let funcs = [
            Box::new(CosDistanceFunction::default()) as Box<dyn Function>,
            Box::new(L2SqDistanceFunction::default()) as Box<dyn Function>,
            Box::new(DotProductFunction::default()) as Box<dyn Function>,
        ];

        for func in funcs {
            let vec1: ArrayRef = Arc::new(BinaryArray::from_iter(vec![
                Some(vec![0, 0, 0, 0, 0, 0, 128, 63]),
                Some(vec![0, 0, 128, 63, 0, 0, 0, 0]),
                None,
                Some(vec![0, 0, 128, 63, 0, 0, 0, 0]),
            ]));
            let vec2: ArrayRef = Arc::new(BinaryArray::from_iter(vec![
                // [0.0, 1.0]
                Some(vec![0, 0, 0, 0, 0, 0, 128, 63]),
                Some(vec![0, 0, 0, 0, 0, 0, 128, 63]),
                Some(vec![0, 0, 0, 0, 0, 0, 128, 63]),
                None,
            ]));

            let result = test_invoke(func.as_ref(), &[vec1.clone(), vec2.clone()]).unwrap();
            let result = result.as_primitive::<Float32Type>();

            assert!(!result.is_null(0));
            assert!(!result.is_null(1));
            assert!(result.is_null(2));
            assert!(result.is_null(3));

            let result = test_invoke(func.as_ref(), &[vec2, vec1]).unwrap();
            let result = result.as_primitive::<Float32Type>();

            assert!(!result.is_null(0));
            assert!(!result.is_null(1));
            assert!(result.is_null(2));
            assert!(result.is_null(3));
        }
    }

    #[test]
    fn test_distance_string_binary() {
        let funcs = [
            Box::new(CosDistanceFunction::default()) as Box<dyn Function>,
            Box::new(L2SqDistanceFunction::default()) as Box<dyn Function>,
            Box::new(DotProductFunction::default()) as Box<dyn Function>,
        ];

        for func in funcs {
            let vec1: ArrayRef = Arc::new(StringViewArray::from(vec![
                Some("[0.0, 1.0]"),
                Some("[1.0, 0.0]"),
                None,
                Some("[1.0, 0.0]"),
            ]));
            let vec2: ArrayRef = Arc::new(BinaryArray::from_iter(vec![
                // [0.0, 1.0]
                Some(vec![0, 0, 0, 0, 0, 0, 128, 63]),
                Some(vec![0, 0, 0, 0, 0, 0, 128, 63]),
                Some(vec![0, 0, 0, 0, 0, 0, 128, 63]),
                None,
            ]));

            let result = test_invoke(func.as_ref(), &[vec1.clone(), vec2.clone()]).unwrap();
            let result = result.as_primitive::<Float32Type>();

            assert!(!result.is_null(0));
            assert!(!result.is_null(1));
            assert!(result.is_null(2));
            assert!(result.is_null(3));

            let result = test_invoke(func.as_ref(), &[vec2, vec1]).unwrap();
            let result = result.as_primitive::<Float32Type>();

            assert!(!result.is_null(0));
            assert!(!result.is_null(1));
            assert!(result.is_null(2));
            assert!(result.is_null(3));
        }
    }

    #[test]
    fn test_invalid_vector_length() {
        let funcs = [
            Box::new(CosDistanceFunction::default()) as Box<dyn Function>,
            Box::new(L2SqDistanceFunction::default()) as Box<dyn Function>,
            Box::new(DotProductFunction::default()) as Box<dyn Function>,
        ];

        for func in funcs {
            let vec1: ArrayRef = Arc::new(StringViewArray::from(vec!["[1.0]"]));
            let vec2: ArrayRef = Arc::new(StringViewArray::from(vec!["[1.0, 1.0]"]));
            let result = test_invoke(func.as_ref(), &[vec1, vec2]);
            assert!(result.is_err());

            let vec1: ArrayRef = Arc::new(BinaryArray::from_iter_values(vec![vec![0, 0, 128, 63]]));
            let vec2: ArrayRef = Arc::new(BinaryArray::from_iter_values(vec![vec![
                0, 0, 128, 63, 0, 0, 0, 64,
            ]]));
            let result = test_invoke(func.as_ref(), &[vec1, vec2]);
            assert!(result.is_err());
        }
    }
}
