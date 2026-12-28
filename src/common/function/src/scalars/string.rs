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

//! String scalar functions

mod elt;
mod field;
mod format;
mod insert;
mod locate;
mod regexp_extract;
mod space;

pub(crate) use elt::EltFunction;
pub(crate) use field::FieldFunction;
pub(crate) use format::FormatFunction;
pub(crate) use insert::InsertFunction;
pub(crate) use locate::LocateFunction;
pub(crate) use regexp_extract::RegexpExtractFunction;
pub(crate) use space::SpaceFunction;

use datafusion_common::arrow::datatypes::DataType;
use datafusion_common::{Result, exec_err, plan_err};
use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, Signature, Volatility};
use datatypes::arrow_array::cast_string_array;
use std::fmt;

use crate::function::Function;
use crate::function_registry::FunctionRegistry;

/// Register all string functions
pub fn register_string_functions(registry: &FunctionRegistry) {
    EltFunction::register(registry);
    FieldFunction::register(registry);
    FormatFunction::register(registry);
    InsertFunction::register(registry);
    LocateFunction::register(registry);
    RegexpExtractFunction::register(registry);
    SpaceFunction::register(registry);
    registry.register_scalar(ToLowCardinality(Signature::any(1, Volatility::Immutable)));
}

/// Request dictionary grouping when the scan can supply it.
/// Use views so skipped partial aggregation can share repeated UTF-8 values.
#[derive(Debug)]
struct ToLowCardinality(Signature);

impl fmt::Display for ToLowCardinality {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("TO_LOW_CARDINALITY")
    }
}

impl Function for ToLowCardinality {
    fn name(&self) -> &str {
        "to_low_cardinality"
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        let ty = match types {
            [DataType::Dictionary(_, value)] if value.is_string() => value.as_ref(),
            [ty] if ty.is_string() || ty == &DataType::Null => ty,
            _ => return plan_err!("to_low_cardinality expects one string argument"),
        };
        match ty {
            DataType::Utf8 => Ok(DataType::Utf8View),
            _ => Ok(ty.clone()),
        }
    }

    fn signature(&self) -> &Signature {
        &self.0
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [value] = args.args.as_slice() else {
            return exec_err!("to_low_cardinality expects one string argument");
        };
        let target = args.return_field.data_type();
        match value {
            ColumnarValue::Array(array) if array.data_type() != target => Ok(ColumnarValue::Array(
                cast_string_array(array.as_ref(), target)?,
            )),
            _ => value.cast_to(target, None),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, AsArray, DictionaryArray, Int32Array, StringArray};
    use arrow_schema::Field;

    use super::*;

    #[test]
    fn test_low_cardinality_decode() -> Result<()> {
        let udf = ToLowCardinality(Signature::any(1, Volatility::Immutable));
        let long = "a repeated value longer than an inline view";
        let values = StringArray::from(vec![None, Some(""), Some(long)]);
        let buffer = values.values().clone();
        let keys = Int32Array::from(vec![Some(0), Some(1), None, Some(2), Some(2)]);
        let input: ArrayRef = Arc::new(DictionaryArray::try_new(keys, Arc::new(values))?);
        let output = udf.return_type(std::slice::from_ref(input.data_type()))?;
        assert_eq!(output, DataType::Utf8View);
        assert_eq!(udf.return_type(&[DataType::Utf8])?, output);
        for ty in [DataType::Utf8View, DataType::LargeUtf8, DataType::Null] {
            assert_eq!(udf.return_type(std::slice::from_ref(&ty))?, ty);
        }
        let result = udf
            .invoke_with_args(ScalarFunctionArgs {
                args: vec![ColumnarValue::Array(input.clone())],
                arg_fields: vec![Arc::new(Field::new(
                    "host",
                    input.data_type().clone(),
                    true,
                ))],
                number_rows: input.len(),
                return_field: Arc::new(Field::new("key", output, true)),
                config_options: Arc::default(),
            })?
            .into_array(input.len())?;
        let views = result.as_string_view();
        assert_eq!(
            views.iter().collect::<Vec<_>>(),
            [None, Some(""), None, Some(long), Some(long)]
        );
        assert!(views.data_buffers()[0].ptr_eq(&buffer));
        Ok(())
    }
}
