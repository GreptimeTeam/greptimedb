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

use std::sync::{Arc, LazyLock};

use arrow::array::{ArrayRef, BinaryViewArray, BooleanArray, new_null_array};
use arrow::buffer::NullBuffer;
use arrow::compute;
use arrow_schema::Field;
pub use common_query::json_get::{json_object_path, parse_json_get_path};
use datafusion_common::arrow::array::{
    Array, AsArray, BinaryViewBuilder, BooleanBuilder, Float64Builder, StringViewBuilder,
};
use datafusion_common::arrow::datatypes::DataType;
use datafusion_common::{
    DataFusionError, Result, ScalarValue, exec_datafusion_err, exec_err, plan_err,
};
use datafusion_expr::{
    ColumnarValue, ExpressionPlacement, ScalarFunctionArgs, ScalarUDF, Signature, Volatility,
};
use datatypes::extension::json::is_json2_extension_type;
use datatypes::vectors::json::array::JsonArray;
use derive_more::Display;

use crate::function::{Function, extract_args};
use crate::helper;
use crate::scalars::udf::{create_udf, create_udf_with_placement};

trait JsonGetResultBuilder {
    fn append_value(&mut self, value: &[u8]) -> Result<()>;

    fn append_null(&mut self);

    fn build(&mut self) -> ArrayRef;
}

fn result_builder(len: usize, with_type: &DataType) -> Result<Box<dyn JsonGetResultBuilder>> {
    let builder = match with_type {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Box::new(StringResultBuilder {
            inner: StringViewBuilder::with_capacity(len),
        })
            as Box<dyn JsonGetResultBuilder>,
        DataType::Float64 => Box::new(FloatResultBuilder(Float64Builder::with_capacity(len))),
        DataType::Boolean => Box::new(BoolResultBuilder(BooleanBuilder::with_capacity(len))),
        t => {
            return exec_err!("json_get with unknown type {t}");
        }
    };
    Ok(builder)
}

// TODO: refactor this to StringLikeArrayBuilder from Arrow 57
struct StringResultBuilder {
    inner: StringViewBuilder,
}

impl JsonGetResultBuilder for StringResultBuilder {
    fn append_value(&mut self, value: &[u8]) -> Result<()> {
        self.inner
            .append_option(jsonb::RawJsonb::new(value).to_str().ok());
        Ok(())
    }

    fn append_null(&mut self) {
        self.inner.append_null();
    }

    fn build(&mut self) -> ArrayRef {
        Arc::new(self.inner.finish())
    }
}

impl JsonGetResultBuilder for BinaryViewBuilder {
    fn append_value(&mut self, value: &[u8]) -> Result<()> {
        BinaryViewBuilder::append_value(self, value);
        Ok(())
    }

    fn append_null(&mut self) {
        BinaryViewBuilder::append_null(self);
    }

    fn build(&mut self) -> ArrayRef {
        Arc::new(self.finish())
    }
}

#[derive(Default, Display, Debug)]
#[display("{}", Self::NAME.to_ascii_uppercase())]
pub struct JsonGetString(JsonGetWithType);

impl JsonGetString {
    pub const NAME: &'static str = "json_get_string";
}

impl Function for JsonGetString {
    fn name(&self) -> &str {
        Self::NAME
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8View)
    }

    fn signature(&self) -> &Signature {
        &self.0.signature
    }

    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        args.args
            .push(ColumnarValue::Scalar(ScalarValue::Utf8View(None)));
        self.0.invoke_with_args(args)
    }
}

#[derive(Default, Display, Debug)]
#[display("{}", Self::NAME.to_ascii_uppercase())]
pub struct JsonGetInt(JsonGetWithType);

impl JsonGetInt {
    pub const NAME: &'static str = "json_get_int";
}

impl Function for JsonGetInt {
    fn name(&self) -> &str {
        Self::NAME
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Int64)
    }

    fn signature(&self) -> &Signature {
        &self.0.signature
    }

    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        args.args
            .push(ColumnarValue::Scalar(ScalarValue::Int64(None)));
        self.0.invoke_with_args(args)
    }
}

struct FloatResultBuilder(Float64Builder);

impl JsonGetResultBuilder for FloatResultBuilder {
    fn append_value(&mut self, value: &[u8]) -> Result<()> {
        self.0
            .append_option(jsonb::RawJsonb::new(value).to_f64().ok());
        Ok(())
    }

    fn append_null(&mut self) {
        self.0.append_null();
    }

    fn build(&mut self) -> ArrayRef {
        Arc::new(self.0.finish())
    }
}

#[derive(Default, Display, Debug)]
#[display("{}", Self::NAME.to_ascii_uppercase())]
pub struct JsonGetFloat(JsonGetWithType);

impl JsonGetFloat {
    pub const NAME: &'static str = "json_get_float";
}

impl Function for JsonGetFloat {
    fn name(&self) -> &str {
        Self::NAME
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Float64)
    }

    fn signature(&self) -> &Signature {
        &self.0.signature
    }

    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        args.args
            .push(ColumnarValue::Scalar(ScalarValue::Float64(None)));
        self.0.invoke_with_args(args)
    }
}

struct BoolResultBuilder(BooleanBuilder);

impl JsonGetResultBuilder for BoolResultBuilder {
    fn append_value(&mut self, value: &[u8]) -> Result<()> {
        self.0
            .append_option(jsonb::RawJsonb::new(value).to_bool().ok());
        Ok(())
    }

    fn append_null(&mut self) {
        self.0.append_null();
    }

    fn build(&mut self) -> ArrayRef {
        Arc::new(self.0.finish())
    }
}

#[derive(Default, Display, Debug)]
#[display("{}", Self::NAME.to_ascii_uppercase())]
pub struct JsonGetBool(JsonGetWithType);

impl JsonGetBool {
    pub const NAME: &'static str = "json_get_bool";
}

impl Function for JsonGetBool {
    fn name(&self) -> &str {
        Self::NAME
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn signature(&self) -> &Signature {
        &self.0.signature
    }

    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        args.args
            .push(ColumnarValue::Scalar(ScalarValue::Boolean(None)));
        self.0.invoke_with_args(args)
    }
}

fn jsonb_get(
    jsons: &BinaryViewArray,
    path: &str,
    builder: &mut dyn JsonGetResultBuilder,
) -> Result<()> {
    let json_path = parse_json_get_path(path)
        .map_err(|e| exec_datafusion_err!("Invalid JSONPath {path:?}: {e}"))?;
    let size = jsons.len();
    for i in 0..size {
        if jsons.is_null(i) {
            builder.append_null();
            continue;
        }
        let value = jsonb::RawJsonb::new(jsons.value(i))
            .select_value_by_path(&json_path)
            .map_err(|e| exec_datafusion_err!("Failed to evaluate JSONPath {path:?}: {e}"))?;
        if let Some(value) = value {
            builder.append_value(value.as_ref())?;
        } else {
            builder.append_null();
        }
    }
    Ok(())
}

fn project_json(array: &ArrayRef, target: &DataType, is_json2: bool) -> Result<ArrayRef> {
    let json = JsonArray::from(array);
    let result = if is_json2 {
        json.project_to_json2(target)
    } else {
        json.project_to(target)
    };
    result.map_err(|e| exec_datafusion_err!("{e}"))
}

fn json_struct_get(
    array: &ArrayRef,
    path: &str,
    with_type: &DataType,
    is_json2: bool,
) -> Result<ArrayRef> {
    let Some(segments) = json_object_path(path)? else {
        return exec_err!("JSONPath {path:?} is not supported for Struct input");
    };

    let mut curr = Arc::clone(array);
    let mut parent_nulls = None;

    for (idx, segment) in segments.iter().enumerate() {
        if curr.data_type().is_binary() {
            curr = apply_parent_nulls(curr, parent_nulls.take())?;
            let target = nested_projection_type(&segments[idx..], with_type);
            curr = project_json(&curr, &target, is_json2)?;
        }

        let Some(json) = curr.as_struct_opt() else {
            return exec_err!("unknown JSON array datatype: {}", curr.data_type());
        };
        let Some(child) = json.column_by_name(segment) else {
            return Ok(new_null_array(with_type, array.len()));
        };
        if json.null_count() != 0 {
            parent_nulls = NullBuffer::union(parent_nulls.as_ref(), json.nulls());
        }
        curr = Arc::clone(child);
    }

    let curr = apply_parent_nulls(curr, parent_nulls)?;
    if curr.data_type() == with_type {
        Ok(curr)
    } else {
        project_json(&curr, with_type, is_json2)
    }
}

/// Masks only the selected leaf, preserving the values shared by dictionary batches.
fn apply_parent_nulls(array: ArrayRef, parent: Option<NullBuffer>) -> Result<ArrayRef> {
    let Some(parent) = parent else {
        return Ok(array);
    };
    Ok(compute::nullif(
        array.as_ref(),
        &BooleanArray::from(!parent.inner()),
    )?)
}

/// Builds a nested struct type for projecting the remaining JSON path.
///
/// For example, path `["a", "b"]` with an `Int64` leaf produces
/// `Struct<a: Struct<b: Int64>>`.
fn nested_projection_type(path: &[String], leaf_type: &DataType) -> DataType {
    path.iter()
        .rev()
        .fold(leaf_type.clone(), |data_type, name| {
            DataType::Struct(vec![Arc::new(Field::new(name.as_str(), data_type, true))].into())
        })
}

/// This function is mostly called as `json_get(value, 'attr')::type` and rewritten by
/// `json_get_rewriter::JsonGetRewriter` to `json_get(value, 'attr', NULL::type)`. So we
/// use the third argument's type to determine the return type.
#[derive(Debug, Display)]
#[display("{}", Self::NAME.to_ascii_uppercase())]
pub struct JsonGetWithType {
    signature: Signature,
}

impl JsonGetWithType {
    pub const NAME: &'static str = common_query::json_get::NAME;

    pub fn udf() -> Arc<ScalarUDF> {
        static UDF: LazyLock<Arc<ScalarUDF>> =
            LazyLock::new(|| Arc::new(create_udf(Arc::new(JsonGetWithType::default()))));
        Arc::clone(&UDF)
    }

    /// Used after the optimizer has checked that this extraction can move to its input.
    pub fn pushdown_udf() -> Arc<ScalarUDF> {
        static UDF: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| {
            Arc::new(create_udf_with_placement(
                Arc::new(JsonGetWithType::default()),
                ExpressionPlacement::MoveTowardsLeafNodes,
            ))
        });
        Arc::clone(&UDF)
    }
}

impl Default for JsonGetWithType {
    fn default() -> Self {
        Self {
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }
}

// A dictionary is a physical choice made after planning, never a JSON type hint.
fn contains_dictionary(ty: &DataType) -> bool {
    match ty {
        DataType::Dictionary(_, _) => true,
        DataType::Struct(fields) => fields
            .iter()
            .any(|field| contains_dictionary(field.data_type())),
        DataType::List(field)
        | DataType::ListView(field)
        | DataType::LargeList(field)
        | DataType::LargeListView(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => contains_dictionary(field.data_type()),
        _ => false,
    }
}

impl Function for JsonGetWithType {
    fn name(&self) -> &str {
        Self::NAME
    }

    fn return_type(&self, _input_types: &[DataType]) -> datafusion_common::Result<DataType> {
        Err(DataFusionError::Internal(
            "This method isn't meant to be called".to_string(),
        ))
    }

    fn return_field_from_args(
        &self,
        args: datafusion_expr::ReturnFieldArgs<'_>,
    ) -> datafusion_common::Result<Arc<Field>> {
        let ty = match args.arg_fields.get(2).map(|f| f.data_type()) {
            Some(ty) if contains_dictionary(ty) => {
                return plan_err!("json_get does not accept a dictionary return type hint");
            }
            None | Some(DataType::Utf8 | DataType::LargeUtf8) => DataType::Utf8View,
            Some(ty) => ty.clone(),
        };
        Ok(Arc::new(Field::new(self.name(), ty, true)))
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion_common::Result<ColumnarValue> {
        let args_len = args.args.len();
        if args_len != 2 && args_len != 3 {
            return exec_err!("json_get expects 2 or 3 arguments, got {args_len}");
        }

        let arg0 = args.args[0].to_array(args.number_rows)?;
        let len = arg0.len();

        let path = if let ColumnarValue::Scalar(path) = &args.args[1]
            && let Some(Some(path)) = path.try_as_str()
        {
            path
        } else {
            return exec_err!(
                r#"json_get expects a string literal "path" argument, got {}"#,
                args.args[1]
            );
        };

        let with_type = args.return_field.data_type();
        let is_json2 = args.arg_fields.first().is_some_and(is_json2_extension_type);
        let result = match arg0.data_type() {
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
                let arg0 = compute::cast(&arg0, &DataType::BinaryView)?;

                // Share integer conversion with JSON2: truncate floats and reject decimal strings.
                if is_json2
                    || matches!(
                        with_type,
                        DataType::Int64 | DataType::UInt64 | DataType::Binary
                    )
                {
                    let mut builder = BinaryViewBuilder::with_capacity(len);
                    jsonb_get(arg0.as_binary_view(), path, &mut builder)?;
                    let selected = builder.build();
                    if !is_json2 && with_type == &DataType::Binary {
                        // Legacy JSON already carries JSONB. JSON2 must still map an
                        // explicit JSON null to SQL NULL, just like a projected leaf.
                        compute::cast(&selected, with_type)?
                    } else {
                        project_json(&selected, with_type, is_json2)?
                    }
                } else {
                    let mut builder = result_builder(len, with_type)?;
                    jsonb_get(arg0.as_binary_view(), path, builder.as_mut())?;
                    builder.build()
                }
            }
            DataType::Struct(_) => json_struct_get(&arg0, path, with_type, is_json2)?,
            _ => {
                return exec_err!("JSON_GET not supported argument type {}", arg0.data_type());
            }
        };

        Ok(ColumnarValue::Array(result))
    }
}

/// Get the object from JSON value by path.
#[derive(Display, Debug)]
#[display("{}", Self::NAME.to_ascii_uppercase())]
pub(super) struct JsonGetObject {
    signature: Signature,
}

impl JsonGetObject {
    const NAME: &'static str = "json_get_object";
}

impl Default for JsonGetObject {
    fn default() -> Self {
        Self {
            signature: helper::one_of_sigs2(
                vec![
                    DataType::Binary,
                    DataType::LargeBinary,
                    DataType::BinaryView,
                ],
                vec![DataType::UInt8, DataType::LargeUtf8, DataType::Utf8View],
            ),
        }
    }
}

impl Function for JsonGetObject {
    fn name(&self) -> &str {
        Self::NAME
    }

    fn return_type(&self, _: &[DataType]) -> datafusion_common::Result<DataType> {
        Ok(DataType::BinaryView)
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion_common::Result<ColumnarValue> {
        let [arg0, arg1] = extract_args(self.name(), &args)?;
        let arg0 = compute::cast(&arg0, &DataType::BinaryView)?;
        let jsons = arg0.as_binary_view();
        let arg1 = compute::cast(&arg1, &DataType::Utf8View)?;
        let paths = arg1.as_string_view();

        let len = jsons.len();
        let mut builder = BinaryViewBuilder::with_capacity(len);

        for i in 0..len {
            let json = jsons.is_valid(i).then(|| jsons.value(i));
            let path = paths.is_valid(i).then(|| paths.value(i));
            let result = if let (Some(json), Some(path)) = (json, path) {
                let result = jsonb::jsonpath::parse_json_path(path.as_bytes()).and_then(|path| {
                    let Some(value) = jsonb::RawJsonb::new(json).select_value_by_path(&path)?
                    else {
                        return Ok(None);
                    };
                    value
                        .as_raw()
                        .is_object()
                        .map(|is_object| is_object.then(|| value.to_vec()))
                });
                result.map_err(|e| DataFusionError::Execution(e.to_string()))?
            } else {
                None
            };
            builder.append_option(result);
        }

        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{BooleanArray, DictionaryArray, Int64Array, StructArray, UInt16Array};
    use arrow::datatypes::UInt16Type;
    use arrow_schema::{Field, Fields};
    use datafusion_common::ScalarValue;
    use datafusion_common::arrow::array::{BinaryArray, BinaryViewArray, StringArray};
    use datafusion_common::arrow::datatypes::{Float64Type, Int64Type};
    use datatypes::data_type::ConcreteDataType;
    use datatypes::extension::json::{
        JSON2_REMAINDER_FIELD_NAME, Json2ExtensionType, JsonMetadata,
    };
    use datatypes::json::JsonSettings;
    use datatypes::schema::ColumnSchema;
    use datatypes::types::json_type::JsonNativeType;
    use datatypes::types::parse_string_to_jsonb;
    use serde_json::{Value, json};

    use super::*;

    #[test]
    fn dictionary_hint_in_json_container() {
        let dict = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
        let list = DataType::List(Arc::new(Field::new("item", dict, true)));
        let object = DataType::Struct(vec![Field::new("events", list, true)].into());
        assert!(contains_dictionary(&object));
        assert!(!contains_dictionary(&DataType::Utf8View));
    }

    #[test]
    fn nested_parent_nulls_preserve_dictionary_values() -> Result<()> {
        let leaf: ArrayRef = Arc::new(DictionaryArray::try_new(
            UInt16Array::from(vec![Some(0), Some(0), Some(0), None]),
            Arc::new(StringArray::from(vec!["post"])),
        )?);

        let wrap = |name: &str, child: ArrayRef, validity: Vec<bool>| -> Result<ArrayRef> {
            Ok(Arc::new(StructArray::try_new(
                vec![Field::new(name, child.data_type().clone(), true)].into(),
                vec![child],
                Some(NullBuffer::from(validity)),
            )?))
        };
        for child in [
            Arc::clone(&leaf),
            compute::cast(&leaf, &DataType::Utf8View)?,
        ] {
            let is_dictionary = child.data_type() == leaf.data_type();
            let event = wrap("kind", child, vec![true, true, false, true])?;
            let payload = wrap("event", event, vec![true, false, true, true])?;
            let plain = json_struct_get(&payload, "$.event.kind", &DataType::Utf8View, false)?;
            assert_eq!(
                plain.as_string_view().iter().collect::<Vec<_>>(),
                [Some("post"), None, None, None]
            );
            if is_dictionary {
                let result = json_struct_get(&payload, "$.event.kind", leaf.data_type(), false)?;
                let dictionary = result.as_dictionary::<UInt16Type>();
                assert_eq!(
                    dictionary.keys().iter().collect::<Vec<_>>(),
                    [Some(0), None, None, None]
                );
                let original = leaf.as_dictionary::<UInt16Type>();
                assert!(dictionary.keys().values().ptr_eq(original.keys().values()));
                let values = dictionary.values().as_string::<i32>();
                let source = original.values().as_string::<i32>();
                assert!(values.values().ptr_eq(source.values()));
                assert!(values.offsets().inner().ptr_eq(source.offsets().inner()));
            }
        }
        Ok(())
    }

    #[test]
    fn test_json_get_int_conversion() -> Result<()> {
        let cases = [
            ("1", Some(1)),
            ("1.0", Some(1)),
            ("1.5", Some(1)),
            ("-1.5", Some(-1)),
            ("9223372036854775807", Some(i64::MAX)),
            ("-9223372036854775808", Some(i64::MIN)),
            ("18446744073709551615", None),
            (r#""42""#, Some(42)),
            (r#""1.5""#, None),
            ("true", Some(1)),
            ("null", None),
        ];
        let jsons = cases
            .iter()
            .map(|(input, _)| {
                jsonb::parse_value_standard_mode(input.as_bytes())
                    .map(|value| value.to_vec())
                    .map_err(|e| exec_datafusion_err!("{e}"))
            })
            .collect::<Result<Vec<_>>>()?;
        let array: ArrayRef = Arc::new(BinaryArray::from_iter_values(jsons));
        for is_json2 in [false, true] {
            let result = JsonGetInt::default()
                .invoke_with_args(ScalarFunctionArgs {
                    args: vec![
                        ColumnarValue::Array(array.clone()),
                        ColumnarValue::Scalar("$".into()),
                    ],
                    arg_fields: vec![test_json_field(&array, is_json2)],
                    number_rows: array.len(),
                    return_field: Arc::new(Field::new("x", DataType::Int64, true)),
                    config_options: Arc::new(Default::default()),
                })?
                .into_array(array.len())?;
            let actual = result.as_primitive::<Int64Type>();
            for (i, (input, expected)) in cases.iter().enumerate() {
                assert_eq!(
                    actual.is_valid(i).then(|| actual.value(i)),
                    *expected,
                    "{input}, is_json2={is_json2}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn test_json_get_json2_binary_nonfinite() -> Result<()> {
        let values = [
            Some(f64::NAN),
            Some(f64::INFINITY),
            Some(f64::NEG_INFINITY),
            Some(-0.0),
            None,
        ];
        let number = |value| jsonb::Value::Number(jsonb::Number::Float64(value));
        let scalars = values.map(|value| value.map(|value| number(value).to_vec()));
        let objects = values.map(|value| {
            value.map(|value| {
                jsonb::Value::Object([("value".to_string(), number(value))].into_iter().collect())
                    .to_vec()
            })
        });

        for (encoded, path) in [(&scalars, "$"), (&objects, "$.value")] {
            let array: ArrayRef = Arc::new(BinaryArray::from_iter(
                encoded.iter().map(|value| value.as_deref()),
            ));
            let result = JsonGetFloat::default()
                .invoke_with_args(ScalarFunctionArgs {
                    args: vec![
                        ColumnarValue::Array(array.clone()),
                        ColumnarValue::Scalar(path.into()),
                    ],
                    arg_fields: vec![test_json_field(&array, true)],
                    number_rows: array.len(),
                    return_field: Arc::new(Field::new("x", DataType::Float64, true)),
                    config_options: Arc::new(Default::default()),
                })?
                .into_array(array.len())?;
            let actual = result.as_primitive::<Float64Type>();
            for (i, expected) in values.iter().enumerate() {
                match expected {
                    Some(expected) => {
                        assert!(actual.is_valid(i), "{path}, row {i}");
                        let actual = actual.value(i);
                        if expected.is_nan() {
                            assert!(actual.is_nan(), "{path}, row {i}: {actual}");
                        } else {
                            assert_eq!(actual.to_bits(), expected.to_bits(), "{path}, row {i}");
                        }
                    }
                    None => assert!(actual.is_null(i), "{path}, row {i}"),
                }
            }
        }
        Ok(())
    }

    #[test]
    fn test_json_get_struct_json2_binary_nonfinite() -> Result<()> {
        let values = [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 1.5, 2.5];
        let number = |value| jsonb::Value::Number(jsonb::Number::Float64(value));
        let scalars = values.map(|value| number(value).to_vec());
        let objects = values.map(|value| {
            jsonb::Value::Object([("value".to_string(), number(value))].into_iter().collect())
                .to_vec()
        });

        for (encoded, path) in [(&scalars, "$.payload"), (&objects, "$.payload.value")] {
            let binary: ArrayRef = Arc::new(BinaryArray::from_iter_values(encoded));
            let array: ArrayRef = Arc::new(StructArray::try_new(
                vec![Field::new("payload", DataType::Binary, true)].into(),
                vec![binary],
                Some(NullBuffer::from(vec![true, true, true, true, false])),
            )?);
            for is_json2 in [false, true] {
                let result = JsonGetFloat::default()
                    .invoke_with_args(ScalarFunctionArgs {
                        args: vec![
                            ColumnarValue::Array(array.clone()),
                            ColumnarValue::Scalar(path.into()),
                        ],
                        arg_fields: vec![test_json_field(&array, is_json2)],
                        number_rows: array.len(),
                        return_field: Arc::new(Field::new("x", DataType::Float64, true)),
                        config_options: Arc::new(Default::default()),
                    })?
                    .into_array(array.len())?;
                let actual = result.as_primitive::<Float64Type>();
                for (i, expected) in values.iter().enumerate() {
                    if i == values.len() - 1 || (!is_json2 && !expected.is_finite()) {
                        assert!(actual.is_null(i), "{path}, is_json2={is_json2}, row {i}");
                    } else {
                        assert!(actual.is_valid(i), "{path}, row {i}");
                        let actual = actual.value(i);
                        if expected.is_nan() {
                            assert!(actual.is_nan(), "{path}, row {i}: {actual}");
                        } else {
                            assert_eq!(actual, *expected, "{path}, row {i}");
                        }
                    }
                }
            }
        }
        Ok(())
    }

    #[test]
    fn test_json_get_struct_same_type_zero_copy() -> Result<()> {
        let leaf: ArrayRef = Arc::new(Int64Array::from(vec![Some(42), None]));
        let array: ArrayRef = Arc::new(StructArray::try_new(
            vec![Field::new("value", DataType::Int64, true)].into(),
            vec![leaf.clone()],
            None,
        )?);
        for is_json2 in [false, true] {
            let result = JsonGetInt::default()
                .invoke_with_args(ScalarFunctionArgs {
                    args: vec![
                        ColumnarValue::Array(array.clone()),
                        ColumnarValue::Scalar("$.value".into()),
                    ],
                    arg_fields: vec![test_json_field(&array, is_json2)],
                    number_rows: array.len(),
                    return_field: Arc::new(Field::new("x", DataType::Int64, true)),
                    config_options: Arc::new(Default::default()),
                })?
                .into_array(array.len())?;
            assert!(Arc::ptr_eq(&result, &leaf), "is_json2={is_json2}");
        }
        Ok(())
    }

    #[test]
    fn test_json_struct_get_object_paths() -> std::result::Result<(), Box<dyn std::error::Error>> {
        for path in [
            "payload.code",
            r#"$."payload"."code""#,
            r#"["payload"]["code"]"#,
        ] {
            let result = json_struct_get(&test_json_struct(), path, &DataType::Int64, false)?;
            assert_eq!(result.as_primitive::<Int64Type>().value(0), 404);
        }
        let nested: ArrayRef = Arc::new(StructArray::from(vec![(
            Arc::new(Field::new("a.b", DataType::Binary, true)),
            Arc::new(BinaryArray::from_iter_values([parse_string_to_jsonb(
                r#"{"c.d": 7}"#,
            )?])) as ArrayRef,
        )]));
        for path in [r#"$."a.b"."c.d""#, r#"$["a.b"]["c.d"]"#] {
            let result = json_struct_get(&nested, path, &DataType::Int64, false)?;
            assert!(!result.is_null(0), "{path}");
            assert_eq!(result.as_primitive::<Int64Type>().value(0), 7, "{path}");
        }
        Ok(())
    }

    /// Create a JSON object like this (as a one element struct array for testing):
    ///
    /// ```JSON
    /// {
    ///     "kind": "foo",
    ///     "payload": {
    ///         "code": 404,
    ///         "success": false,
    ///         "result": {
    ///             "error": "not found",
    ///             "time_cost": 1.234
    ///         }
    ///     }
    /// }
    /// ```
    fn test_json_struct() -> ArrayRef {
        let payload_fields = Fields::from(vec![
            Field::new("code", DataType::Int64, true),
            Field::new("success", DataType::Boolean, true),
            Field::new("result", DataType::Binary, true),
        ]);
        Arc::new(StructArray::new(
            vec![
                Field::new("kind", DataType::Utf8, true),
                Field::new("payload", DataType::Struct(payload_fields.clone()), true),
            ]
            .into(),
            vec![
                Arc::new(StringArray::from_iter([Some("foo")])) as ArrayRef,
                Arc::new(StructArray::new(
                    payload_fields,
                    vec![
                        Arc::new(Int64Array::from_iter([Some(404)])) as ArrayRef,
                        Arc::new(BooleanArray::from_iter([Some(false)])),
                        Arc::new(BinaryArray::from_iter([Some(
                            json!({
                                "error": "not found",
                                "time_cost": 1.234
                            })
                            .to_string()
                            .as_bytes(),
                        )])),
                    ],
                    None,
                )),
            ],
            None,
        ))
    }

    fn test_json_field(json: &ArrayRef, is_json2: bool) -> Arc<Field> {
        let field = Field::new("json", json.data_type().clone(), true);
        Arc::new(if is_json2 {
            field.with_extension_type(Json2ExtensionType::default())
        } else {
            field
        })
    }

    fn assert_json_or_string_eq(actual: Option<&str>, expected: Option<&str>) {
        let is_json_container = |value: &str| {
            matches!(
                serde_json::from_str::<Value>(value),
                Ok(Value::Object(_) | Value::Array(_))
            )
        };

        match (actual, expected) {
            (Some(actual), Some(expected))
                if is_json_container(actual) || is_json_container(expected) =>
            {
                let actual_value = serde_json::from_str::<Value>(actual).unwrap_or_else(|error| {
                    panic!("failed to parse actual JSON result {actual:?}: {error}")
                });
                let expected_value =
                    serde_json::from_str::<Value>(expected).unwrap_or_else(|error| {
                        panic!("failed to parse expected JSON result {expected:?}: {error}")
                    });
                assert_eq!(
                    actual_value, expected_value,
                    "JSON result mismatch: actual {actual:?}, expected {expected:?}"
                );
            }
            _ => assert_eq!(actual, expected),
        }
    }

    fn build_json2_v2_remainder(
        values: &[Option<Value>],
    ) -> std::result::Result<ArrayRef, Box<dyn std::error::Error>> {
        let settings = JsonSettings::try_new(vec![], Some(0))?;
        let mut column = ColumnSchema::new(
            "json",
            ConcreteDataType::json2(JsonNativeType::object()),
            true,
        );
        column.with_extension_type(&Json2ExtensionType::new(Arc::new(JsonMetadata::new(
            settings.clone(),
        ))));
        let mut builder = column.create_mutable_vector(values.len());
        for value in values {
            match value {
                Some(value) => {
                    let encoded = settings.encode(value.clone())?;
                    builder.try_push_value_ref(&encoded.as_value_ref())?;
                }
                None => builder.push_null(),
            }
        }
        let array = builder.to_vector().to_arrow_array();
        let structs = array.as_struct();
        assert_eq!(1, structs.num_columns());
        assert_eq!(JSON2_REMAINDER_FIELD_NAME, structs.fields()[0].name());
        Ok(array)
    }

    fn project_json2_root_binary(
        array: &ArrayRef,
    ) -> std::result::Result<ArrayRef, Box<dyn std::error::Error>> {
        let field = test_json_field(array, true);
        let target = JsonNativeType::Variant.as_arrow_type();
        Ok(JsonArray::from(array).project_to_v2(field.as_ref(), &target)?)
    }

    fn invoke_json_get(
        root: &ArrayRef,
        path: &str,
        target: &DataType,
    ) -> std::result::Result<ArrayRef, Box<dyn std::error::Error>> {
        let args = ScalarFunctionArgs {
            args: vec![
                ColumnarValue::Array(root.clone()),
                ColumnarValue::Scalar(ScalarValue::Utf8(Some(path.to_string()))),
                ColumnarValue::Scalar(ScalarValue::try_new_null(target)?),
            ],
            arg_fields: vec![
                test_json_field(root, true),
                Arc::new(Field::new("path", DataType::Utf8, false)),
                Arc::new(Field::new("with_type", target.clone(), true)),
            ],
            number_rows: root.len(),
            return_field: Arc::new(Field::new("x", target.clone(), true)),
            config_options: Arc::new(Default::default()),
        };
        Ok(JsonGetWithType::default()
            .invoke_with_args(args)?
            .to_array(root.len())?)
    }

    #[test]
    fn test_project_remainder_path_matches_json_get_with_type()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let values = vec![
            None,
            Some(json!({})),
            Some(json!({"n": null})),
            Some(json!({
                "n": 42,
                "a.b": 7,
                "obj": {"x": 1},
                "arr": [1, 2],
                "u64": u64::MAX,
            })),
            Some(json!({
                "n": "001",
                "a.b": "8",
                "obj": 1,
                "arr": {"x": 1},
                "u64": "18446744073709551615",
            })),
            Some(json!({"n": true, "a.b": null, "obj": null, "arr": null, "u64": null})),
            Some(json!({"n": false, "a.b": true})),
            Some(json!({"n": 3.75, "a.b": 2.5})),
            Some(json!({"n": u64::MAX})),
            Some(json!({"n": "not-int"})),
        ];
        let v2 = build_json2_v2_remainder(&values)?;
        let root = project_json2_root_binary(&v2)?;
        assert_eq!(&DataType::Binary, root.data_type());

        for path in ["$.n", r#"$."a.b""#, "$.obj", "$.arr", "$.u64"] {
            let segments = json_object_path(path)?.expect("object path");
            for target in [DataType::Int64, DataType::Utf8View] {
                let udf = invoke_json_get(&root, path, &target)?;
                let prefiltered =
                    JsonArray::from(&v2).project_remainder_path(&segments, &target)?;
                assert_eq!(
                    &udf, &prefiltered,
                    "path {path}, target {target:?} mismatch"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn test_json_get_invalid_path() -> std::result::Result<(), Box<dyn std::error::Error>> {
        let json = parse_string_to_jsonb(r#"{"a": 1}"#)?;
        let arrays: Vec<ArrayRef> = vec![
            Arc::new(BinaryArray::from_iter_values([json])),
            Arc::new(BinaryArray::from(vec![None::<&[u8]>])),
            Arc::new(BinaryArray::from(Vec::<Option<&[u8]>>::new())),
            test_json_struct(),
        ];
        for array in arrays {
            for is_json2 in [false, true] {
                for path in ["$.a[", "..", "$$"] {
                    let args = ScalarFunctionArgs {
                        args: vec![
                            ColumnarValue::Array(array.clone()),
                            ColumnarValue::Scalar(path.into()),
                        ],
                        arg_fields: vec![test_json_field(&array, is_json2)],
                        number_rows: array.len(),
                        return_field: Arc::new(Field::new("x", DataType::Int64, true)),
                        config_options: Arc::new(Default::default()),
                    };
                    let err = JsonGetInt::default().invoke_with_args(args).unwrap_err();
                    assert!(err.to_string().contains("Invalid JSONPath"), "{err}");
                }
            }
        }
        Ok(())
    }

    #[test]
    fn test_jsonb_get_evaluation_error() -> std::result::Result<(), Box<dyn std::error::Error>> {
        let json = parse_string_to_jsonb(r#"{"a": 1}"#)?;
        let truncated = BinaryViewArray::from_iter_values([&json[..1]]);
        let mut builder = BinaryViewBuilder::new();
        let err = jsonb_get(&truncated, "$.a", &mut builder).unwrap_err();
        assert!(
            err.to_string().contains("Failed to evaluate JSONPath"),
            "{err}"
        );
        Ok(())
    }

    #[test]
    fn test_json_get_int() {
        let json_get_int = JsonGetInt::default();

        assert_eq!("json_get_int", json_get_int.name());
        assert_eq!(
            DataType::Int64,
            json_get_int
                .return_type(&[DataType::Binary, DataType::Utf8])
                .unwrap()
        );

        let json_strings = [
            r#"{"a": {"b": 2}, "b": 2, "c": 3}"#,
            r#"{"a": 4, "b": {"c": 6}, "c": 6}"#,
            r#"{"a": 7, "b": 8, "c": {"a": 7}}"#,
        ];
        let json_struct = test_json_struct();

        let path_expects = vec![
            ("$.a.b", Some(2)),
            ("$.a", Some(4)),
            ("$.c", None),
            ("$.kind", None),
            ("$.payload.code", Some(404)),
            ("$.payload.success", Some(0)),
            ("$.payload.result.time_cost", Some(1)),
            ("$.payload.not_exists", None),
            ("$.not_exists", None),
            ("$", None),
        ];

        let mut jsons = json_strings
            .iter()
            .map(|s| {
                let value = jsonb::parse_value(s.as_bytes()).unwrap();
                Arc::new(BinaryArray::from_iter_values([value.to_vec()])) as ArrayRef
            })
            .collect::<Vec<_>>();
        let json_struct_arrays =
            std::iter::repeat_n(json_struct, path_expects.len() - jsons.len()).collect::<Vec<_>>();
        jsons.extend(json_struct_arrays);

        for i in 0..jsons.len() {
            let json = &jsons[i];
            let (path, expect) = path_expects[i];

            let args = ScalarFunctionArgs {
                args: vec![
                    ColumnarValue::Array(json.clone()),
                    ColumnarValue::Scalar(path.into()),
                ],
                arg_fields: vec![],
                number_rows: 1,
                return_field: Arc::new(Field::new("x", DataType::Int64, false)),
                config_options: Arc::new(Default::default()),
            };
            let result = json_get_int
                .invoke_with_args(args)
                .and_then(|x| x.to_array(1))
                .unwrap();

            let result = result.as_primitive::<Int64Type>();
            assert_eq!(1, result.len());
            let actual = result.is_valid(0).then(|| result.value(0));
            assert_eq!(actual, expect);
        }
    }

    #[test]
    fn test_json_get_float() {
        let json_get_float = JsonGetFloat::default();

        assert_eq!("json_get_float", json_get_float.name());
        assert_eq!(
            DataType::Float64,
            json_get_float
                .return_type(&[DataType::Binary, DataType::Utf8])
                .unwrap()
        );

        let json_strings = [
            r#"{"a": {"b": 2.1}, "b": 2.2, "c": 3.3}"#,
            r#"{"a": 4.4, "b": {"c": 6.6}, "c": 6.6}"#,
            r#"{"a": 7.7, "b": 8.8, "c": {"a": 7.7}}"#,
        ];
        let json_struct = test_json_struct();

        let path_expects = vec![
            ("$.a.b", Some(2.1)),
            ("$.a", Some(4.4)),
            ("$.c", None),
            ("$.kind", None),
            ("$.payload.code", Some(404.0)),
            ("$.payload.success", Some(0.0)),
            ("$.payload.result.time_cost", Some(1.234)),
            ("$.payload.not_exists", None),
            ("$.not_exists", None),
            ("$", None),
        ];

        let mut jsons = json_strings
            .iter()
            .map(|s| {
                let value = jsonb::parse_value(s.as_bytes()).unwrap();
                Arc::new(BinaryArray::from_iter_values([value.to_vec()])) as ArrayRef
            })
            .collect::<Vec<_>>();
        let json_struct_arrays =
            std::iter::repeat_n(json_struct, path_expects.len() - jsons.len()).collect::<Vec<_>>();
        jsons.extend(json_struct_arrays);

        for i in 0..jsons.len() {
            let json = &jsons[i];
            let (path, expect) = path_expects[i];

            let args = ScalarFunctionArgs {
                args: vec![
                    ColumnarValue::Array(json.clone()),
                    ColumnarValue::Scalar(path.into()),
                ],
                arg_fields: vec![],
                number_rows: 1,
                return_field: Arc::new(Field::new("x", DataType::Float64, false)),
                config_options: Arc::new(Default::default()),
            };
            let result = json_get_float
                .invoke_with_args(args)
                .and_then(|x| x.to_array(1))
                .unwrap();

            let result = result.as_primitive::<Float64Type>();
            assert_eq!(1, result.len());
            let actual = result.is_valid(0).then(|| result.value(0));
            assert_eq!(actual, expect);
        }
    }

    #[test]
    fn test_json_get_bool() -> Result<()> {
        let json_get_bool = JsonGetBool::default();

        assert_eq!("json_get_bool", json_get_bool.name());
        assert_eq!(
            DataType::Boolean,
            json_get_bool.return_type(&[DataType::Binary, DataType::Utf8])?
        );

        let json_strings = [
            r#"{"a": {"b": true}, "b": false, "c": true}"#,
            r#"{"a": false, "b": {"c": true}, "c": false}"#,
            r#"{"a": true, "b": false, "c": {"a": true}}"#,
            r#""yes""#,
            r#""no""#,
            r#""YeS""#,
            r#""nO""#,
            r#""invalid""#,
            r#""""#,
        ];
        let json_struct = test_json_struct();

        let path_expects = vec![
            ("$.a.b", Some(true)),
            ("$.a", Some(false)),
            ("$.c", None),
            ("$", Some(true)),
            ("$", Some(false)),
            ("$", Some(true)),
            ("$", Some(false)),
            ("$", None),
            ("$", None),
            ("$.kind", None),
            ("$.payload.code", Some(true)),
            ("$.payload.success", Some(false)),
            ("$.payload.result.time_cost", Some(true)),
            ("$.payload.not_exists", None),
            ("$.not_exists", None),
            ("$", None),
        ];

        let mut jsons = json_strings
            .iter()
            .map(|s| {
                let value = jsonb::parse_value_standard_mode(s.as_bytes())
                    .map_err(|e| exec_datafusion_err!("{e}"))?;
                Ok(Arc::new(BinaryArray::from_iter_values([value.to_vec()])) as ArrayRef)
            })
            .collect::<Result<Vec<_>>>()?;
        let json_struct_arrays =
            std::iter::repeat_n(json_struct, path_expects.len() - jsons.len()).collect::<Vec<_>>();
        jsons.extend(json_struct_arrays);

        for i in 0..jsons.len() {
            let json = &jsons[i];
            let (path, expect) = path_expects[i];

            let args = ScalarFunctionArgs {
                args: vec![
                    ColumnarValue::Array(json.clone()),
                    ColumnarValue::Scalar(path.into()),
                ],
                arg_fields: vec![],
                number_rows: 1,
                return_field: Arc::new(Field::new("x", DataType::Boolean, false)),
                config_options: Arc::new(Default::default()),
            };
            let result = json_get_bool
                .invoke_with_args(args)
                .and_then(|x| x.to_array(1))?;

            let result = result.as_boolean();
            assert_eq!(1, result.len());
            let actual = result.is_valid(0).then(|| result.value(0));
            assert_eq!(actual, expect);
        }
        Ok(())
    }

    #[test]
    fn test_json_get_string() {
        let json_get_string = JsonGetString::default();

        assert_eq!("json_get_string", json_get_string.name());
        assert_eq!(
            DataType::Utf8View,
            json_get_string
                .return_type(&[DataType::Binary, DataType::Utf8])
                .unwrap()
        );

        let json_strings = [
            r#"{"a": {"b": "a"}, "b": "b", "c": "c"}"#,
            r#"{"a": "d", "b": {"c": "e"}, "c": "f"}"#,
            r#"{"a": "g", "b": "h", "c": {"a": "g"}}"#,
        ];
        let json_struct = test_json_struct();

        let paths = vec![
            "$.a.b",
            "$.a",
            "",
            "$.kind",
            "$.payload.code",
            "$.payload.result.time_cost",
            "$.payload",
            "$.payload.success",
            "$.payload.result",
            "$.payload.result.error",
            "$.payload.result.not_exists",
            "$.payload.not_exists",
            "$.not_exists",
            "$",
        ];
        let expects = [
            Some("a"),
            Some("d"),
            None,
            Some("foo"),
            Some("404"),
            Some("1.234"),
            Some(
                r#"{"code":404,"result":{"error":"not found","time_cost":1.234},"success":false}"#,
            ),
            Some("false"),
            Some(r#"{"error":"not found","time_cost":1.234}"#),
            Some("not found"),
            None,
            None,
            None,
            Some(
                r#"{"kind":"foo","payload":{"code":404,"result":{"error":"not found","time_cost":1.234},"success":false}}"#,
            ),
        ];

        let mut jsons = json_strings
            .iter()
            .map(|s| {
                let value = jsonb::parse_value(s.as_bytes()).unwrap();
                Arc::new(BinaryArray::from_iter_values([value.to_vec()])) as ArrayRef
            })
            .collect::<Vec<_>>();
        let json_struct_arrays =
            std::iter::repeat_n(json_struct, expects.len() - jsons.len()).collect::<Vec<_>>();
        jsons.extend(json_struct_arrays);

        for i in 0..jsons.len() {
            let json = &jsons[i];
            let path = paths[i];
            let expect = expects[i];

            let args = ScalarFunctionArgs {
                args: vec![
                    ColumnarValue::Array(json.clone()),
                    ColumnarValue::Scalar(path.into()),
                ],
                arg_fields: vec![
                    test_json_field(json, i >= json_strings.len()),
                    Arc::new(Field::new("path", DataType::Utf8, false)),
                ],
                number_rows: 1,
                return_field: Arc::new(Field::new("x", DataType::Utf8View, false)),
                config_options: Arc::new(Default::default()),
            };
            let result = json_get_string
                .invoke_with_args(args)
                .and_then(|x| x.to_array(1))
                .unwrap();

            let result = result.as_string_view();
            assert_eq!(1, result.len());
            let actual = result.is_valid(0).then(|| result.value(0));
            assert_json_or_string_eq(actual, expect);
        }
    }

    #[test]
    fn test_json_get_object() -> Result<()> {
        let udf = JsonGetObject::default();
        assert_eq!("json_get_object", udf.name());
        assert_eq!(
            DataType::BinaryView,
            udf.return_type(&[DataType::BinaryView, DataType::Utf8View])?
        );

        let json_value = parse_string_to_jsonb(r#"{"a": {"b": {"c": {"d": 1}}}}"#).unwrap();
        let paths = vec!["$", "$.a", "$.a.b", "$.a.b.c", "$.a.b.c.d", "$.e", "$.a.e"];
        let number_rows = paths.len();

        let args = ScalarFunctionArgs {
            args: vec![
                ColumnarValue::Scalar(ScalarValue::Binary(Some(json_value))),
                ColumnarValue::Array(Arc::new(StringArray::from_iter_values(paths))),
            ],
            arg_fields: vec![],
            number_rows,
            return_field: Arc::new(Field::new("x", DataType::Binary, false)),
            config_options: Arc::new(Default::default()),
        };
        let result = udf
            .invoke_with_args(args)
            .and_then(|x| x.to_array(number_rows))?;
        let result = result.as_binary_view();

        let expected = &BinaryViewArray::from_iter(
            vec![
                Some(r#"{"a": {"b": {"c": {"d": 1}}}}"#),
                Some(r#"{"b": {"c": {"d": 1}}}"#),
                Some(r#"{"c": {"d": 1}}"#),
                Some(r#"{"d": 1}"#),
                None,
                None,
                None,
            ]
            .into_iter()
            .map(|x| x.and_then(|s| parse_string_to_jsonb(s).ok())),
        );
        assert_eq!(result, expected);
        Ok(())
    }

    #[test]
    fn test_json_get_with_type() {
        let json_get_with_type = JsonGetWithType::default();

        assert_eq!("json_get", json_get_with_type.name());

        let json_strings = [
            r#"{"a": {"b": "a"}, "b": "b", "c": "c"}"#,
            r#"{"a": "d", "b": {"c": "e"}, "c": "f"}"#,
            r#"{"a": "g", "b": "h", "c": {"a": "g"}}"#,
        ];
        let json_struct = test_json_struct();

        let paths = vec![
            "$.a.b",
            "$.a",
            "",
            "$.kind",
            "$.payload.code",
            "$.payload.result.time_cost",
            "$.payload",
            "$.payload.success",
            "$.payload.result",
            "$.payload.result.error",
            "$.payload.result.not_exists",
            "$.payload.not_exists",
            "$.not_exists",
            "$",
        ];
        let expects = [
            Some("a"),
            Some("d"),
            None,
            Some("foo"),
            Some("404"),
            Some("1.234"),
            Some(
                r#"{"code":404,"result":{"error":"not found","time_cost":1.234},"success":false}"#,
            ),
            Some("false"),
            Some(r#"{"error":"not found","time_cost":1.234}"#),
            Some("not found"),
            None,
            None,
            None,
            Some(
                r#"{"kind":"foo","payload":{"code":404,"result":{"error":"not found","time_cost":1.234},"success":false}}"#,
            ),
        ];

        let mut jsons = json_strings
            .iter()
            .map(|s| {
                let value = jsonb::parse_value(s.as_bytes()).unwrap();
                Arc::new(BinaryArray::from_iter_values([value.to_vec()])) as ArrayRef
            })
            .collect::<Vec<_>>();
        let json_struct_arrays =
            std::iter::repeat_n(json_struct, expects.len() - jsons.len()).collect::<Vec<_>>();
        jsons.extend(json_struct_arrays);

        for i in 0..jsons.len() {
            let json = &jsons[i];
            let path = paths[i];
            let expect = expects[i];

            let args = ScalarFunctionArgs {
                args: vec![
                    ColumnarValue::Array(json.clone()),
                    ColumnarValue::Scalar(path.into()),
                    ColumnarValue::Scalar(ScalarValue::Utf8View(None)),
                ],
                arg_fields: vec![
                    test_json_field(json, i >= json_strings.len()),
                    Arc::new(Field::new("path", DataType::Utf8, false)),
                    Arc::new(Field::new("with_type", DataType::Utf8View, true)),
                ],
                number_rows: 1,
                return_field: Arc::new(Field::new("x", DataType::Utf8View, false)),
                config_options: Arc::new(Default::default()),
            };
            let result = json_get_with_type
                .invoke_with_args(args)
                .and_then(|x| x.to_array(1))
                .unwrap();

            let result = result.as_string_view();
            assert_eq!(1, result.len());
            let actual = result.is_valid(0).then(|| result.value(0));
            assert_json_or_string_eq(actual, expect);
        }

        let json_strings = [
            r#"{"a": {"b": 2}, "b": 2, "c": 3}"#,
            r#"{"a": 4, "b": {"c": 6}, "c": 6}"#,
            r#"{"a": 7, "b": 8, "c": {"a": 7}}"#,
        ];
        let paths = ["$.a.b", "$.a", "$.c", "$.payload.code"];
        let expects = [Some(2), Some(4), None, Some(404)];

        for (i, (path, expect)) in paths.iter().zip(expects.iter()).enumerate() {
            let json = if i < json_strings.len() {
                let value = jsonb::parse_value(json_strings[i].as_bytes()).unwrap();
                Arc::new(BinaryArray::from_iter_values([value.to_vec()])) as ArrayRef
            } else {
                test_json_struct()
            };

            let args = ScalarFunctionArgs {
                args: vec![
                    ColumnarValue::Array(json),
                    ColumnarValue::Scalar((*path).into()),
                    ColumnarValue::Scalar(ScalarValue::Int64(None)),
                ],
                arg_fields: vec![],
                number_rows: 1,
                return_field: Arc::new(Field::new("x", DataType::Int64, false)),
                config_options: Arc::new(Default::default()),
            };
            let result = json_get_with_type
                .invoke_with_args(args)
                .and_then(|x| x.to_array(1))
                .unwrap();

            let result = result.as_primitive::<Int64Type>();
            assert_eq!(1, result.len());
            let actual = result.is_valid(0).then(|| result.value(0));
            assert_eq!(actual, *expect);
        }

        let json_strings = [
            r#"{"a": {"b": 2.1}, "b": 2.2, "c": 3.3}"#,
            r#"{"a": 4.4, "b": {"c": 6.6}, "c": 6.6}"#,
            r#"{"a": 7.7, "b": 8.8, "c": {"a": 7.7}}"#,
        ];
        let paths = ["$.a.b", "$.a", "$.c", "$.payload.result.time_cost"];
        let expects = [Some(2.1), Some(4.4), None, Some(1.234)];

        for (i, (path, expect)) in paths.iter().zip(expects.iter()).enumerate() {
            let json = if i < json_strings.len() {
                let value = jsonb::parse_value(json_strings[i].as_bytes()).unwrap();
                Arc::new(BinaryArray::from_iter_values([value.to_vec()])) as ArrayRef
            } else {
                test_json_struct()
            };

            let args = ScalarFunctionArgs {
                args: vec![
                    ColumnarValue::Array(json),
                    ColumnarValue::Scalar((*path).into()),
                    ColumnarValue::Scalar(ScalarValue::Float64(None)),
                ],
                arg_fields: vec![],
                number_rows: 1,
                return_field: Arc::new(Field::new("x", DataType::Float64, false)),
                config_options: Arc::new(Default::default()),
            };
            let result = json_get_with_type
                .invoke_with_args(args)
                .and_then(|x| x.to_array(1))
                .unwrap();

            let result = result.as_primitive::<Float64Type>();
            assert_eq!(1, result.len());
            let actual = result.is_valid(0).then(|| result.value(0));
            assert_eq!(actual, *expect);
        }

        let json_strings = [
            r#"{"a": {"b": true}, "b": false, "c": true}"#,
            r#"{"a": false, "b": {"c": true}, "c": false}"#,
            r#"{"a": true, "b": false, "c": {"a": true}}"#,
        ];
        let paths = ["$.a.b", "$.a", "$.c", "$.payload.success"];
        let expects = [Some(true), Some(false), None, Some(false)];

        for (i, (path, expect)) in paths.iter().zip(expects.iter()).enumerate() {
            let json = if i < json_strings.len() {
                let value = jsonb::parse_value(json_strings[i].as_bytes()).unwrap();
                Arc::new(BinaryArray::from_iter_values([value.to_vec()])) as ArrayRef
            } else {
                test_json_struct()
            };

            let args = ScalarFunctionArgs {
                args: vec![
                    ColumnarValue::Array(json),
                    ColumnarValue::Scalar((*path).into()),
                    ColumnarValue::Scalar(ScalarValue::Boolean(None)),
                ],
                arg_fields: vec![],
                number_rows: 1,
                return_field: Arc::new(Field::new("x", DataType::Boolean, false)),
                config_options: Arc::new(Default::default()),
            };
            let result = json_get_with_type
                .invoke_with_args(args)
                .and_then(|x| x.to_array(1))
                .unwrap();

            let result = result.as_boolean();
            assert_eq!(1, result.len());
            let actual = result.is_valid(0).then(|| result.value(0));
            assert_eq!(actual, *expect);
        }
    }

    #[test]
    fn test_json_get_json2_root() -> std::result::Result<(), Box<dyn std::error::Error>> {
        for (input, expected) in [
            ("42", ScalarValue::Int64(Some(42))),
            ("42", ScalarValue::Int32(Some(42))),
            ("18446744073709551615", ScalarValue::UInt64(Some(u64::MAX))),
            ("1.5", ScalarValue::Float64(Some(1.5))),
            ("true", ScalarValue::Boolean(Some(true))),
            (r#""text""#, ScalarValue::Utf8View(Some("text".into()))),
            ("null", ScalarValue::Utf8View(None)),
            ("null", ScalarValue::Binary(None)),
            (
                r#"{"a":1}"#,
                ScalarValue::Utf8View(Some(r#"{"a":1}"#.into())),
            ),
            ("[1,2]", ScalarValue::Utf8View(Some("[1,2]".into()))),
        ] {
            let json = parse_string_to_jsonb(input)?;
            let array: ArrayRef = Arc::new(BinaryArray::from_iter_values([json]));
            for path in ["", "$", " $ "] {
                let args = ScalarFunctionArgs {
                    args: vec![
                        ColumnarValue::Array(array.clone()),
                        ColumnarValue::Scalar(path.into()),
                        ColumnarValue::Scalar(ScalarValue::try_new_null(&expected.data_type())?),
                    ],
                    arg_fields: vec![test_json_field(&array, true)],
                    number_rows: 1,
                    return_field: Arc::new(Field::new("x", expected.data_type(), true)),
                    config_options: Arc::new(Default::default()),
                };
                let result = JsonGetWithType::default()
                    .invoke_with_args(args)?
                    .to_array(1)?;
                assert_eq!(
                    ScalarValue::try_from_array(&result, 0)?,
                    expected,
                    "{path:?}: {input}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn test_json_get_json2_quoted_root_field() -> std::result::Result<(), Box<dyn std::error::Error>>
    {
        for key in ["a.b", "a\"b", "a\\b"] {
            let input = json!({key: 42}).to_string();
            let value = jsonb::parse_value(input.as_bytes()).map_err(|e| e.to_string())?;
            let json = Arc::new(BinaryArray::from_iter_values([value.to_vec()])) as ArrayRef;
            let args = ScalarFunctionArgs {
                args: vec![
                    ColumnarValue::Array(json.clone()),
                    ColumnarValue::Scalar(ScalarValue::Utf8(Some(format!(
                        "[{}]",
                        serde_json::to_string(key)?
                    )))),
                    ColumnarValue::Scalar(ScalarValue::Int64(None)),
                ],
                arg_fields: vec![
                    test_json_field(&json, true),
                    Arc::new(Field::new("path", DataType::Utf8, false)),
                    Arc::new(Field::new("with_type", DataType::Int64, true)),
                ],
                number_rows: 1,
                return_field: Arc::new(Field::new("x", DataType::Int64, true)),
                config_options: Arc::new(Default::default()),
            };

            let result = JsonGetWithType::default()
                .invoke_with_args(args)
                .and_then(|x| x.to_array(1))?;
            assert_eq!(result.as_primitive::<Int64Type>().value(0), 42);
            assert!(!result.is_null(0));
        }
        Ok(())
    }
}
