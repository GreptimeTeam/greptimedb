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
use std::mem::size_of;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, UInt64Array};
use arrow_schema::{ArrowError, DataType, Field};
use parquet_variant::{ObjectFieldBuilder, Variant, VariantBuilderExt, VariantDecimal16};
#[cfg(test)]
use parquet_variant_compute::VariantArrayBuilder;
use parquet_variant_compute::{VariantArray, VariantType};
use parquet_variant_json::VariantToJson;
use snafu::ResultExt;

use crate::error::{ArrowComputeSnafu, Result, UnexpectedSnafu};
use crate::json::value::{JsonNumber, JsonVariant, JsonVariantRef, decode_json_variant};

/// Returns the canonical Arrow field for an unshredded Parquet Variant array.
pub fn variant_field(name: impl Into<String>, nullable: bool) -> Field {
    Field::new_struct(
        name,
        [
            Arc::new(Field::new("metadata", DataType::BinaryView, false)),
            Arc::new(Field::new("value", DataType::BinaryView, false)),
        ],
        nullable,
    )
    .with_extension_type(VariantType)
}

/// Id of the shape node that parents the remainder of one row.
const SHAPE_ROOT: u32 = 0;

/// One interned node of a [`RemainderShape`].
///
/// A node stands for an object field, or for the element marker shared by one array layer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShapeNode {
    /// Parent node id, `None` for the root of the shape.
    pub parent: Option<u32>,
    /// Object field name leading from the parent to this node, empty for the root and for an
    /// array element marker.
    pub segment: String,
    /// Whether this node is the element marker shared by one array layer.
    pub array: bool,
}

/// One entry of the structure table of a [`RemainderShape`], shared by the rows that hold it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowShape {
    /// Sorted ids of the nodes whose path occurs in the rows of this structure; empty when the
    /// encoder could not describe them.
    pub nodes: Vec<u32>,
    /// Whether the encoder could not describe the rows of this structure, which then have to be
    /// described from the encoded Variant instead.
    pub unknown: bool,
}

/// The remainder path structure recorded while one JSON2 column is encoded.
///
/// The path dictionary and the distinct row structures are shared by every row, and a row only
/// holds the id of its structure, so a run of equal rows costs one id per row and a wide path is
/// kept once. The structure describes exactly the Variant values [`append_json_variant`] and
/// [`append_json_variant_ref`] wrote, so it is only usable together with the array it was
/// recorded for: [`ShapedJson2Array`] binds the two.
#[derive(Debug)]
pub struct RemainderShape {
    dict: Arc<ShapeDict>,
    /// Entries of the shared structure table; a run of equal rows shares one entry, and the same
    /// structure may sit in two entries when other structures run between it.
    shapes: Arc<Vec<RowShape>>,
    /// Structure id of every row.
    row_shapes: Vec<u32>,
    /// Whether the path dictionary described every recorded row.
    complete: bool,
}

impl RemainderShape {
    /// Returns the number of recorded rows.
    pub fn row_count(&self) -> usize {
        self.row_shapes.len()
    }

    /// Returns the structure of row `index`.
    ///
    /// Returns `None` when the shape has no such row, which a reader must treat as undescribed.
    pub fn row(&self, index: usize) -> Option<&RowShape> {
        self.shapes.get(*self.row_shapes.get(index)? as usize)
    }

    /// Returns the structure id of row `index`, or `None` when the shape has no such row.
    pub fn row_id(&self, index: usize) -> Option<u32> {
        self.row_shapes.get(index).copied()
    }

    /// Returns the number of entries of the shared structure table.
    ///
    /// This counts table entries, not distinct structures: a structure that appears in two runs has
    /// one entry per run.
    pub fn shape_count(&self) -> usize {
        self.shapes.len()
    }

    /// Returns the interned nodes; the parent of a node always precedes it.
    pub fn nodes(&self) -> &[ShapeNode] {
        &self.dict.nodes
    }

    /// Returns whether the path dictionary described every recorded row.
    ///
    /// An incomplete shape must be ignored.
    pub fn is_complete(&self) -> bool {
        self.complete
    }

    /// Estimates the heap bytes the structure retains.
    ///
    /// The estimate follows the actual capacities, counts the dictionary and the row structures
    /// shared by derived shapes once, and is not the peak of a recording: the interning tables and
    /// the row buffer only exist while a batch is encoded.
    pub fn aux_bytes(&self) -> usize {
        let nodes = self.dict.nodes.capacity() * size_of::<ShapeNode>()
            + self
                .dict
                .nodes
                .iter()
                .map(|node| node.segment.capacity())
                .sum::<usize>();
        let shapes = self.shapes.capacity() * size_of::<RowShape>()
            + self
                .shapes
                .iter()
                .map(|shape| shape.nodes.capacity() * size_of::<u32>())
                .sum::<usize>();
        nodes + shapes + self.row_shapes.capacity() * size_of::<u32>()
    }

    /// Returns the rows `indices` in that order, sharing the dictionaries of the shape.
    ///
    /// An index without a row records an undescribed row.
    fn take_rows(&self, indices: &[usize]) -> Self {
        let row_shapes = indices
            .iter()
            .map(|index| self.row_shapes.get(*index).copied().unwrap_or(u32::MAX))
            .collect();
        Self {
            dict: Arc::clone(&self.dict),
            shapes: Arc::clone(&self.shapes),
            row_shapes,
            complete: self.complete,
        }
    }

    /// Returns the rows `offset..offset + len`, sharing the dictionaries of the shape.
    fn slice_rows(&self, offset: usize, len: usize) -> Self {
        let row_shapes = self
            .row_shapes
            .get(offset..offset.saturating_add(len))
            .unwrap_or_default()
            .to_vec();
        Self {
            dict: Arc::clone(&self.dict),
            shapes: Arc::clone(&self.shapes),
            row_shapes,
            complete: self.complete,
        }
    }
}

/// A JSON2 runtime column together with the remainder structure recorded while it was encoded.
///
/// The structure is bound to the exact array it was recorded for. A reordered or sliced column has
/// to be produced by [`Self::take`] or [`Self::slice`], which carry the structure of the very same
/// rows along, so a structure can never be applied to another column or to another row order.
#[derive(Debug)]
pub struct ShapedJson2Array {
    array: ArrayRef,
    shape: RemainderShape,
}

impl ShapedJson2Array {
    /// Binds `shape`, which was recorded while `array` was encoded, to `array`.
    pub(crate) fn new(array: ArrayRef, shape: RemainderShape) -> Self {
        Self { array, shape }
    }

    /// Returns the encoded column.
    pub fn array(&self) -> &ArrayRef {
        &self.array
    }

    /// Returns the remainder structure recorded while the column was encoded.
    pub fn remainder_shape(&self) -> &RemainderShape {
        &self.shape
    }

    /// Returns rows `indices` of the column in that order, with the structure of the same rows.
    ///
    /// Returns an error for an index the column has no row for, because the structure could not
    /// follow such a take.
    pub fn take(&self, indices: &[usize]) -> Result<Self> {
        let rows = self.array.len();
        if let Some(index) = indices.iter().find(|index| **index >= rows) {
            return UnexpectedSnafu {
                reason: format!("take index {index} is out of bounds for {rows} rows"),
            }
            .fail();
        }

        let taken = UInt64Array::from_iter_values(indices.iter().map(|index| *index as u64));
        let array =
            crate::compute::take(self.array.as_ref(), &taken, None).context(ArrowComputeSnafu)?;
        Ok(Self {
            array,
            shape: self.shape.take_rows(indices),
        })
    }

    /// Returns rows `offset..offset + len` of the column, with the structure of the same rows.
    ///
    /// A range that reaches past the end keeps the rows that exist.
    pub fn slice(&self, offset: usize, len: usize) -> Self {
        let offset = offset.min(self.array.len());
        let len = len.min(self.array.len() - offset);
        Self {
            array: self.array.slice(offset, len),
            shape: self.shape.slice_rows(offset, len),
        }
    }
}

/// The interned paths of one encoded batch, kept as the node list only.
#[derive(Debug)]
struct ShapeDict {
    nodes: Vec<ShapeNode>,
}

impl ShapeDict {
    /// Creates a dictionary holding only the root of a shape.
    fn new() -> Self {
        Self {
            nodes: vec![ShapeNode {
                parent: None,
                segment: String::new(),
                array: false,
            }],
        }
    }
}

/// Interns the paths of one encoded batch; its lookup tables are dropped once it is finished.
#[derive(Debug)]
struct ShapeInterner {
    dict: ShapeDict,
    /// Children of each node keyed by object field name.
    fields: HashMap<u32, HashMap<String, u32>>,
    /// Element marker of each array-valued node.
    elements: HashMap<u32, u32>,
}

impl ShapeInterner {
    fn new() -> Self {
        Self {
            dict: ShapeDict::new(),
            fields: HashMap::new(),
            elements: HashMap::new(),
        }
    }

    /// Returns the node of the field `name` under `parent`, interning it on demand.
    fn field(&mut self, parent: u32, name: &str) -> Option<u32> {
        if let Some(node) = self.fields.get(&parent).and_then(|x| x.get(name)) {
            return Some(*node);
        }
        let node = u32::try_from(self.dict.nodes.len()).ok()?;
        self.dict.nodes.push(ShapeNode {
            parent: Some(parent),
            segment: name.to_string(),
            array: false,
        });
        self.fields
            .entry(parent)
            .or_default()
            .insert(name.to_string(), node);
        Some(node)
    }

    /// Returns the element marker of the array-valued `parent`, interning it on demand.
    fn element(&mut self, parent: u32) -> Option<u32> {
        if let Some(node) = self.elements.get(&parent) {
            return Some(*node);
        }
        let node = u32::try_from(self.dict.nodes.len()).ok()?;
        self.dict.nodes.push(ShapeNode {
            parent: Some(parent),
            segment: String::new(),
            array: true,
        });
        self.elements.insert(parent, node);
        Some(node)
    }

    /// Returns the interned paths, dropping what only the recording needed.
    fn finish(self) -> ShapeDict {
        self.dict
    }
}

/// Receives the remainder structure while [`append_json_variant`] writes it.
///
/// Every method defaults to doing nothing, so an encoder without a recorder behaves and compiles
/// exactly as before.
pub(crate) trait RemainderShapeRecorder {
    /// Ends the row being described.
    fn end_row(&mut self) {}

    /// Ends the row being described as a null remainder cell.
    fn push_null(&mut self) {}

    /// Enters the object field `name` of the node being described.
    fn enter_field(&mut self, _name: &str) {}

    /// Enters the element marker of the array-valued node being described.
    fn enter_element(&mut self) {}

    /// Leaves the node entered last.
    fn leave(&mut self) {}

    /// Marks the row being described as not describable by the recorder.
    fn mark_unknown(&mut self) {}
}

impl RemainderShapeRecorder for () {}

/// Builds the [`RemainderShape`] of one encoded batch.
#[derive(Debug)]
pub(crate) struct ShapeRecorder {
    interner: ShapeInterner,
    shapes: Vec<RowShape>,
    row_shapes: Vec<u32>,
    /// Path of the value being described.
    stack: Vec<u32>,
    /// Nodes of the row being described.
    row_nodes: Vec<u32>,
    row_unknown: bool,
    complete: bool,
}

impl ShapeRecorder {
    /// Creates a recorder that has not described a row yet.
    pub(crate) fn new() -> Self {
        Self {
            interner: ShapeInterner::new(),
            shapes: Vec::new(),
            row_shapes: Vec::new(),
            stack: vec![SHAPE_ROOT],
            row_nodes: Vec::new(),
            row_unknown: false,
            complete: true,
        }
    }

    /// Returns the recorded structure.
    pub(crate) fn finish(self) -> RemainderShape {
        RemainderShape {
            dict: Arc::new(self.interner.finish()),
            shapes: Arc::new(self.shapes),
            row_shapes: self.row_shapes,
            complete: self.complete,
        }
    }

    /// Ends the row being described.
    fn end(&mut self, unknown: bool) {
        if unknown {
            self.row_nodes.clear();
        }
        self.row_nodes.sort_unstable();
        self.row_nodes.dedup();

        // A run of equal rows shares one structure. The node ids are compared exactly, so two
        // different path sets are never merged.
        let shape = if let Some(shape) = self.shapes.last()
            && shape.unknown == unknown
            && shape.nodes == self.row_nodes
        {
            u32::try_from(self.shapes.len() - 1).unwrap_or(u32::MAX)
        } else if let Ok(shape) = u32::try_from(self.shapes.len()) {
            self.shapes.push(RowShape {
                nodes: self.row_nodes.clone(),
                unknown,
            });
            shape
        } else {
            self.complete = false;
            u32::MAX
        };

        self.row_shapes.push(shape);
        self.row_nodes.clear();
        self.row_unknown = false;
        self.stack.truncate(1);
    }

    /// Enters `node` under the node being described, staying on it when the id is exhausted.
    fn enter(&mut self, node: Option<u32>) {
        let parent = self.stack.last().copied().unwrap_or(SHAPE_ROOT);
        let node = match node {
            Some(node) => node,
            None => {
                self.complete = false;
                parent
            }
        };
        self.row_nodes.push(node);
        self.stack.push(node);
    }
}

impl RemainderShapeRecorder for ShapeRecorder {
    fn end_row(&mut self) {
        let unknown = std::mem::take(&mut self.row_unknown);
        self.end(unknown);
    }

    fn push_null(&mut self) {
        self.end(false);
    }

    fn enter_field(&mut self, name: &str) {
        let parent = self.stack.last().copied().unwrap_or(SHAPE_ROOT);
        let node = self.interner.field(parent, name);
        self.enter(node);
    }

    fn enter_element(&mut self) {
        let parent = self.stack.last().copied().unwrap_or(SHAPE_ROOT);
        let node = self.interner.element(parent);
        self.enter(node);
    }

    fn leave(&mut self) {
        if self.stack.len() > 1 {
            self.stack.pop();
        }
    }

    fn mark_unknown(&mut self) {
        self.row_unknown = true;
    }
}

/// Encodes JSON values as an unshredded Parquet Variant array.
///
/// `None` represents an Arrow null while `Some(Value::Null)` represents a JSON
/// null, preserving the distinction required by JSON2.
#[cfg(test)]
pub(crate) fn json_values_to_variant(values: &[Option<serde_json::Value>]) -> Result<ArrayRef> {
    let mut builder = VariantArrayBuilder::new(values.len());
    for value in values {
        match value {
            Some(value) => append_json_value(&mut builder, value).context(ArrowComputeSnafu)?,
            None => builder.append_null(),
        }
    }
    Ok(ArrayRef::from(builder.build()))
}

/// Encodes JSON variants as an unshredded Parquet Variant array.
#[cfg(test)]
pub(crate) fn json_variants_to_variant(values: &[Option<JsonVariant>]) -> Result<ArrayRef> {
    let mut builder = VariantArrayBuilder::new(values.len());
    for value in values {
        match value {
            Some(value) => {
                append_json_variant(&mut builder, value, &mut ()).context(ArrowComputeSnafu)?
            }
            None => builder.append_null(),
        }
    }
    Ok(ArrayRef::from(builder.build()))
}

pub(super) fn append_json_variant<R: RemainderShapeRecorder>(
    builder: &mut impl VariantBuilderExt,
    value: &JsonVariant,
    recorder: &mut R,
) -> std::result::Result<(), ArrowError> {
    match value {
        JsonVariant::Null => builder.append_value(Variant::Null),
        JsonVariant::Bool(value) => builder.append_value(*value),
        JsonVariant::Number(JsonNumber::PosInt(value)) => {
            if let Ok(value) = i64::try_from(*value) {
                builder.append_value(value);
            } else {
                append_large_u64(builder, *value)?;
            }
        }
        JsonVariant::Number(JsonNumber::NegInt(value)) => builder.append_value(*value),
        JsonVariant::Number(JsonNumber::Float(value)) => {
            if value.0.is_finite() {
                builder.append_value(value.0)
            } else {
                builder.append_value("NaN")
            }
        }
        JsonVariant::String(value) => builder.append_value(value.as_str()),
        JsonVariant::Array(values) => {
            let mut list = builder.try_new_list()?;
            let elements = !values.is_empty();
            if elements {
                recorder.enter_element();
            }
            for value in values {
                append_json_variant(&mut list, value, recorder)?;
            }
            if elements {
                recorder.leave();
            }
            list.finish();
        }
        JsonVariant::Object(values) => {
            let mut object = builder.try_new_object()?;
            for (name, value) in values {
                recorder.enter_field(name);
                append_json_variant(
                    &mut ObjectFieldBuilder::new(name, &mut object),
                    value,
                    recorder,
                )?;
                recorder.leave();
            }
            object.finish();
        }
        JsonVariant::Variant(value) => {
            recorder.mark_unknown();
            let value = decode_json_variant(value)
                .map_err(|e| ArrowError::JsonError(format!("Failed to decode JSONB: {e}")))?;
            append_json_value(builder, &value)?;
        }
    }
    Ok(())
}

pub(super) fn append_json_variant_ref<R: RemainderShapeRecorder>(
    builder: &mut impl VariantBuilderExt,
    value: &JsonVariantRef<'_>,
    recorder: &mut R,
) -> std::result::Result<(), ArrowError> {
    match value {
        JsonVariantRef::Null => builder.append_value(Variant::Null),
        JsonVariantRef::Bool(value) => builder.append_value(*value),
        JsonVariantRef::Number(JsonNumber::PosInt(value)) => {
            if let Ok(value) = i64::try_from(*value) {
                builder.append_value(value);
            } else {
                append_large_u64(builder, *value)?;
            }
        }
        JsonVariantRef::Number(JsonNumber::NegInt(value)) => builder.append_value(*value),
        JsonVariantRef::Number(JsonNumber::Float(value)) => {
            if value.0.is_finite() {
                builder.append_value(value.0)
            } else {
                builder.append_value("NaN")
            }
        }
        JsonVariantRef::String(value) => builder.append_value(*value),
        JsonVariantRef::Array(values) => {
            let mut list = builder.try_new_list()?;
            let elements = !values.is_empty();
            if elements {
                recorder.enter_element();
            }
            for value in values {
                append_json_variant_ref(&mut list, value, recorder)?;
            }
            if elements {
                recorder.leave();
            }
            list.finish();
        }
        JsonVariantRef::Object(values) => {
            let mut object = builder.try_new_object()?;
            for (name, value) in values {
                recorder.enter_field(name);
                append_json_variant_ref(
                    &mut ObjectFieldBuilder::new(name, &mut object),
                    value,
                    recorder,
                )?;
                recorder.leave();
            }
            object.finish();
        }
        JsonVariantRef::Variant(value) => {
            recorder.mark_unknown();
            let value = decode_json_variant(value)
                .map_err(|e| ArrowError::JsonError(format!("Failed to decode JSONB: {e}")))?;
            append_json_value(builder, &value)?;
        }
    }
    Ok(())
}

fn append_json_value(
    builder: &mut impl VariantBuilderExt,
    value: &serde_json::Value,
) -> std::result::Result<(), ArrowError> {
    match value {
        serde_json::Value::Null => builder.append_value(Variant::Null),
        serde_json::Value::Bool(value) => builder.append_value(*value),
        serde_json::Value::Number(value) => {
            if let Some(value) = value.as_i64() {
                builder.append_value(value);
            } else if let Some(value) = value.as_u64() {
                append_large_u64(builder, value)?;
            } else if let Some(value) = value.as_f64() {
                builder.append_value(value);
            } else {
                return Err(ArrowError::InvalidArgumentError(format!(
                    "Failed to encode JSON number as Variant: {value}"
                )));
            }
        }
        serde_json::Value::String(value) => builder.append_value(value.as_str()),
        serde_json::Value::Array(values) => {
            let mut list = builder.try_new_list()?;
            for value in values {
                append_json_value(&mut list, value)?;
            }
            list.finish();
        }
        serde_json::Value::Object(values) => {
            let mut object = builder.try_new_object()?;
            for (name, value) in values {
                append_json_value(&mut ObjectFieldBuilder::new(name, &mut object), value)?;
            }
            object.finish();
        }
    }
    Ok(())
}

/// Parquet Variant has no unsigned integer primitive. Treat u64 as i64 first, then use Decimal16
/// to represent large (larger than i64::MAX) u64.
fn append_large_u64(
    builder: &mut impl VariantBuilderExt,
    value: u64,
) -> std::result::Result<(), ArrowError> {
    // Parquet Variant has no unsigned integer primitive. Decimal16 preserves the full u64 range.
    let value = VariantDecimal16::try_new(value as i128, 0).map_err(|e| {
        ArrowError::InvalidArgumentError(format!(
            "Failed to encode JSON large integer as Variant Decimal16: {e}"
        ))
    })?;
    builder.append_value(value);
    Ok(())
}

/// Decodes an unshredded Parquet Variant array into JSON values.
pub fn variant_to_json_values(array: &ArrayRef) -> Result<Vec<Option<serde_json::Value>>> {
    let variants = VariantArray::try_new(array.as_ref()).context(ArrowComputeSnafu)?;
    (0..variants.len())
        .map(|i| {
            if variants.is_null(i) {
                Ok(None)
            } else {
                variants
                    .try_value(i)
                    .and_then(|x| x.to_json_value())
                    .context(ArrowComputeSnafu)
                    .map(Some)
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn test_variant_field_matches_canonical_layout() {
        let expected = VariantArrayBuilder::new(0)
            .build()
            .field("remainder")
            .with_nullable(true);
        assert_eq!(expected, variant_field("remainder", true));
    }

    #[test]
    fn test_variant_json_round_trip() -> Result<()> {
        let values = vec![
            None,
            Some(serde_json::Value::Null),
            Some(json!({})),
            Some(json!({"nested": {"items": [1, "two", null]}})),
            Some(json!({"unicode": "\u{503c}"})),
            Some(json!({"max_u64": u64::MAX})),
        ];

        let array = json_values_to_variant(&values)?;
        assert_eq!(values, variant_to_json_values(&array)?);

        let variants = values
            .clone()
            .into_iter()
            .map(|x| x.map(JsonVariant::from))
            .collect::<Vec<_>>();
        let array = json_variants_to_variant(&variants)?;
        assert_eq!(values, variant_to_json_values(&array)?);

        let variants = [Some(JsonVariant::Variant(
            jsonb::parse_value(br#"{"nested": true}"#).unwrap().to_vec(),
        ))];
        let array = json_variants_to_variant(&variants)?;
        assert_eq!(
            vec![Some(json!({"nested": true}))],
            variant_to_json_values(&array)?
        );
        Ok(())
    }
}
