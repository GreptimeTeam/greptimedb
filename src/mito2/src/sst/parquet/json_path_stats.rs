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

//! Per-SST JSON2 remainder path statistics.
//!
//! [`PathStatsBuilder`] records which JSON2 remainder paths occur in each row group of the file it
//! tracks and encodes them into the footer entry
//! [`JSON2_REMAINDER_PATHS_KEY`](crate::sst::parquet::JSON2_REMAINDER_PATHS_KEY).
//!
//! Only the root `!__remainder__!` of a JSON2 layout v2 column is described, and every path is
//! relative to the JSON object of that column, which is looked up by its exact physical column name.
//! Object segments are exact keys, so the key `"a.b"` is the one-segment path `["a.b"]` and stays
//! distinct from the two-segment path `["a", "b"]`. Explicit (promoted) children of the root struct
//! are not described. Nesting is read through the native Variant accessors, so no JSON value is
//! rebuilt.
//!
//! A recorded path means some row of the row group holds a value or a JSON null there. Each array
//! layer adds one shared element marker node: a path below an array records the keys that occur in
//! at least one element, not the element index, while a literal object key such as `"0"`, `"[*]"`
//! or `""` stays a distinct key segment. An empty array records no element marker.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::mem;

use datatypes::arrow::array::{Array, StructArray};
use datatypes::arrow::datatypes::SchemaRef;
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::arrow_array::binary_array_value;
use datatypes::extension::json::{
    JSON2_REMAINDER_FIELD_NAME, is_json2_extension_type, json2_remainder_field,
};
use parquet::file::metadata::KeyValue;
use parquet::variant::{Variant, VariantArray};
use serde::Serialize;

use crate::sst::parquet::JSON2_REMAINDER_PATHS_KEY;

/// Node id of the synthetic root that parents the node of every JSON2 column of a file.
const ROOT: u32 = 0;

/// Version of the encoded payload.
const FORMAT_VERSION: u8 = 2;

/// Maximum encoded footer value, including its checksum; not a resident-memory limit.
const MAX_ENCODED_SIZE: usize = 256 * 1024;
// These upper bounds include commas, the largest encoded IDs/row count, and the checksum.
const BASE_SIZE: usize = 70;
const NODE_SIZE: usize = 35;
const GROUP_SIZE: usize = 53;
const ID_SIZE: usize = 11;

fn charge(size: &mut usize, bytes: usize) -> bool {
    match size.checked_add(bytes) {
        Some(total) if total <= MAX_ENCODED_SIZE => {
            *size = total;
            true
        }
        _ => false,
    }
}

fn escaped_len(segment: &str) -> usize {
    if segment.len() > MAX_ENCODED_SIZE {
        return MAX_ENCODED_SIZE + 1;
    }
    let mut len = 0usize;
    for byte in segment.bytes() {
        len = len.saturating_add(match byte {
            b'"' | b'\\' | b'\x08' | b'\t' | b'\n' | b'\x0c' | b'\r' => 2,
            0..=0x1f => 6,
            _ => 1,
        });
        if len > MAX_ENCODED_SIZE {
            break;
        }
    }
    len
}

/// Child name of the Variant metadata part.
const VARIANT_METADATA_FIELD: &str = "metadata";

/// Child name of the Variant value part.
const VARIANT_VALUE_FIELD: &str = "value";

/// Builds the JSON2 remainder path statistics of one SST while its writer appends batches.
///
/// The builder must be created per file and receive every batch of that file, in file order, with
/// the `row_group_rows` the writer cuts row groups at. Row groups are cut every `row_group_rows`
/// rows from the start of the file like the Parquet writers do, so the last one may be shorter.
/// A batch whose schema differs from the first one drops the statistics of the file.
pub(crate) struct PathStatsBuilder {
    row_group_rows: usize,
    /// Trie shared by every JSON2 column of the file.
    trie: PathTrie,
    /// Trie node of each described root column, keyed by the column name.
    roots: BTreeMap<String, u32>,
    /// Schema of the file, known once the first batch was inspected.
    schema: Option<SchemaRef>,
    /// Batch column index and trie node of every described root column.
    columns: Vec<(usize, u32)>,
    /// Row group being built.
    current: GroupPaths,
    /// Completed row groups, in file order.
    groups: Vec<EncodedGroup>,
    encoded_size: usize,
    /// Set when the first batch has no JSON2 column, which no later batch can change.
    disabled: bool,
    /// Set when the statistics must be dropped: the schema changed, a root column could not be
    /// registered, or the size limit was exceeded.
    dropped: bool,
}

impl PathStatsBuilder {
    /// Creates a builder for a file whose row groups hold `row_group_rows` rows.
    pub(crate) fn new(row_group_rows: usize) -> Self {
        Self {
            row_group_rows: row_group_rows.max(1),
            trie: PathTrie::new(),
            roots: BTreeMap::new(),
            schema: None,
            columns: Vec::new(),
            current: GroupPaths::default(),
            groups: Vec::new(),
            encoded_size: BASE_SIZE,
            disabled: false,
            dropped: false,
        }
    }

    /// Adds the next batch written to the file.
    pub(crate) fn update(&mut self, batch: &RecordBatch) {
        let rows = batch.num_rows();
        if self.disabled || self.dropped || rows == 0 {
            return;
        }
        if !self.detect(batch) {
            if self.dropped {
                self.drop_stats();
            }
            return;
        }

        let columns = self.remainders(batch);
        let mut offset = 0;
        while offset < rows {
            if self.current.rows == 0 && !charge(&mut self.encoded_size, GROUP_SIZE) {
                self.drop_stats();
                return;
            }
            let len = (self.row_group_rows - self.current.rows).min(rows - offset);
            if !self.record_slice(&columns, offset, len) {
                self.drop_stats();
                return;
            }
            offset += len;
            if self.current.rows == self.row_group_rows {
                self.close_group();
            }
        }
    }

    fn drop_stats(&mut self) {
        self.trie.nodes = Vec::new();
        self.trie.children = HashMap::new();
        self.trie.array_children = HashMap::new();
        self.roots = BTreeMap::new();
        self.schema = None;
        self.columns = Vec::new();
        self.current = GroupPaths::default();
        self.groups = Vec::new();
        self.dropped = true;
    }

    /// Returns the footer entry of the file, or nothing when the file has no describable paths.
    pub(crate) fn finish(mut self) -> Option<KeyValue> {
        if self.dropped || self.roots.is_empty() {
            return None;
        }
        if self.current.rows > 0 {
            self.close_group();
        }
        if self.groups.is_empty() {
            return None;
        }

        let payload = self.encode()?;
        if payload.len() > MAX_ENCODED_SIZE {
            return None;
        }
        Some(KeyValue::new(
            JSON2_REMAINDER_PATHS_KEY.to_string(),
            payload,
        ))
    }

    /// Inspects the schema of the first batch of the file.
    ///
    /// Returns `false` when the statistics must be dropped, either because the schema changed
    /// later or because a root column cannot be described.
    fn detect(&mut self, batch: &RecordBatch) -> bool {
        let schema = batch.schema();
        if let Some(detected) = &self.schema {
            if detected.as_ref() != schema.as_ref() {
                self.dropped = true;
                return false;
            }
            return true;
        }

        for (index, field) in schema.fields().iter().enumerate() {
            // The extension check keeps the metadata parse of `json2_remainder_field` off every
            // column that is not JSON2 at all, and only a layout v2 column has a Variant remainder.
            if !is_json2_extension_type(field) {
                continue;
            }
            if json2_remainder_field(field).ok().flatten().is_none() {
                continue;
            }
            let Some(root) = self.register_root(field.name()) else {
                self.dropped = true;
                return false;
            };
            self.columns.push((index, root));
        }
        // A file whose first batch has no JSON2 remainder cannot gain one later, and must not
        // collect empty row groups before it is known to be undescribed.
        self.disabled = self.columns.is_empty();
        if self.disabled {
            return false;
        }
        self.schema = Some(schema);
        true
    }

    /// Returns the trie node of the root column `name`.
    fn register_root(&mut self, name: &str) -> Option<u32> {
        if !self.roots.contains_key(name) && !charge(&mut self.encoded_size, ID_SIZE) {
            return None;
        }
        let root = self.trie.intern(ROOT, name, &mut self.encoded_size)?;
        self.roots.insert(name.to_string(), root);
        Some(root)
    }

    /// Locates the remainder parts of the described root columns of `batch`.
    fn remainders(&self, batch: &RecordBatch) -> Vec<RootColumn> {
        let mut columns = Vec::with_capacity(self.columns.len());
        for (index, root) in &self.columns {
            let variants = batch
                .column(*index)
                .as_any()
                .downcast_ref::<StructArray>()
                .and_then(|column| column.column_by_name(JSON2_REMAINDER_FIELD_NAME))
                .and_then(|remainder| remainder.as_any().downcast_ref::<StructArray>())
                .and_then(unshredded_variant);
            columns.push(RootColumn {
                root: *root,
                variants,
            });
        }
        columns
    }

    /// Records rows `offset..offset + len` of `batch` into the row group being built.
    fn record_slice(&mut self, columns: &[RootColumn], offset: usize, len: usize) -> bool {
        {
            let mut recorder = Recorder {
                trie: &mut self.trie,
                group: &mut self.current,
                encoded_size: &mut self.encoded_size,
            };
            for column in columns {
                let recorded = match &column.variants {
                    Some(variants) => recorder.record_column(column.root, variants, offset, len),
                    None => recorder
                        .group
                        .mark_opaque(column.root, recorder.encoded_size),
                };
                if !recorded {
                    return false;
                }
            }
        }

        self.current.rows += len;
        true
    }

    /// Closes the row group being built.
    fn close_group(&mut self) {
        let group = mem::take(&mut self.current);
        let mut nodes: Vec<_> = group.nodes.into_iter().collect();
        let mut opaque: Vec<_> = group.opaque.into_iter().collect();
        nodes.sort_unstable();
        opaque.sort_unstable();
        self.groups.push(EncodedGroup {
            rows: group.rows as u64,
            nodes,
            opaque,
        });
    }

    /// Encodes the payload.
    fn encode(self) -> Option<String> {
        let mut nodes = Vec::with_capacity(self.trie.nodes.len());
        for (id, node) in self.trie.nodes.into_iter().enumerate() {
            let id = u32::try_from(id).ok()?;
            nodes.push(EncodedNode {
                parent: (id != ROOT).then_some(node.parent),
                segment: node.segment,
                array: node.array,
            });
        }
        let roots = self.roots.into_values().collect();
        let encoded = EncodedStats {
            version: FORMAT_VERSION,
            nodes,
            roots,
            groups: self.groups,
        };
        // The checksum prefix covers bit flips that leave a well-formed payload behind.
        let body = serde_json::to_string(&encoded).ok()?;
        Some(format!("{:08x}{body}", crc32fast::hash(body.as_bytes())))
    }
}

/// One JSON2 root column of a batch and the location of its remainders.
struct RootColumn {
    /// Trie node of the column name.
    root: u32,
    /// Unshredded Variant parts, or `None` when the column does not use that layout.
    variants: Option<VariantArray>,
}

/// Returns the parts of an unshredded Variant struct.
///
/// Any other layout, including a shredded Variant and a Variant without both parts, is not
/// described: its typed parts would have to be reconstructed, so the caller treats the column as
/// unknown.
fn unshredded_variant(structs: &StructArray) -> Option<VariantArray> {
    // Exactly the two-part layout, with both parts present under their canonical names.
    if structs.num_columns() != 2
        || structs.column_by_name(VARIANT_METADATA_FIELD).is_none()
        || structs.column_by_name(VARIANT_VALUE_FIELD).is_none()
    {
        return None;
    }

    let variants = VariantArray::try_new(structs).ok()?;
    if variants.typed_value_column().is_some() {
        return None;
    }
    Some(variants)
}

/// Records the remainder paths of one row group.
struct Recorder<'a> {
    trie: &'a mut PathTrie,
    group: &'a mut GroupPaths,
    encoded_size: &'a mut usize,
}

impl Recorder<'_> {
    /// Records rows `offset..offset + len` of one root column.
    fn record_column(
        &mut self,
        root: u32,
        variants: &VariantArray,
        offset: usize,
        len: usize,
    ) -> bool {
        if !self.group.add(root, self.encoded_size) {
            return false;
        }
        // Nothing below a column that is already unknown can be decided by later rows.
        if self.group.is_opaque(root) {
            return true;
        }

        let metadata = variants.metadata_column();
        let value = variants.value_column();
        for index in offset..offset + len {
            // A null Variant cell, or a null part, describes no path.
            if variants.is_null(index) || value.is_null(index) || metadata.is_null(index) {
                continue;
            }
            // `binary_array_value` documents that it does not check for nulls.
            let metadata_bytes = binary_array_value(metadata, index);
            let value_bytes = binary_array_value(value, index);
            if metadata_bytes.is_empty() || value_bytes.is_empty() {
                return self.group.mark_opaque(root, self.encoded_size);
            }
            let variant = Variant::new(metadata_bytes, value_bytes);
            if !self.record_children(root, variant) {
                return false;
            }
        }
        true
    }

    /// Records the object fields or array elements of `value` under `parent`.
    fn record_children(&mut self, parent: u32, value: Variant<'_, '_>) -> bool {
        match value {
            Variant::Object(object) => {
                for (segment, child) in object.iter() {
                    let Some(node) = self.trie.intern(parent, segment, self.encoded_size) else {
                        return false;
                    };
                    if !self.group.add(node, self.encoded_size)
                        || !self.record_children(node, child)
                    {
                        return false;
                    }
                }
                true
            }
            Variant::List(list) => {
                if list.is_empty() {
                    return true;
                }
                let Some(elements) = self.trie.intern_array(parent, self.encoded_size) else {
                    return false;
                };
                if !self.group.add(elements, self.encoded_size) {
                    return false;
                }
                for element in list.iter() {
                    if !self.record_children(elements, element) {
                        return false;
                    }
                }
                true
            }
            _ => true,
        }
    }
}

/// Interns the path segments of one file so equal segments are stored once.
struct PathTrie {
    /// Nodes indexed by id. [`ROOT`] is the synthetic root and has no parent.
    nodes: Vec<Node>,
    /// Children of each node, keyed by segment.
    children: HashMap<u32, HashMap<String, u32>>,
    /// Element marker of an array-valued node.
    array_children: HashMap<u32, u32>,
}

impl PathTrie {
    fn new() -> Self {
        Self {
            nodes: vec![Node {
                parent: ROOT,
                segment: String::new(),
                array: false,
            }],
            children: HashMap::new(),
            array_children: HashMap::new(),
        }
    }

    /// Returns the node of `segment` under `parent`, creating it on demand.
    ///
    /// Returns `None` when the node cannot be recorded within the size limit.
    fn intern(&mut self, parent: u32, segment: &str, size: &mut usize) -> Option<u32> {
        if let Some(node) = self.children.get(&parent).and_then(|x| x.get(segment)) {
            return Some(*node);
        }

        if !charge(size, NODE_SIZE.saturating_add(escaped_len(segment))) {
            return None;
        }
        let node = u32::try_from(self.nodes.len()).ok()?;
        self.nodes.push(Node {
            parent,
            segment: segment.to_string(),
            array: false,
        });
        self.children
            .entry(parent)
            .or_default()
            .insert(segment.to_string(), node);
        Some(node)
    }

    /// Returns the element marker shared by every array below `parent`.
    fn intern_array(&mut self, parent: u32, size: &mut usize) -> Option<u32> {
        if let Some(node) = self.array_children.get(&parent) {
            return Some(*node);
        }

        if !charge(size, NODE_SIZE) {
            return None;
        }
        let node = u32::try_from(self.nodes.len()).ok()?;
        self.nodes.push(Node {
            parent,
            segment: String::new(),
            array: true,
        });
        self.array_children.insert(parent, node);
        Some(node)
    }
}

/// One trie node: the segment leading to it and its parent.
struct Node {
    parent: u32,
    segment: String,
    /// Whether this node is the shared element marker of one array layer.
    array: bool,
}

/// Paths recorded in one row group.
#[derive(Default)]
struct GroupPaths {
    /// Rows of the row group.
    rows: usize,
    /// Ids of the nodes whose path occurs in the row group. Contains the node of every
    /// recorded ancestor.
    nodes: HashSet<u32>,
    /// Subset of [`Self::nodes`] whose paths below are not completely described.
    opaque: HashSet<u32>,
}

impl GroupPaths {
    /// Adds `node` to the paths of the row group.
    fn add(&mut self, node: u32, size: &mut usize) -> bool {
        if !self.nodes.contains(&node) {
            if !charge(size, ID_SIZE) {
                return false;
            }
            self.nodes.insert(node);
        }
        true
    }

    /// Marks the paths below `node` as not completely described.
    fn mark_opaque(&mut self, node: u32, size: &mut usize) -> bool {
        if !self.opaque.contains(&node) {
            let cost = ID_SIZE
                + if self.nodes.contains(&node) {
                    0
                } else {
                    ID_SIZE
                };
            if !charge(size, cost) {
                return false;
            }
            self.nodes.insert(node);
            self.opaque.insert(node);
        }
        true
    }

    /// Returns whether the paths below `node` of the row group are not completely described.
    fn is_opaque(&self, node: u32) -> bool {
        self.opaque.contains(&node)
    }
}

/// Encoded statistics of one file.
#[derive(Serialize)]
struct EncodedStats {
    /// Format version, see [`FORMAT_VERSION`].
    version: u8,
    /// Trie nodes indexed by id; the first one is [`ROOT`].
    nodes: Vec<EncodedNode>,
    /// Trie node of each described root column.
    roots: Vec<u32>,
    /// Described row groups, in file order.
    groups: Vec<EncodedGroup>,
}

/// One encoded trie node.
#[derive(Serialize)]
struct EncodedNode {
    /// Parent node id, `None` for [`ROOT`].
    parent: Option<u32>,
    /// Segment leading from the parent to this node.
    #[serde(skip_serializing_if = "String::is_empty")]
    segment: String,
    /// Whether this node is the shared element marker of one array layer.
    #[serde(skip_serializing_if = "is_false")]
    array: bool,
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// One encoded row group.
#[derive(Serialize)]
struct EncodedGroup {
    /// Rows of the row group.
    rows: u64,
    /// Sorted node ids whose path occurs in the row group.
    nodes: Vec<u32>,
    /// Sorted node ids whose paths below are not completely described.
    opaque: Vec<u32>,
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datatypes::arrow::array::{ArrayRef, BinaryViewArray, Int64Array, StringArray};
    use datatypes::arrow::datatypes::{DataType, Field, Fields, Schema};
    use datatypes::extension::json::{Json2ExtensionType, JsonMetadata};
    use datatypes::json::JsonSettings;
    use parquet::arrow::ArrowWriter;
    use parquet::file::metadata::ParquetMetaData;
    use parquet::file::properties::WriterProperties;
    use parquet::variant::{VariantType, json_to_variant};
    use serde_json::json;

    use super::test_util::path_stats_json;
    use super::*;

    /// Returns a JSON2 layout v2 root column holding `values` as its remainder.
    fn json2_column(column: &str, values: &[Option<&str>]) -> (Field, ArrayRef) {
        let json: ArrayRef = Arc::new(StringArray::from(values.to_vec()));
        let remainder = json_to_variant(&json).unwrap();
        let remainder_field = Arc::new(remainder.field(JSON2_REMAINDER_FIELD_NAME));
        let remainder: ArrayRef = ArrayRef::from(remainder);
        let hot_field = Arc::new(Field::new("hot", DataType::Int64, true));
        let hot: ArrayRef = Arc::new(Int64Array::from(vec![Some(1_i64); values.len()]));

        let children = Fields::from(vec![remainder_field, hot_field]);
        let data = StructArray::new(children.clone(), vec![remainder, hot], None);
        let field = Field::new(column, DataType::Struct(children), true).with_extension_type(
            Json2ExtensionType::new(Arc::new(JsonMetadata::new(JsonSettings::default()))),
        );
        (field, Arc::new(data))
    }

    /// Returns the field and array of a legacy JSON2 column, which has no Variant remainder.
    fn legacy_column(column: &str, rows: usize) -> (Field, ArrayRef) {
        let child = Arc::new(Field::new("a", DataType::Int64, true));
        let children = Fields::from(vec![child]);
        let field = Field::new(column, DataType::Struct(children.clone()), true)
            .with_extension_type(Json2ExtensionType::new(Arc::new(JsonMetadata::new_v1(
                JsonSettings::default(),
            ))));
        let values: ArrayRef = Arc::new(Int64Array::from(vec![None::<i64>; rows]));
        let data = StructArray::new(children, vec![values], None);
        (field, Arc::new(data))
    }

    /// Returns the raw Variant parts of one JSON value.
    fn variant_parts(json: &str) -> (Vec<u8>, Vec<u8>) {
        let values: ArrayRef = Arc::new(StringArray::from(vec![Some(json)]));
        let variants = json_to_variant(&values).unwrap();
        let structs = variants.inner();
        let metadata = structs
            .column_by_name(VARIANT_METADATA_FIELD)
            .expect("metadata");
        let value = structs.column_by_name(VARIANT_VALUE_FIELD).expect("value");
        (
            binary_array_value(metadata, 0).to_vec(),
            binary_array_value(value, 0).to_vec(),
        )
    }

    /// Returns a JSON2 layout v2 root column with two rows: an empty value and `value`.
    fn raw_variant_column(column: &str, metadata: &[u8], value: &[u8]) -> (Field, ArrayRef) {
        let empty: &[u8] = b"";
        let metadata: ArrayRef = Arc::new(BinaryViewArray::from_iter([Some(metadata); 2]));
        let value: ArrayRef = Arc::new(BinaryViewArray::from_iter([Some(empty), Some(value)]));
        let children = Fields::from(vec![
            Arc::new(Field::new(
                VARIANT_METADATA_FIELD,
                DataType::BinaryView,
                true,
            )),
            Arc::new(Field::new(VARIANT_VALUE_FIELD, DataType::BinaryView, true)),
        ]);
        let remainder = Arc::new(
            Field::new(
                JSON2_REMAINDER_FIELD_NAME,
                DataType::Struct(children.clone()),
                true,
            )
            .with_extension_type(VariantType),
        );
        let remainders: ArrayRef =
            Arc::new(StructArray::new(children, vec![metadata, value], None));
        let field = Field::new(
            column,
            DataType::Struct(Fields::from(vec![Arc::clone(&remainder)])),
            true,
        )
        .with_extension_type(Json2ExtensionType::new(Arc::new(JsonMetadata::new(
            JsonSettings::default(),
        ))));
        let data = StructArray::new(Fields::from(vec![remainder]), vec![remainders], None);
        (field, Arc::new(data))
    }

    /// Returns a batch with one JSON2 layout v2 column.
    fn json2_batch(columns: &[(&str, &[Option<&str>])]) -> RecordBatch {
        let mut fields = Vec::with_capacity(columns.len());
        let mut arrays = Vec::with_capacity(columns.len());
        for (column, values) in columns {
            let (field, array) = json2_column(column, values);
            fields.push(field);
            arrays.push(array);
        }
        RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
    }

    /// Returns a batch with one JSON2 layout v2 column named `data`.
    fn one_column(values: &[Option<&str>]) -> RecordBatch {
        json2_batch(&[("data", values)])
    }

    /// Returns a batch with one non-JSON2 column.
    fn plain_batch(rows: i64) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            true,
        )]));
        let values: ArrayRef = Arc::new(Int64Array::from_iter_values(0..rows));
        RecordBatch::try_new(schema, vec![values]).unwrap()
    }

    /// Builds the footer entry of `batches`.
    fn build_stats(batches: &[RecordBatch], row_group_rows: usize) -> Option<KeyValue> {
        let mut builder = PathStatsBuilder::new(row_group_rows);
        for batch in batches {
            builder.update(batch);
        }
        builder.finish()
    }

    /// Writes `batches` as one file with the footer entry built from them.
    fn footer(batches: &[RecordBatch], row_group_rows: usize) -> ParquetMetaData {
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(row_group_rows))
            .set_key_value_metadata(Some(
                build_stats(batches, row_group_rows).into_iter().collect(),
            ))
            .build();
        let mut buffer = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buffer, batches[0].schema(), Some(props))
            .expect("create writer");
        for batch in batches {
            writer.write(batch).expect("write batch");
        }
        writer.close().expect("close writer")
    }

    /// Writes `batches` and asserts their direct footer payload equals `expected`.
    fn assert_footer_stats(
        batches: &[RecordBatch],
        row_group_rows: usize,
        expected: serde_json::Value,
    ) {
        let metadata = footer(batches, row_group_rows);
        let (_, stats) = path_stats_json(&metadata);
        assert_eq!(stats, expected);
    }

    #[test]
    fn test_cross_batch_tail_row_groups() {
        let batches = [
            one_column(&[Some(r#"{"a": 1}"#), Some(r#"{"b": 1}"#)]),
            one_column(&[Some(r#"{"c": 1}"#), Some(r#"{"d": 1}"#)]),
            one_column(&[Some(r#"{"e": 1}"#)]),
        ];
        let metadata = footer(&batches, 4);
        assert_eq!(2, metadata.num_row_groups());
        let (_, stats) = path_stats_json(&metadata);
        assert_eq!(
            stats,
            json!({
                "version": 2,
                "nodes": [
                    {"parent": null},
                    {"parent": 0, "segment": "data"},
                    {"parent": 1, "segment": "a"},
                    {"parent": 1, "segment": "b"},
                    {"parent": 1, "segment": "c"},
                    {"parent": 1, "segment": "d"},
                    {"parent": 1, "segment": "e"},
                ],
                "roots": [1],
                "groups": [
                    {"rows": 4, "nodes": [1, 2, 3, 4, 5], "opaque": []},
                    {"rows": 1, "nodes": [1, 6], "opaque": []},
                ],
            })
        );
    }

    #[test]
    fn test_group_ids_sorted_for_reverse_rows() {
        let batch = one_column(&[
            Some(r#"{"a": {"x": 1}}"#),
            Some(r#"{"a": {"y": 1}}"#),
            Some(r#"{"b": [{"c": 1}]}"#),
            Some(r#"{"b": [{"d": 1}]}"#),
            Some(r#"{"b": [{"d": 1}]}"#),
            Some(r#"{"b": [{"c": 1}]}"#),
            Some(r#"{"a": {"y": 1}}"#),
            Some(r#"{"a": {"x": 1}}"#),
        ]);
        let (payload, _) = path_stats_json(&footer(std::slice::from_ref(&batch), 4));
        assert_eq!(
            payload,
            concat!(
                r#"1f5ba2d0{"version":2,"nodes":[{"parent":null},{"parent":0,"segment":"data"},"#,
                r#"{"parent":1,"segment":"a"},{"parent":2,"segment":"x"},"#,
                r#"{"parent":2,"segment":"y"},{"parent":1,"segment":"b"},"#,
                r#"{"parent":5,"array":true},{"parent":6,"segment":"c"},"#,
                r#"{"parent":6,"segment":"d"}],"roots":[1],"#,
                r#""groups":[{"rows":4,"nodes":[1,2,3,4,5,6,7,8],"opaque":[]},"#,
                r#"{"rows":4,"nodes":[1,2,3,4,5,6,7,8],"opaque":[]}]}"#,
            )
        );
        for _ in 0..4 {
            let (repeated, _) = path_stats_json(&footer(std::slice::from_ref(&batch), 4));
            assert_eq!(payload, repeated);
        }
    }

    #[test]
    fn test_single_row_group_covers_batches() {
        let batches = [
            one_column(&[Some(r#"{"a": 1}"#), Some(r#"{"b": 1}"#)]),
            one_column(&[Some(r#"{"c": 1}"#)]),
        ];
        let metadata = footer(&batches, usize::MAX);
        assert_eq!(1, metadata.num_row_groups());
        let (_, stats) = path_stats_json(&metadata);
        assert_eq!(
            stats,
            json!({
                "version": 2,
                "nodes": [
                    {"parent": null},
                    {"parent": 0, "segment": "data"},
                    {"parent": 1, "segment": "a"},
                    {"parent": 1, "segment": "b"},
                    {"parent": 1, "segment": "c"},
                ],
                "roots": [1],
                "groups": [{"rows": 3, "nodes": [1, 2, 3, 4], "opaque": []}],
            })
        );
    }

    #[test]
    fn test_mixed_root_columns_share_the_trie() {
        let batch = json2_batch(&[
            ("j1", &[Some(r#"{"a": 1}"#), Some(r#"{"a": 2}"#)]),
            ("j2", &[Some(r#"{"b": 1}"#), Some(r#"{"b": 2}"#)]),
        ]);
        assert_footer_stats(
            &[batch],
            2,
            json!({
                "version": 2,
                "nodes": [
                    {"parent": null},
                    {"parent": 0, "segment": "j1"},
                    {"parent": 0, "segment": "j2"},
                    {"parent": 1, "segment": "a"},
                    {"parent": 2, "segment": "b"},
                ],
                "roots": [1, 2],
                "groups": [{"rows": 2, "nodes": [1, 2, 3, 4], "opaque": []}],
            }),
        );
    }

    #[test]
    fn test_opaque_ids_sorted_for_reverse_insertions() {
        let mut builder = PathStatsBuilder::new(8);
        for node in 1..=3 {
            assert!(builder.current.mark_opaque(node, &mut builder.encoded_size));
        }
        builder.current.rows = 8;
        builder.close_group();
        for node in (1..=3).rev() {
            assert!(builder.current.mark_opaque(node, &mut builder.encoded_size));
            assert!(builder.current.mark_opaque(node, &mut builder.encoded_size));
        }
        builder.current.rows = 8;
        builder.close_group();
        for group in &builder.groups {
            assert_eq!(group.rows, 8);
            assert_eq!(group.nodes, [1, 2, 3]);
            assert_eq!(group.opaque, [1, 2, 3]);
        }
    }

    #[test]
    fn test_empty_and_opaque_roots_accounted_for_in_each_group() {
        let (metadata, value) = variant_parts(r#"{"x": 1}"#);
        let (opaque_field, opaque_array) = raw_variant_column("opaque", &metadata, &value);
        let (empty_field, empty_array) = json2_column("empty", &[None, None]);
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![opaque_field, empty_field])),
            vec![opaque_array, empty_array],
        )
        .unwrap();
        assert_footer_stats(
            &[batch],
            1,
            json!({
                "version": 2,
                "nodes": [
                    {"parent": null},
                    {"parent": 0, "segment": "opaque"},
                    {"parent": 0, "segment": "empty"},
                    {"parent": 1, "segment": "x"},
                ],
                "roots": [2, 1],
                "groups": [
                    {"rows": 1, "nodes": [1, 2], "opaque": [1]},
                    {"rows": 1, "nodes": [1, 2, 3], "opaque": []},
                ],
            }),
        );
    }

    #[test]
    fn test_array_marker_nodes() {
        let batch = one_column(&[
            Some(r#"{"events": [{"b": 1}]}"#),
            Some(r#"{"events": [[{"b": 2}]]}"#),
            Some(r#"{"events": []}"#),
        ]);
        assert_footer_stats(
            &[batch],
            1,
            json!({
                "version": 2,
                "nodes": [
                    {"parent": null},
                    {"parent": 0, "segment": "data"},
                    {"parent": 1, "segment": "events"},
                    {"parent": 2, "array": true},
                    {"parent": 3, "segment": "b"},
                    {"parent": 3, "array": true},
                    {"parent": 5, "segment": "b"},
                ],
                "roots": [1],
                "groups": [
                    {"rows": 1, "nodes": [1, 2, 3, 4], "opaque": []},
                    {"rows": 1, "nodes": [1, 2, 3, 5, 6], "opaque": []},
                    {"rows": 1, "nodes": [1, 2], "opaque": []},
                ],
            }),
        );
    }

    #[test]
    fn test_exact_segments_and_empty_object_key() {
        let batch = one_column(&[
            Some(r#"{"a.b": 1}"#),
            Some(r#"{"a": {"b": 1}}"#),
            Some(r#"{"": 1}"#),
        ]);
        assert_footer_stats(
            &[batch],
            1,
            json!({
                "version": 2,
                "nodes": [
                    {"parent": null},
                    {"parent": 0, "segment": "data"},
                    {"parent": 1, "segment": "a.b"},
                    {"parent": 1, "segment": "a"},
                    {"parent": 3, "segment": "b"},
                    {"parent": 1},
                ],
                "roots": [1],
                "groups": [
                    {"rows": 1, "nodes": [1, 2], "opaque": []},
                    {"rows": 1, "nodes": [1, 3, 4], "opaque": []},
                    {"rows": 1, "nodes": [1, 5], "opaque": []},
                ],
            }),
        );
    }

    #[test]
    fn test_empty_variant_bytes_mark_root_opaque_per_group() {
        let (metadata, value) = variant_parts(r#"{"a": 1}"#);
        let (field, array) = raw_variant_column("data", &metadata, &value);
        let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![array]).unwrap();
        assert_footer_stats(
            &[batch],
            1,
            json!({
                "version": 2,
                "nodes": [
                    {"parent": null},
                    {"parent": 0, "segment": "data"},
                    {"parent": 1, "segment": "a"},
                ],
                "roots": [1],
                "groups": [
                    {"rows": 1, "nodes": [1], "opaque": [1]},
                    {"rows": 1, "nodes": [1, 2], "opaque": []},
                ],
            }),
        );
    }

    #[test]
    fn test_shredded_variant_layout_marks_root_opaque() {
        // A Variant with a typed part is not described: its values would have to be rebuilt.
        let children = Fields::from(vec![
            Arc::new(Field::new(
                VARIANT_METADATA_FIELD,
                DataType::BinaryView,
                true,
            )),
            Arc::new(Field::new(VARIANT_VALUE_FIELD, DataType::BinaryView, true)),
            Arc::new(Field::new("typed_value", DataType::Int64, true)),
        ]);
        let remainder = Arc::new(
            Field::new(
                JSON2_REMAINDER_FIELD_NAME,
                DataType::Struct(children.clone()),
                true,
            )
            .with_extension_type(VariantType),
        );
        let typed: ArrayRef = Arc::new(Int64Array::from(vec![Some(1_i64)]));
        let remainders: ArrayRef = Arc::new(StructArray::new(
            children,
            vec![
                Arc::new(BinaryViewArray::from_iter([Some(
                    b"\x01\x00\x00".as_slice(),
                )])) as ArrayRef,
                Arc::new(BinaryViewArray::from_iter([None::<&[u8]>])) as ArrayRef,
                typed,
            ],
            None,
        ));
        let field = Field::new(
            "data",
            DataType::Struct(Fields::from(vec![Arc::clone(&remainder)])),
            true,
        )
        .with_extension_type(Json2ExtensionType::new(Arc::new(JsonMetadata::new(
            JsonSettings::default(),
        ))));
        let data = StructArray::new(Fields::from(vec![remainder]), vec![remainders], None);
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![field])),
            vec![Arc::new(data) as ArrayRef],
        )
        .unwrap();
        assert_footer_stats(
            &[batch],
            1,
            json!({
                "version": 2,
                "nodes": [
                    {"parent": null},
                    {"parent": 0, "segment": "data"},
                ],
                "roots": [1],
                "groups": [{"rows": 1, "nodes": [1], "opaque": [1]}],
            }),
        );
    }

    #[test]
    fn test_undescribed_files_write_no_entry() {
        let mut builder = PathStatsBuilder::new(2);
        builder.update(&plain_batch(3));
        assert!(builder.finish().is_none());

        let (legacy_field, legacy) = legacy_column("legacy", 2);
        let legacy_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![legacy_field.clone()])),
            vec![legacy.clone()],
        )
        .unwrap();
        let mut builder = PathStatsBuilder::new(2);
        builder.update(&legacy_batch);
        assert!(builder.finish().is_none());

        let mut builder = PathStatsBuilder::new(2);
        builder.update(&plain_batch(2));
        builder.update(&one_column(&[Some(r#"{"a": 1}"#), Some(r#"{"a": 2}"#)]));
        assert!(builder.finish().is_none());

        let mut builder = PathStatsBuilder::new(4);
        builder.update(&one_column(&[Some(r#"{"a": 1}"#), Some(r#"{"a": 2}"#)]));
        builder.update(&plain_batch(2));
        assert!(builder.finish().is_none());

        let (field, array) = json2_column("data", &[Some(r#"{"a": 1}"#), None]);
        let mixed = RecordBatch::try_new(
            Arc::new(Schema::new(vec![legacy_field, field])),
            vec![legacy, array],
        )
        .unwrap();
        assert_footer_stats(
            &[mixed],
            2,
            json!({
                "version": 2,
                "nodes": [
                    {"parent": null},
                    {"parent": 0, "segment": "data"},
                    {"parent": 1, "segment": "a"},
                ],
                "roots": [1],
                "groups": [{"rows": 2, "nodes": [1, 2], "opaque": []}],
            }),
        );
    }

    #[test]
    fn test_wide_and_long_paths_are_recorded() {
        let keys = (0..256)
            .map(|index| format!(r#""k{index}": {{"v": {index}}}"#))
            .collect::<Vec<_>>()
            .join(",");
        let wide_json = format!("{{{keys}}}");
        let wide = one_column(&[Some(wide_json.as_str())]);
        let metadata = footer(&[wide], 1);
        let (_, stats) = path_stats_json(&metadata);
        let nodes = stats["nodes"].as_array().expect("nodes");
        assert_eq!(2 + 256 * 2, nodes.len());
        assert_eq!(
            json!(256),
            json!(nodes.iter().filter(|node| node["segment"] == "v").count())
        );
        assert!(
            nodes
                .iter()
                .any(|node| node["parent"] == 1 && node["segment"] == "k0")
        );
        assert!(
            nodes
                .iter()
                .any(|node| node["parent"] == 1 && node["segment"] == "k255")
        );
        assert_eq!(
            stats["groups"],
            json!([{
                "rows": 1,
                "nodes": (1..nodes.len() as u32).collect::<Vec<_>>(),
                "opaque": [],
            }])
        );

        let long = "k".repeat(1024);
        let long_json = format!(r#"{{"p": {{"{long}": 1, "k": 1}}, "short": 2}}"#);
        let batch = one_column(&[Some(long_json.as_str())]);
        assert_footer_stats(
            &[batch],
            1,
            json!({
                "version": 2,
                "nodes": [
                    {"parent": null},
                    {"parent": 0, "segment": "data"},
                    {"parent": 1, "segment": "p"},
                    {"parent": 2, "segment": "k"},
                    {"parent": 2, "segment": long.as_str()},
                    {"parent": 1, "segment": "short"},
                ],
                "roots": [1],
                "groups": [{"rows": 1, "nodes": [1, 2, 3, 4, 5], "opaque": []}],
            }),
        );

        let log600 = format!(r#"{{"msg": "{}", "level": "info"}}"#, "l".repeat(600));
        let log4k = format!(r#"{{"msg": "{}", "level": "warn"}}"#, "l".repeat(4096));
        let log70k = format!(r#"{{"msg": "{}", "level": "error"}}"#, "l".repeat(70_000));
        let batch = one_column(&[
            Some(r#"{"id": 1}"#),
            Some(log600.as_str()),
            Some(log4k.as_str()),
            Some(log70k.as_str()),
        ]);
        assert_footer_stats(
            &[batch],
            4,
            json!({
                "version": 2,
                "nodes": [
                    {"parent": null},
                    {"parent": 0, "segment": "data"},
                    {"parent": 1, "segment": "id"},
                    {"parent": 1, "segment": "level"},
                    {"parent": 1, "segment": "msg"},
                ],
                "roots": [1],
                "groups": [{"rows": 4, "nodes": [1, 2, 3, 4], "opaque": []}],
            }),
        );
    }

    #[test]
    fn test_size_budget_boundary_and_escaping() {
        let key_size =
            MAX_ENCODED_SIZE - BASE_SIZE - 2 * NODE_SIZE - GROUP_SIZE - 3 * ID_SIZE - 4 - 10;
        for (extra, accepted) in [(0, true), (1, false)] {
            let key = format!("{}\"\\\u{0001}", "k".repeat(key_size + extra));
            assert_eq!(escaped_len(&key), key_size + extra + 10);
            let value = serde_json::to_string(&json!({(&key): 1})).unwrap();
            let batch = one_column(&[Some(&value)]);
            let mut builder = PathStatsBuilder::new(1);
            builder.update(&batch);
            if accepted {
                assert_eq!(builder.encoded_size, MAX_ENCODED_SIZE);
                let payload = builder.finish().unwrap().value.unwrap();
                assert!(payload.len() <= MAX_ENCODED_SIZE);
                assert_eq!(
                    &payload[..8],
                    format!("{:08x}", crc32fast::hash(payload[8..].as_bytes()))
                );
                let stats: serde_json::Value = serde_json::from_str(&payload[8..]).unwrap();
                assert_eq!(stats["nodes"][2]["segment"], key);
            } else {
                assert!(builder.dropped);
                assert!(builder.trie.nodes.is_empty());
                assert!(builder.groups.is_empty());
                assert!(builder.finish().is_none());
            }
        }
    }

    #[test]
    fn test_size_budget_repeated_paths_and_common_payload() {
        let json = format!(
            "{{{}}}",
            (0..1000)
                .map(|i| format!(r#""key_{i:04}": {{"nested": {i}}}"#))
                .collect::<Vec<_>>()
                .join(",")
        );
        let one = one_column(&[Some(&json)]);
        let repeated = one_column(&[Some(&json), Some(&json), Some(&json), Some(&json)]);
        let mut first = PathStatsBuilder::new(3);
        first.update(&one);
        let mut second = PathStatsBuilder::new(3);
        second.update(&repeated.slice(0, 3));
        assert_eq!(first.encoded_size, second.encoded_size);
        let bound = second.encoded_size;
        let payload = second.finish().unwrap().value.unwrap();
        let first_group = payload.len();
        assert!(first_group <= bound);
        assert!((70_000..100_000).contains(&first_group));
        let (payload, _) = path_stats_json(&footer(&[repeated], 3));
        assert!(first_group < payload.len() && payload.len() <= MAX_ENCODED_SIZE);
    }

    #[test]
    fn test_size_budget_many_groups_and_opaque_ids() {
        let batch = one_column(&[Some(r#"{"x": 1}"#)]);
        let mut builder = PathStatsBuilder::new(1);
        for _ in 0..10_000 {
            builder.update(&batch);
            if builder.dropped {
                break;
            }
        }
        assert!(builder.dropped);
        assert!(builder.groups.is_empty());
        assert!(builder.trie.nodes.is_empty());
        assert!(builder.finish().is_none());

        let mut group = GroupPaths::default();
        let mut size = MAX_ENCODED_SIZE - 2 * ID_SIZE;
        assert!(group.mark_opaque(1, &mut size));
        assert_eq!(size, MAX_ENCODED_SIZE);
        assert!(group.mark_opaque(1, &mut size));
        assert!(!group.mark_opaque(2, &mut size));
        let mut size = usize::MAX - 1;
        assert!(!charge(&mut size, 2));
    }

    #[test]
    fn test_size_budget_opaque_root_drops_all_stats() {
        let (metadata, value) = variant_parts(r#"{"a": [1]}"#);
        let (field, array) = raw_variant_column("data", &metadata, &value);
        let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![array]).unwrap();
        let mut builder = PathStatsBuilder::new(1);
        builder.update(&batch.slice(1, 1));
        assert_eq!(builder.groups.len(), 1);
        assert!(!builder.trie.array_children.is_empty());
        builder.encoded_size = MAX_ENCODED_SIZE - GROUP_SIZE - ID_SIZE;
        builder.update(&batch.slice(0, 1));
        assert!(builder.dropped);
        assert!(builder.groups.is_empty());
        assert!(builder.trie.array_children.is_empty());
        assert!(builder.current.nodes.is_empty());
        assert!(builder.current.opaque.is_empty());
        assert!(builder.finish().is_none());
    }

    #[test]
    fn test_size_budget_distinct_memberships_per_group() {
        let value = format!(
            "{{{}}}",
            (0..1200)
                .map(|i| format!(r#""key_{i:04}": 1"#))
                .collect::<Vec<_>>()
                .join(",")
        );
        let batch = one_column(&[Some(&value)]);
        let mut builder = PathStatsBuilder::new(1);
        builder.update(&batch);
        let first = builder.encoded_size;
        let members = builder.groups[0].nodes.len();
        builder.update(&batch);
        assert_eq!(builder.encoded_size - first, GROUP_SIZE + members * ID_SIZE);
        let payload = build_stats(&[batch.clone(), batch.clone()], 1)
            .unwrap()
            .value
            .unwrap();
        let stats: serde_json::Value = serde_json::from_str(&payload[8..]).unwrap();
        assert_eq!(stats["groups"][0]["nodes"], stats["groups"][1]["nodes"]);
        for _ in 0..100 {
            builder.update(&batch);
            if builder.dropped {
                break;
            }
        }
        assert!(builder.dropped);
        assert!(builder.groups.is_empty());
        assert!(builder.finish().is_none());
    }

    #[test]
    fn test_size_budget_large_roots_and_wide_payloads() {
        let mut many_roots = PathStatsBuilder::new(1);
        let mut overflowed = false;
        for id in 0..10_000 {
            if many_roots.register_root(&format!("root_{id:05}")).is_none() {
                overflowed = true;
                break;
            }
        }
        assert!(overflowed);
        assert!(many_roots.roots.len() > 1);
        assert!(many_roots.encoded_size <= MAX_ENCODED_SIZE);
        let mut size = MAX_ENCODED_SIZE - NODE_SIZE;
        let mut trie = PathTrie::new();
        assert!(trie.intern_array(ROOT, &mut size).is_some());
        assert!(trie.intern_array(ROOT, &mut size).is_some());
        assert!(trie.intern_array(1, &mut size).is_none());
        assert_eq!(trie.nodes.len(), 2);

        let root = "r".repeat(MAX_ENCODED_SIZE);
        let mut builder = PathStatsBuilder::new(1);
        assert!(builder.register_root(&root).is_none());
        assert_eq!(builder.trie.nodes.len(), 1);
        assert!(builder.roots.is_empty());

        let oversized_root = json2_batch(&[(&root, &[Some("{}")])]);
        let mut builder = PathStatsBuilder::new(1);
        builder.update(&oversized_root);
        assert!(builder.dropped);
        assert!(builder.trie.nodes.is_empty());
        assert!(builder.roots.is_empty());

        for keys in [20_000, 220_000] {
            let value = format!(
                "{{{}}}",
                (0..keys)
                    .map(|i| format!(r#""k{i:06}": 1"#))
                    .collect::<Vec<_>>()
                    .join(",")
            );
            let batch = one_column(&[Some(&value)]);
            let mut builder = PathStatsBuilder::new(1);
            builder.update(&batch);
            assert!(builder.dropped);
            assert!(builder.trie.nodes.is_empty());
            assert!(builder.finish().is_none());
        }
    }

    #[test]
    fn test_size_budget_drops_stats_permanently_after_later_batch() {
        let small = one_column(&[Some(r#"{"a": 1}"#)]);
        let large_key = "x".repeat(MAX_ENCODED_SIZE);
        let value = serde_json::to_string(&json!({(large_key): 1})).unwrap();
        let oversized = one_column(&[Some(&value)]);
        let mut builder = PathStatsBuilder::new(1);
        builder.update(&small);
        assert_eq!(builder.groups.len(), 1);
        builder.update(&oversized);
        assert!(builder.dropped);
        assert!(builder.trie.nodes.is_empty());
        assert!(builder.trie.children.is_empty());
        assert!(builder.trie.array_children.is_empty());
        assert!(builder.roots.is_empty());
        assert!(builder.schema.is_none());
        assert!(builder.columns.is_empty());
        assert!(builder.current.nodes.is_empty());
        assert!(builder.current.opaque.is_empty());
        assert!(builder.groups.is_empty());
        builder.update(&small);
        assert!(builder.dropped);
        assert!(builder.finish().is_none());
    }

    #[test]
    fn test_sliced_batch_records_selected_rows() {
        let batch = one_column(&[
            Some(r#"{"a": 1}"#),
            Some(r#"{"b": 1}"#),
            None,
            Some(r#"{"c": 1}"#),
        ]);
        assert_footer_stats(
            &[batch.slice(1, 2)],
            2,
            json!({
                "version": 2,
                "nodes": [
                    {"parent": null},
                    {"parent": 0, "segment": "data"},
                    {"parent": 1, "segment": "b"},
                ],
                "roots": [1],
                "groups": [{"rows": 2, "nodes": [1, 2], "opaque": []}],
            }),
        );
    }
}

#[cfg(test)]
pub(crate) mod test_util {
    use std::sync::Arc;

    use datatypes::arrow::array::{ArrayRef, Int64Array, StructArray};
    use datatypes::arrow::datatypes::{DataType, Field, Fields, Schema};
    use datatypes::arrow::record_batch::RecordBatch;
    use datatypes::json::JsonSettings;
    use parquet::file::metadata::ParquetMetaData;
    use store_api::metadata::RegionMetadataRef;

    use crate::sst::parquet::JSON2_REMAINDER_PATHS_KEY;
    use crate::test_util::sst_util::new_json2_record_batch_with_settings;

    const CHECKSUM_CHARS: usize = 8;

    pub(crate) fn json2_batch_with_key(key: &str) -> (RegionMetadataRef, RecordBatch) {
        let root = StructArray::from(vec![(
            Arc::new(Field::new(key, DataType::Int64, true)),
            Arc::new(Int64Array::from(vec![Some(1), Some(2)])) as ArrayRef,
        )]);
        let settings = JsonSettings::try_new(Vec::new(), Some(0)).unwrap();
        new_json2_record_batch_with_settings(settings, root).unwrap()
    }

    pub(crate) fn with_stale_path_stats(mut batch: RecordBatch, stale: &str) -> RecordBatch {
        batch
            .schema_metadata_mut()
            .insert(JSON2_REMAINDER_PATHS_KEY.to_string(), stale.to_string());
        batch
            .schema_metadata_mut()
            .insert("greptime:keep".to_string(), "kept".to_string());
        batch
    }

    pub(crate) fn stale_json2_batches() -> (RegionMetadataRef, Vec<RecordBatch>, Fields) {
        let (metadata, batch_a) = json2_batch_with_key("a");
        let (_, batch_b) = json2_batch_with_key("b");
        assert_eq!(batch_a.schema().fields(), batch_b.schema().fields());
        let batches = vec![
            with_stale_path_stats(batch_a, "stale-a"),
            with_stale_path_stats(batch_b, "stale-b"),
        ];
        let fields = batches[0].schema().fields().clone();
        (metadata, batches, fields)
    }

    /// Returns the unique direct path stats payload and its JSON after verifying the checksum.
    pub(crate) fn path_stats_json(metadata: &ParquetMetaData) -> (String, serde_json::Value) {
        let mut entries = metadata
            .file_metadata()
            .key_value_metadata()
            .expect("footer entries")
            .iter()
            .filter(|kv| kv.key == JSON2_REMAINDER_PATHS_KEY);
        let entry = entries.next().expect("path stats entry");
        assert!(entries.next().is_none(), "duplicate path stats entry");
        let payload = entry.value.as_deref().expect("path stats value");
        let (checksum, body) = payload.split_at(CHECKSUM_CHARS);
        assert_eq!(
            format!("{:08x}", crc32fast::hash(body.as_bytes())),
            checksum,
            "path stats checksum"
        );
        let value: serde_json::Value = serde_json::from_str(body).expect("path stats json");
        let rows: Vec<u64> = metadata
            .row_groups()
            .iter()
            .map(|group| group.num_rows() as u64)
            .collect();
        let recorded: Vec<u64> = value["groups"]
            .as_array()
            .expect("groups")
            .iter()
            .map(|group| group["rows"].as_u64().expect("group rows"))
            .collect();
        assert_eq!(rows, recorded, "row groups");
        (payload.to_string(), value)
    }

    pub(crate) fn assert_two_group_path_stats(metadata: &ParquetMetaData) {
        assert_eq!(2, metadata.num_row_groups());
        assert_eq!(
            vec![2, 2],
            metadata
                .row_groups()
                .iter()
                .map(|group| group.num_rows())
                .collect::<Vec<_>>()
        );
        let (_, stats) = path_stats_json(metadata);
        assert_eq!(
            stats,
            serde_json::json!({
                "version": 2,
                "nodes": [
                    {"parent": null},
                    {"parent": 0, "segment": "j"},
                    {"parent": 1, "segment": "a"},
                    {"parent": 1, "segment": "b"},
                ],
                "roots": [1],
                "groups": [
                    {"rows": 2, "nodes": [1, 2], "opaque": []},
                    {"rows": 2, "nodes": [1, 3], "opaque": []},
                ],
            })
        );
    }

    pub(crate) fn assert_single_group_path_stats(metadata: &ParquetMetaData) {
        assert_eq!(1, metadata.num_row_groups());
        assert_eq!(
            vec![2],
            metadata
                .row_groups()
                .iter()
                .map(|group| group.num_rows())
                .collect::<Vec<_>>()
        );
        let (_, stats) = path_stats_json(metadata);
        assert_eq!(
            stats,
            serde_json::json!({
                "version": 2,
                "nodes": [
                    {"parent": null},
                    {"parent": 0, "segment": "j"},
                    {"parent": 1, "segment": "a"},
                ],
                "roots": [1],
                "groups": [{"rows": 2, "nodes": [1, 2], "opaque": []}],
            })
        );
    }

    pub(crate) fn assert_clean_schema(schema: &Schema, expected_fields: &Fields) {
        assert!(!schema.metadata().contains_key(JSON2_REMAINDER_PATHS_KEY));
        assert_eq!(
            Some(&"kept".to_string()),
            schema.metadata().get("greptime:keep")
        );
        assert_eq!(expected_fields, schema.fields());
    }

    pub(crate) fn embedded_arrow_schema(metadata: &ParquetMetaData) -> Schema {
        use base64::prelude::{BASE64_STANDARD, Engine};
        let encoded = metadata
            .file_metadata()
            .key_value_metadata()
            .unwrap()
            .iter()
            .find(|kv| kv.key == parquet::arrow::ARROW_SCHEMA_META_KEY)
            .and_then(|kv| kv.value.as_deref())
            .expect("embedded ARROW:schema");
        let bytes = BASE64_STANDARD.decode(encoded).unwrap();
        let slice = if bytes.len() > 8 && bytes[..4] == [0xff; 4] {
            &bytes[8..]
        } else {
            &bytes[..]
        };
        let message = datatypes::arrow::ipc::root_as_message(slice).unwrap();
        datatypes::arrow::ipc::convert::fb_to_schema(message.header_as_schema().unwrap())
    }
}
