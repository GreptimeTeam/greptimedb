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

use std::collections::{BTreeMap, HashMap};
use std::mem;
use std::sync::Arc;

use datatypes::arrow::array::{Array, StructArray};
use datatypes::arrow::datatypes::SchemaRef;
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::arrow_array::binary_array_value;
use datatypes::extension::json::{
    JSON2_REMAINDER_FIELD_NAME, is_json2_extension_type, json2_remainder_field,
};
use datatypes::vectors::json::ShapedJson2Array;
use datatypes::vectors::json::variant::RemainderShape;
use parquet::file::metadata::KeyValue;
use parquet::variant::{Variant, VariantArray};
use serde::Serialize;

use crate::sst::parquet::JSON2_REMAINDER_PATHS_KEY;

/// Node id of the synthetic root that parents the node of every JSON2 column of a file.
const ROOT: u32 = 0;

/// Version of the encoded payload.
const FORMAT_VERSION: u8 = 2;

/// Trie node placeholder of a structure node no row of a batch uses.
const UNUSED_NODE: u32 = u32::MAX;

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
    groups: Vec<GroupPaths>,
    /// Set when the first batch has no JSON2 column, which no later batch can change.
    disabled: bool,
    /// Set when the statistics must be dropped: the schema changed, or a root column could not be
    /// registered.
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
            disabled: false,
            dropped: false,
        }
    }

    /// Adds the next batch written to the file.
    pub(crate) fn update(&mut self, batch: &RecordBatch) {
        self.update_with_shapes(batch, &[]);
    }

    /// Adds the next batch written to the file, describing each JSON2 remainder from the
    /// structure recorded while its column was encoded.
    ///
    /// `shapes` holds one `(column index, shaped column)` pair per column that has one. The
    /// structure of a shaped column is only used for the very array it is bound to; any other
    /// array keeps the Variant path.
    pub(crate) fn update_with_shapes(
        &mut self,
        batch: &RecordBatch,
        shapes: &[(usize, &ShapedJson2Array)],
    ) {
        let rows = batch.num_rows();
        if self.disabled || self.dropped || rows == 0 {
            return;
        }
        if !self.detect(batch) {
            return;
        }

        let columns = self.remainders(batch, shapes);
        let mut offset = 0;
        while offset < rows {
            let len = (self.row_group_rows - self.current.rows).min(rows - offset);
            self.record_slice(&columns, offset, len);
            offset += len;
            if self.current.rows == self.row_group_rows {
                self.close_group();
            }
        }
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

        // A row group that never saw a described root cannot tell whether it holds paths below it.
        let roots = self.roots.values().copied().collect::<Vec<_>>();
        for group in &mut self.groups {
            for root in &roots {
                if !group.contains(*root) {
                    group.mark_opaque(*root);
                }
            }
        }

        let payload = self.encode()?;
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
        let root = self.trie.intern(ROOT, name)?;
        self.roots.insert(name.to_string(), root);
        Some(root)
    }

    /// Locates the remainder parts of the described root columns of `batch` and installs the
    /// recorded remainder structures the batch holds.
    fn remainders<'a>(
        &mut self,
        batch: &RecordBatch,
        shapes: &[(usize, &'a ShapedJson2Array)],
    ) -> Vec<RootColumn<'a>> {
        let mut columns = Vec::with_capacity(self.columns.len());
        for position in 0..self.columns.len() {
            let (index, root) = self.columns[position];
            let column = batch.column(index);
            let variants = column
                .as_any()
                .downcast_ref::<StructArray>()
                .and_then(|column| column.column_by_name(JSON2_REMAINDER_FIELD_NAME))
                .and_then(|remainder| remainder.as_any().downcast_ref::<StructArray>())
                .and_then(unshredded_variant);
            let shaped = variants.as_ref().and_then(|_| {
                let shaped = shapes
                    .iter()
                    .find(|(column, _)| *column == index)
                    .map(|(_, shaped)| *shaped)?;
                // A structure only describes the exact array it was recorded for, so a reordered,
                // sliced or otherwise derived column keeps the Variant path.
                if !Arc::ptr_eq(shaped.array(), column) || !shaped.remainder_shape().is_complete() {
                    return None;
                }
                let shape = shaped.remainder_shape();
                let nodes = self.install_shape(root, shape)?;
                Some(ShapedColumn { shape, nodes })
            });
            columns.push(RootColumn {
                root,
                variants,
                shaped,
            });
        }
        columns
    }

    /// Installs the nodes the rows of the batch use, with their ancestors, and returns the trie
    /// node of every node of `shape`, whose node `0` maps to `root`.
    ///
    /// Only the structures a row of the batch holds are walked. A node no row uses is not
    /// installed, so a structure that still holds the paths of rows a caller dropped does not add
    /// them to the file. Returns `None` when the trie has no room left for the nodes of the batch.
    fn install_shape(&mut self, root: u32, shape: &RemainderShape) -> Option<Vec<u32>> {
        let nodes = shape.nodes();
        let mut used = vec![false; nodes.len()];
        let mut walked = vec![false; shape.shape_count()];
        for index in 0..shape.row_count() {
            let id = shape.row_id(index)?;
            if std::mem::replace(walked.get_mut(id as usize)?, true) {
                continue;
            }
            let row = shape.row(index)?;
            for &node in &row.nodes {
                *used.get_mut(node as usize)? = true;
            }
        }
        // An ancestor of a used node is a used path too, and a node's parent always precedes it.
        for id in (1..used.len()).rev() {
            if used[id]
                && let Some(parent) = nodes[id].parent
            {
                used[parent as usize] = true;
            }
        }

        let installed = used.iter().filter(|used| **used).count();
        if self.trie.nodes.len().saturating_add(installed) > u32::MAX as usize {
            return None;
        }

        let mut mapping = vec![UNUSED_NODE; nodes.len()];
        for (id, node) in nodes.iter().enumerate() {
            if !used[id] {
                continue;
            }
            let trie_node = match node.parent {
                None => root,
                Some(parent) => {
                    let parent = *mapping.get(parent as usize)?;
                    if parent == UNUSED_NODE {
                        return None;
                    }
                    if node.array {
                        self.trie.intern_array(parent)?
                    } else {
                        self.trie.intern(parent, &node.segment)?
                    }
                }
            };
            mapping[id] = trie_node;
        }

        Some(mapping)
    }

    /// Records rows `offset..offset + len` of `batch` into the row group being built.
    fn record_slice(&mut self, columns: &[RootColumn<'_>], offset: usize, len: usize) {
        {
            let mut recorder = Recorder {
                trie: &mut self.trie,
                group: &mut self.current,
            };
            for column in columns {
                match (&column.variants, &column.shaped) {
                    (Some(variants), Some(shaped)) => {
                        recorder.record_shape(column.root, variants, shaped, offset, len)
                    }
                    (Some(variants), None) => {
                        recorder.record_column(column.root, variants, offset, len)
                    }
                    (None, _) => recorder.group.mark_opaque(column.root),
                }
            }
        }

        // A described root missing from this batch leaves its rows of this group unknown.
        if columns.len() != self.roots.len() {
            let roots = &self.roots;
            let current = &mut self.current;
            for root in roots.values() {
                if !columns.iter().any(|column| column.root == *root) {
                    current.mark_opaque(*root);
                }
            }
        }

        self.current.rows += len;
    }

    /// Closes the row group being built.
    fn close_group(&mut self) {
        self.groups.push(mem::take(&mut self.current));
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
        let groups = self
            .groups
            .into_iter()
            .map(|group| EncodedGroup {
                rows: group.rows as u64,
                nodes: group.nodes,
                opaque: group.opaque,
            })
            .collect();

        let encoded = EncodedStats {
            version: FORMAT_VERSION,
            nodes,
            roots,
            groups,
        };
        // The checksum prefix covers bit flips that leave a well-formed payload behind.
        let body = serde_json::to_string(&encoded).ok()?;
        Some(format!("{:08x}{body}", crc32fast::hash(body.as_bytes())))
    }
}

/// One JSON2 root column of a batch and the location of its remainders.
struct RootColumn<'a> {
    /// Trie node of the column name.
    root: u32,
    /// Unshredded Variant parts, or `None` when the column does not use that layout.
    variants: Option<VariantArray>,
    /// Structure recorded while the column was encoded, when the batch holds that very column.
    shaped: Option<ShapedColumn<'a>>,
}

/// The remainder structure of one column of a batch, with the trie node of each of its nodes.
struct ShapedColumn<'a> {
    shape: &'a RemainderShape,
    /// Trie node of every node of the structure, [`UNUSED_NODE`] for the ones no row uses.
    nodes: Vec<u32>,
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
}

impl Recorder<'_> {
    /// Records rows `offset..offset + len` of one root column.
    fn record_column(&mut self, root: u32, variants: &VariantArray, offset: usize, len: usize) {
        self.group.add(root);
        // Nothing below a column that is already unknown can be decided by later rows.
        if self.group.is_opaque(root) {
            return;
        }

        for index in offset..offset + len {
            if !self.record_variant_row(root, variants, index) {
                return;
            }
        }
    }

    /// Records rows `offset..offset + len` of `root` from the structure recorded while the column
    /// was encoded, reading the encoded remainder only for the rows that structure gave up on.
    fn record_shape(
        &mut self,
        root: u32,
        variants: &VariantArray,
        shaped: &ShapedColumn<'_>,
        offset: usize,
        len: usize,
    ) {
        self.group.add(root);
        // Nothing below a column that is already unknown can be decided by later rows.
        if self.group.is_opaque(root) {
            return;
        }

        // The structure of the row recorded last, so a run of equal structures is recorded once.
        // The ids belong to one column of one batch, and every call starts a fresh run, so the skip
        // never reaches a structure of another batch or another row group.
        let mut previous = None;
        for index in offset..offset + len {
            let Some(shape) = shaped.shape.row_id(index) else {
                self.group.mark_opaque(root);
                return;
            };
            let Some(row) = shaped.shape.row(index) else {
                self.group.mark_opaque(root);
                return;
            };
            if row.unknown {
                // An undescribed row has no structure to compare, and is read row by row.
                previous = None;
                if !self.record_variant_row(root, variants, index) {
                    return;
                }
                continue;
            }
            if previous == Some(shape) {
                continue;
            }
            previous = Some(shape);
            for &node in &row.nodes {
                match shaped.nodes.get(node as usize) {
                    Some(&node) if node != UNUSED_NODE => self.group.add(node),
                    _ => {
                        self.group.mark_opaque(root);
                        return;
                    }
                }
            }
        }
    }

    /// Records one row of one root column from its encoded remainder.
    ///
    /// Returns `false` when the column became unknown, which ends the row group for it.
    fn record_variant_row(&mut self, root: u32, variants: &VariantArray, index: usize) -> bool {
        let metadata = variants.metadata_column();
        let value = variants.value_column();
        // A null Variant cell, or a null part, describes no path.
        if variants.is_null(index) || value.is_null(index) || metadata.is_null(index) {
            return true;
        }
        // `binary_array_value` documents that it does not check for nulls.
        let metadata_bytes = binary_array_value(metadata, index);
        let value_bytes = binary_array_value(value, index);
        if metadata_bytes.is_empty() || value_bytes.is_empty() {
            self.group.mark_opaque(root);
            return false;
        }
        let variant = Variant::new(metadata_bytes, value_bytes);
        // `record_row` marks the column unknown itself when a row cannot be enumerated.
        self.record_row(root, variant)
    }

    /// Records the paths of one remainder value of the root column `root`.
    ///
    /// Returns `false` when the column became unknown, which ends the row group for it.
    fn record_row(&mut self, root: u32, value: Variant<'_, '_>) -> bool {
        match value {
            Variant::Null => true,
            value => {
                if self.record_children(root, value) {
                    return true;
                }
                self.group.mark_opaque(root);
                false
            }
        }
    }

    /// Records the object fields or array elements of `value` under `parent`, reporting whether
    /// every descendant was enumerated.
    ///
    /// A value whose own fields are unknown makes only its own node opaque, so its siblings stay
    /// prunable.
    fn record_children(&mut self, parent: u32, value: Variant<'_, '_>) -> bool {
        match value {
            Variant::Object(object) => {
                for (segment, child) in object.iter() {
                    let Some(node) = self.trie.intern(parent, segment) else {
                        return false;
                    };
                    self.group.add(node);
                    if !self.record_children(node, child) {
                        self.group.mark_opaque(node);
                    }
                }
                true
            }
            Variant::List(list) => {
                if list.is_empty() {
                    return true;
                }
                let Some(elements) = self.trie.intern_array(parent) else {
                    return false;
                };
                self.group.add(elements);
                for element in list.iter() {
                    if !self.record_children(elements, element) {
                        self.group.mark_opaque(elements);
                        break;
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
    /// Returns `None` when the new node id does not fit a [`u32`]. The caller must treat `parent`
    /// as opaque then.
    fn intern(&mut self, parent: u32, segment: &str) -> Option<u32> {
        if let Some(node) = self.children.get(&parent).and_then(|x| x.get(segment)) {
            return Some(*node);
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
    fn intern_array(&mut self, parent: u32) -> Option<u32> {
        if let Some(node) = self.array_children.get(&parent) {
            return Some(*node);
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
    /// Sorted ids of the nodes whose path occurs in the row group. Contains the node of every
    /// recorded ancestor.
    nodes: Vec<u32>,
    /// Sorted subset of [`Self::nodes`] whose paths below are not completely described.
    opaque: Vec<u32>,
}

impl GroupPaths {
    /// Adds `node` to the paths of the row group.
    fn add(&mut self, node: u32) {
        if let Err(index) = self.nodes.binary_search(&node) {
            self.nodes.insert(index, node);
        }
    }

    /// Marks the paths below `node` as not completely described.
    fn mark_opaque(&mut self, node: u32) {
        self.add(node);
        if let Err(index) = self.opaque.binary_search(&node) {
            self.opaque.insert(index, node);
        }
    }

    /// Returns whether the path of `node` occurs in the row group.
    fn contains(&self, node: u32) -> bool {
        self.nodes.binary_search(&node).is_ok()
    }

    /// Returns whether the paths below `node` of the row group are not completely described.
    fn is_opaque(&self, node: u32) -> bool {
        self.opaque.binary_search(&node).is_ok()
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
    use std::collections::BTreeSet;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use datatypes::arrow::array::{ArrayRef, BinaryViewArray, Int64Array, StringArray};
    use datatypes::arrow::datatypes::{DataType, Field, Fields, Schema};
    use datatypes::extension::json::{Json2ExtensionType, JsonMetadata};
    use datatypes::json::JsonSettings;
    use datatypes::vectors::json::{
        ShapedJson2Array, json2_array, json2_array_with_remainder_shape,
    };
    use parquet::arrow::ArrowWriter;
    use parquet::file::metadata::ParquetMetaData;
    use parquet::file::properties::WriterProperties;
    use parquet::variant::{VariantType, json_to_variant};
    use serde_json::json;

    use super::test_util::{CHECKSUM_CHARS, path_stats_json};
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

    /// Builds the footer entry of `batches`, describing each shaped column from the structure
    /// recorded while it was encoded.
    fn build_shaped_stats(
        batches: &[RecordBatch],
        shapes: &[(usize, &ShapedJson2Array)],
        row_group_rows: usize,
    ) -> Option<KeyValue> {
        let mut builder = PathStatsBuilder::new(row_group_rows);
        for batch in batches {
            builder.update_with_shapes(batch, shapes);
        }
        builder.finish()
    }

    /// Returns a JSON2 layout v2 column built by the JSON2 builder, with the remainder structure
    /// recorded while encoding it.
    fn shaped_column(values: &[Option<&str>], settings: &JsonSettings) -> ShapedJson2Array {
        json2_array_with_remainder_shape(values, settings).expect("encoded column")
    }

    /// Returns a batch holding `data` as the JSON2 column named `data`.
    fn shaped_batch(data: &ArrayRef, settings: &JsonSettings) -> RecordBatch {
        let DataType::Struct(children) = data.data_type() else {
            panic!("JSON2 column must be a struct");
        };
        let field = Field::new("data", DataType::Struct(children.clone()), true)
            .with_extension_type(Json2ExtensionType::new(Arc::new(JsonMetadata::new(
                settings.clone(),
            ))));
        RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![data.clone()]).expect("batch")
    }

    /// Returns the settings of a column whose whole layout is the Variant remainder.
    fn pure_remainder_settings() -> JsonSettings {
        JsonSettings::try_new(Vec::new(), Some(0)).expect("settings")
    }

    /// Returns rows covering the shapes a remainder can take.
    fn variety_rows() -> Vec<Option<&'static str>> {
        vec![
            Some(r#"{"conflict": 1, "empty": {}, "null": null}"#),
            Some(r#"{"conflict": "text", "empty": {}, "list": [1, 2]}"#),
            None,
            Some(r#"{"conflict": true, "list": [], "nested": {"deep": {"empty": {}}}}"#),
            Some(r#"{"arrays": [[{"k": 1}], [{"k": 2}]], "list": [{}]}"#),
            Some(r#"{}"#),
            Some(r#"{"conflict": 1.5, "null": null, "unicode": "\u503c"}"#),
        ]
    }

    /// One segment of a recorded path: an exact object field name or one array layer.
    #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
    enum StatsSegment {
        Key(String),
        Elements,
    }

    /// Returns the path segment of the object field `name`.
    fn key(name: &str) -> StatsSegment {
        StatsSegment::Key(name.to_string())
    }

    /// The paths two describers of the same batch must agree on.
    #[derive(Debug, Default, PartialEq, Eq)]
    struct StatsView {
        /// Every interned path of every column, keyed by column name.
        dictionary: BTreeMap<String, BTreeSet<Vec<StatsSegment>>>,
        /// Rows of each row group and the paths it records per column.
        groups: Vec<(u64, BTreeMap<String, GroupView>)>,
    }

    /// The paths one row group records for one column.
    #[derive(Debug, Default, PartialEq, Eq)]
    struct GroupView {
        recorded: BTreeSet<Vec<StatsSegment>>,
        opaque: BTreeSet<Vec<StatsSegment>>,
    }

    /// Returns the paths of `entry`, with trie node ids replaced by the paths they stand for.
    ///
    /// Two describers intern the same paths in a different order, so their payloads differ in node
    /// ids while recording the same paths.
    fn stats_view(entry: &Option<KeyValue>) -> StatsView {
        let Some(entry) = entry else {
            return StatsView::default();
        };
        let payload = entry.value.as_deref().expect("path stats value");
        let stats: serde_json::Value =
            serde_json::from_str(&payload[CHECKSUM_CHARS..]).expect("path stats json");
        let nodes = stats["nodes"].as_array().expect("nodes");
        let columns = stats["roots"]
            .as_array()
            .expect("roots")
            .iter()
            .map(|root| {
                let root = root.as_u64().expect("root") as usize;
                let column = nodes[root]["segment"].as_str().expect("column");
                (column.to_string(), root)
            })
            .collect::<BTreeMap<_, _>>();

        let mut view = StatsView::default();
        for node in 0..nodes.len() {
            for (column, root) in &columns {
                if let Some(path) = path_below(nodes, node, *root) {
                    view.dictionary
                        .entry(column.clone())
                        .or_default()
                        .insert(path);
                }
            }
        }
        for entry in stats["groups"].as_array().expect("groups") {
            let rows = entry["rows"].as_u64().expect("group rows");
            let mut groups = BTreeMap::new();
            for (column, root) in &columns {
                let mut group = GroupView::default();
                for (kind, paths) in [
                    ("nodes", &mut group.recorded),
                    ("opaque", &mut group.opaque),
                ] {
                    for node in entry[kind].as_array().expect("node ids") {
                        let node = node.as_u64().expect("node") as usize;
                        if let Some(path) = path_below(nodes, node, *root) {
                            paths.insert(path);
                        }
                    }
                }
                groups.insert(column.clone(), group);
            }
            view.groups.push((rows, groups));
        }
        view
    }

    /// Returns the segments leading from `root` to `node`, or `None` when `node` is not below
    /// `root`.
    fn path_below(
        nodes: &[serde_json::Value],
        node: usize,
        root: usize,
    ) -> Option<Vec<StatsSegment>> {
        let mut segments = Vec::new();
        let mut current = node;
        loop {
            if current == root {
                segments.reverse();
                return Some(segments);
            }
            let entry = &nodes[current];
            // Only the synthetic node above every column has no parent, so `node` is not below
            // `root`. A node without a segment below a parent is the empty object key.
            let parent = entry["parent"].as_u64()?;
            if entry["array"].as_bool() == Some(true) {
                segments.push(StatsSegment::Elements);
            } else {
                segments.push(key(entry["segment"].as_str().unwrap_or_default()));
            }
            current = parent as usize;
        }
    }

    /// Returns the median of `samples`.
    fn median(samples: &[std::time::Duration]) -> std::time::Duration {
        let mut sorted = samples.to_vec();
        sorted.sort_unstable();
        sorted[sorted.len() / 2]
    }

    #[test]
    fn test_shape_matches_variant_rescan() {
        for settings in [JsonSettings::default(), pure_remainder_settings()] {
            let column = shaped_column(&variety_rows(), &settings);
            let batch = shaped_batch(column.array(), &settings);
            for row_group_rows in [1, 2, 3, 4, 7, 1000] {
                let rescan = stats_view(&build_stats(std::slice::from_ref(&batch), row_group_rows));
                let described = stats_view(&build_shaped_stats(
                    std::slice::from_ref(&batch),
                    &[(0, &column)],
                    row_group_rows,
                ));
                assert!(
                    described.dictionary["data"].len() > 2,
                    "the remainder of the test rows must hold paths to describe"
                );
                assert_eq!(rescan, described, "row groups of {row_group_rows} rows");
            }
        }
    }

    #[test]
    fn test_shape_keeps_exact_field_boundaries() {
        // The explicit-only layout keeps every path in the remainder, so the recorded paths are
        // exactly the field names of the input.
        let settings = pure_remainder_settings();
        let column = shaped_column(
            &[
                Some(r#"{"a.b": 1, "[]": 2}"#),
                Some(r#"{"a": {"b": 3}}"#),
                Some(r#"{"events": [{"[]": 4}]}"#),
            ],
            &settings,
        );
        let batch = shaped_batch(column.array(), &settings);
        let described = stats_view(&build_shaped_stats(
            std::slice::from_ref(&batch),
            &[(0, &column)],
            1,
        ));
        assert_eq!(
            stats_view(&build_stats(std::slice::from_ref(&batch), 1)),
            described
        );

        let expected = BTreeSet::from([
            vec![],
            vec![key("[]")],
            vec![key("a.b")],
            vec![key("a")],
            vec![key("a"), key("b")],
            vec![key("events")],
            vec![key("events"), StatsSegment::Elements],
            vec![key("events"), StatsSegment::Elements, key("[]")],
        ]);
        assert_eq!(&expected, &described.dictionary["data"]);
    }

    #[test]
    fn test_shape_needs_the_encoded_column() {
        let settings = pure_remainder_settings();
        // Both columns are non-null everywhere and hold `a` in one row only, so neither the row
        // count nor the null cells can tell the two structures apart.
        let column = shaped_column(&[Some(r#"{"a": null}"#), Some(r#"{}"#)], &settings);
        let other = shaped_column(&[Some(r#"{}"#), Some(r#"{"a": null}"#)], &settings);
        let batch = shaped_batch(column.array(), &settings);
        let rescan = stats_view(&build_stats(std::slice::from_ref(&batch), 1));
        assert!(
            rescan.groups[0].1["data"]
                .recorded
                .contains(&vec![key("a")]),
            "the first row holds the field to keep"
        );
        assert_eq!(
            BTreeSet::from([vec![]]),
            rescan.groups[1].1["data"].recorded
        );

        // Neither the structure of the other column nor a slice of this one describes the batch,
        // so the recorded path of the first row is not pruned away.
        let sliced = column.slice(0, 2);
        for candidate in [&other, &sliced] {
            let described = stats_view(&build_shaped_stats(
                std::slice::from_ref(&batch),
                &[(0, candidate)],
                1,
            ));
            assert_eq!(rescan, described);
        }

        // The same holds for a column reordered without its structure.
        let taken = column.take(&[1, 0]).expect("taken column");
        let taken_batch = shaped_batch(taken.array(), &settings);
        let taken_rescan = stats_view(&build_stats(std::slice::from_ref(&taken_batch), 1));
        assert_ne!(rescan, taken_rescan);
        assert_eq!(
            taken_rescan,
            stats_view(&build_shaped_stats(
                std::slice::from_ref(&taken_batch),
                &[(0, &column)],
                1
            ))
        );
        assert_eq!(
            taken_rescan,
            stats_view(&build_shaped_stats(
                std::slice::from_ref(&taken_batch),
                &[(0, &taken)],
                1
            ))
        );
    }

    #[test]
    fn test_shape_follows_the_row_order() {
        let settings = pure_remainder_settings();
        let column = shaped_column(&variety_rows(), &settings);
        // Repeats and a subset both keep the structure of the rows they take.
        let taken = column
            .take(&[4, 1, 1, 6, 3, 3, 5, 0, 2])
            .expect("taken column");
        let subset = column.take(&[4, 1, 6]).expect("subset column");
        let sliced = column.slice(1, 4);

        for shaped in [&taken, &subset, &sliced] {
            let batch = shaped_batch(shaped.array(), &settings);
            for row_group_rows in [1, 2, 3, 1000] {
                let rescan = stats_view(&build_stats(std::slice::from_ref(&batch), row_group_rows));
                let described = stats_view(&build_shaped_stats(
                    std::slice::from_ref(&batch),
                    &[(0, shaped)],
                    row_group_rows,
                ));
                assert_eq!(rescan, described, "row groups of {row_group_rows} rows");
            }
        }

        let batch = shaped_batch(column.array(), &settings);
        assert_ne!(
            stats_view(&build_stats(std::slice::from_ref(&batch), 1)),
            stats_view(&build_stats(
                std::slice::from_ref(&shaped_batch(taken.array(), &settings)),
                1
            ))
        );
    }

    #[test]
    fn test_shape_skips_repeats_of_one_batch_only() {
        let settings = pure_remainder_settings();

        // A structure repeated across row groups is recorded in every group it occurs in.
        let repeated = shaped_column(
            &[
                Some(r#"{"a": 1}"#),
                Some(r#"{"a": 2}"#),
                Some(r#"{"a": 3}"#),
            ],
            &settings,
        );
        let batch = shaped_batch(repeated.array(), &settings);
        for row_group_rows in [1, 2, 3] {
            let rescanned = stats_view(&build_stats(std::slice::from_ref(&batch), row_group_rows));
            let described = stats_view(&build_shaped_stats(
                std::slice::from_ref(&batch),
                &[(0, &repeated)],
                row_group_rows,
            ));
            assert_eq!(rescanned, described, "row groups of {row_group_rows} rows");
        }

        // The structure ids of a batch start at zero, so two batches hold the same ids for
        // different paths and one group may span both.
        let first = shaped_column(&[Some(r#"{"a": 1}"#), Some(r#"{"a": 2}"#)], &settings);
        let second = shaped_column(&[Some(r#"{"b": 3}"#), Some(r#"{"b": 4}"#)], &settings);
        let batches = [
            shaped_batch(first.array(), &settings),
            shaped_batch(second.array(), &settings),
        ];
        for row_group_rows in [1, 2, 4] {
            let rescanned = stats_view(&build_stats(&batches, row_group_rows));
            // One shape per batch, the way a writer hands over the shape of the batch it writes.
            let mut builder = PathStatsBuilder::new(row_group_rows);
            builder.update_with_shapes(&batches[0], &[(0, &first)]);
            builder.update_with_shapes(&batches[1], &[(0, &second)]);
            let described = stats_view(&builder.finish());
            assert_eq!(rescanned, described, "row groups of {row_group_rows} rows");
        }
    }

    #[test]
    fn test_shape_does_not_describe_dropped_paths() {
        let settings = pure_remainder_settings();
        let column = shaped_column(
            &[
                Some(r#"{"dropped": 1}"#),
                Some(r#"{"kept": 2}"#),
                Some(r#"{"kept": 3}"#),
            ],
            &settings,
        );
        let taken = column.take(&[1, 2]).expect("taken column");
        let batch = shaped_batch(taken.array(), &settings);
        let described = stats_view(&build_shaped_stats(
            std::slice::from_ref(&batch),
            &[(0, &taken)],
            10,
        ));
        assert_eq!(
            stats_view(&build_stats(std::slice::from_ref(&batch), 10)),
            described
        );

        let dictionary = &described.dictionary["data"];
        assert!(!dictionary.contains(&vec![key("dropped")]));
        assert!(dictionary.contains(&vec![key("kept")]));
    }

    /// One timing case of [`test_json2_remainder_shape_timing`].
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum TimingCase {
        /// A few fields per row, one file of several batches.
        Plain,
        /// An array of objects per row.
        Array,
        /// Two thousand fields per row, the same ones every row.
        WideRepeated,
        /// Rows of one batch carry different key sets, so the path space grows within the batch.
        HighCardinality,
    }

    impl TimingCase {
        /// Returns the rows of the one batch the case reuses.
        fn rows(self) -> usize {
            match self {
                Self::Plain => 2_000,
                Self::Array => 1_000,
                Self::WideRepeated => 20,
                Self::HighCardinality => 2_000,
            }
        }

        /// Returns the number of batches one file of the case holds.
        ///
        /// The plain case writes one file of eight batches through one builder, so a repetition
        /// covers the batches and row groups of a real write; the other cases encode one batch per
        /// file.
        fn batches_per_file(self) -> usize {
            match self {
                Self::Plain => 8,
                _ => 1,
            }
        }

        /// Returns the number of files one arm writes per round.
        ///
        /// Raise `JSON2_SHAPE_TIMING_REPEATS` until a round of each arm takes about a second.
        fn repetitions(self) -> usize {
            match self {
                Self::Plain => 100,
                Self::Array => 200,
                Self::WideRepeated => 100,
                Self::HighCardinality => 200,
            }
        }

        /// Returns the JSON object text of row `index` of the reused batch.
        fn row(self, index: usize) -> String {
            match self {
                Self::Plain => format!(
                    r#"{{"msg": "request {index} finished", "level": "{}", "status": {}, "path": "/api/v1/{}"}}"#,
                    ["info", "warn", "error"][index % 3],
                    index % 7,
                    index % 5
                ),
                Self::Array => format!(
                    r#"{{"events": [{{"name": "a", "count": {}}}, {{"name": "b", "count": {}}}], "source": "s{}"}}"#,
                    index % 5,
                    index % 11,
                    index % 3
                ),
                Self::WideRepeated => format!(
                    "{{{}}}",
                    (0..2000)
                        .map(|key| format!(r#""f{key}": {}"#, index % (key + 3)))
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
                Self::HighCardinality => format!(
                    r#"{{"common": {{"level": "{}", "status": {}}}, "k{index}": {}, "k{}": {}}}"#,
                    ["info", "warn"][index % 2],
                    index % 7,
                    index % 13,
                    index + 1,
                    index % 17
                ),
            }
        }

        /// Returns the row texts of the one batch the case reuses.
        fn batch(self) -> Vec<String> {
            (0..self.rows()).map(|index| self.row(index)).collect()
        }
    }

    /// Returns the CPU time the current thread spent so far.
    ///
    /// `/proc/thread-self/schedstat` reports the time the task ran on a CPU as its first field, in
    /// nanoseconds, which needs no dependency. A platform without it reports nothing; the entry
    /// prints the thread id as well, so the time can also be taken from outside (`perf stat -t`).
    fn thread_cpu_time() -> Option<Duration> {
        let stat = std::fs::read_to_string("/proc/thread-self/schedstat").ok()?;
        let nanos = stat.split_whitespace().next()?.parse::<u64>().ok()?;
        Some(Duration::from_nanos(nanos))
    }

    /// Returns the OS id of the current thread, for measuring it from outside.
    fn thread_id() -> Option<u64> {
        let stat = std::fs::read_to_string("/proc/thread-self/stat").ok()?;
        stat.split_whitespace().next()?.parse::<u64>().ok()
    }

    /// Returns the wall clock and CPU time `run` took.
    fn measured(mut run: impl FnMut()) -> (Duration, Option<Duration>) {
        let start = thread_cpu_time();
        let wall = Instant::now();
        run();
        let wall = wall.elapsed();
        let cpu = start.and_then(|start| thread_cpu_time().map(|cpu| cpu.saturating_sub(start)));
        (wall, cpu)
    }

    /// Writes `repetitions` files of `case`, encoding every batch of a file from the pre-generated
    /// `values` and finishing the file once.
    fn run_shape_arm(
        case: TimingCase,
        values: &[Option<&str>],
        settings: &JsonSettings,
        repetitions: usize,
        row_group_rows: usize,
    ) {
        for _ in 0..repetitions {
            let mut builder = PathStatsBuilder::new(row_group_rows);
            for _ in 0..case.batches_per_file() {
                let column =
                    json2_array_with_remainder_shape(values, settings).expect("encoded column");
                let batch = shaped_batch(column.array(), settings);
                builder.update_with_shapes(&batch, &[(0, &column)]);
            }
            assert!(
                builder.finish().is_some(),
                "the shaped arm must describe each file"
            );
        }
    }

    /// Writes `repetitions` files of `case`, encoding every batch of a file from the pre-generated
    /// `values` and describing it by reading the encoded remainder.
    fn run_variant_arm(
        case: TimingCase,
        values: &[Option<&str>],
        settings: &JsonSettings,
        repetitions: usize,
        row_group_rows: usize,
    ) {
        for _ in 0..repetitions {
            let mut builder = PathStatsBuilder::new(row_group_rows);
            for _ in 0..case.batches_per_file() {
                let array = json2_array(values, settings).expect("encoded column");
                let batch = shaped_batch(&array, settings);
                builder.update(&batch);
            }
            assert!(
                builder.finish().is_some(),
                "the Variant arm must describe each file"
            );
        }
    }

    /// One described file of a timing case, with the space one batch of it holds.
    struct TimingFile {
        described: StatsView,
        rescanned: StatsView,
        /// Retained structure bytes of one batch of the shaped arm.
        structure: u64,
        /// Bytes of one encoded batch, which both arms build.
        column: u64,
    }

    /// Returns the file both arms describe for `case`, for checking them outside the timing.
    ///
    /// Both arms encode every batch of the file from the same `values` as the timed arms do, and
    /// the space is taken from the first batch, so it is the footprint of one batch.
    fn verify_timing_case(
        case: TimingCase,
        values: &[Option<&str>],
        settings: &JsonSettings,
        row_group_rows: usize,
    ) -> TimingFile {
        let mut shaped_builder = PathStatsBuilder::new(row_group_rows);
        let mut structure = 0;
        let mut column_bytes = 0;
        for batch_index in 0..case.batches_per_file() {
            let column =
                json2_array_with_remainder_shape(values, settings).expect("encoded column");
            let batch = shaped_batch(column.array(), settings);
            shaped_builder.update_with_shapes(&batch, &[(0, &column)]);
            if batch_index == 0 {
                structure = column.remainder_shape().aux_bytes() as u64;
                column_bytes = column.array().get_array_memory_size() as u64;
            }
        }
        let described = stats_view(&shaped_builder.finish());

        let mut variant_builder = PathStatsBuilder::new(row_group_rows);
        for _ in 0..case.batches_per_file() {
            let array = json2_array(values, settings).expect("encoded column");
            let batch = shaped_batch(&array, settings);
            variant_builder.update(&batch);
        }
        let rescanned = stats_view(&variant_builder.finish());

        TimingFile {
            described,
            rescanned,
            structure,
            column: column_bytes,
        }
    }

    /// Timing entry of the prototype: measures writing files and describing them from the remainder
    /// structure recorded while their columns were encoded against writing the same files and
    /// describing them by reading the encoded remainder, each side running from the encode through
    /// the footer entry.
    ///
    /// The row texts, their borrowed form, the settings and both memory estimates are prepared
    /// before any measurement, and every batch of a file is encoded from those texts inside the
    /// measured loop, so a file of several batches pays one encode per batch; encoding parses the
    /// texts, so parsing is part of what each arm measures. The plain case writes one file of eight
    /// batches through one builder and finishes it once, so its repetitions cover the batches and
    /// row groups of a real write; the other cases encode one batch per file. Both arms are warmed
    /// up first, then measured over six rounds that alternate which arm runs first, so neither
    /// always runs after the other. The printed structure size is what a structure retains
    /// (`RemainderShape::aux_bytes`, shared dictionaries counted once), not the peak of a recording.
    ///
    /// Run it explicitly with `cargo nextest run -p mito2 --run-ignored ignored -E
    /// 'test(test_json2_remainder_shape_timing)' --no-capture`, and raise
    /// `JSON2_SHAPE_TIMING_REPEATS` until one round of each arm takes about a second.
    #[test]
    #[ignore = "timing entry, not part of the test suite"]
    #[allow(clippy::print_stdout)]
    fn test_json2_remainder_shape_timing() {
        let rounds = 6;
        let row_group_rows = 4096;
        println!(
            "JSON2 remainder shape timing on thread {:?} of process {}; its CPU time can also be \
             taken from outside (`perf stat -t <tid>`)",
            thread_id(),
            std::process::id(),
        );

        for case in [
            TimingCase::Plain,
            TimingCase::Array,
            TimingCase::WideRepeated,
            TimingCase::HighCardinality,
        ] {
            let settings = pure_remainder_settings();
            let texts = case.batch();
            let values = texts
                .iter()
                .map(|text| Some(text.as_str()))
                .collect::<Vec<_>>();
            let repetitions = std::env::var("JSON2_SHAPE_TIMING_REPEATS")
                .ok()
                .and_then(|repeats| repeats.parse::<usize>().ok())
                .unwrap_or_else(|| case.repetitions());

            let file = verify_timing_case(case, &values, &settings, row_group_rows);
            assert_eq!(
                file.rescanned, file.described,
                "{case:?} must describe the same paths"
            );
            assert!(
                !file.described.dictionary["data"].is_empty(),
                "{case:?} must describe paths"
            );

            // Warm up both arms on the same input.
            run_shape_arm(case, &values, &settings, 1, row_group_rows);
            run_variant_arm(case, &values, &settings, 1, row_group_rows);

            let mut shape_rounds = Vec::with_capacity(rounds);
            let mut variant_rounds = Vec::with_capacity(rounds);
            for round in 0..rounds {
                let shape_first = round.is_multiple_of(2);
                let (shape, variant) = if shape_first {
                    let shape = measured(|| {
                        run_shape_arm(case, &values, &settings, repetitions, row_group_rows)
                    });
                    let variant = measured(|| {
                        run_variant_arm(case, &values, &settings, repetitions, row_group_rows)
                    });
                    (shape, variant)
                } else {
                    let variant = measured(|| {
                        run_variant_arm(case, &values, &settings, repetitions, row_group_rows)
                    });
                    let shape = measured(|| {
                        run_shape_arm(case, &values, &settings, repetitions, row_group_rows)
                    });
                    (shape, variant)
                };
                println!(
                    "{case:?} round {round} ({} first): shape {} cpu {:?}, variant {} cpu {:?}",
                    if shape_first { "shape" } else { "variant" },
                    fmt_duration(shape.0),
                    shape.1,
                    fmt_duration(variant.0),
                    variant.1,
                );
                shape_rounds.push(shape.0);
                variant_rounds.push(variant.0);
            }

            println!(
                "{case:?}: {} rows per batch, {} batches per file, {repetitions} files per round, \
                 row groups of {row_group_rows}\n  shape   min {} median {}\n  variant min {} \
                 median {}\n  retained structure {} bytes ({:.1} B/row), encoded column {} bytes",
                case.rows(),
                case.batches_per_file(),
                fmt_duration(*shape_rounds.iter().min().expect("rounds")),
                fmt_duration(median(&shape_rounds)),
                fmt_duration(*variant_rounds.iter().min().expect("rounds")),
                fmt_duration(median(&variant_rounds)),
                file.structure,
                file.structure as f64 / case.rows() as f64,
                file.column,
            );
        }
    }

    /// Returns `duration` in milliseconds, so two runs can be compared at a glance.
    fn fmt_duration(duration: Duration) -> String {
        format!("{:.1} ms", duration.as_secs_f64() * 1e3)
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
    fn test_many_keys_payload_exceeds_old_limits() {
        let keys = (0..2000)
            .map(|key| {
                let subfields = ["a", "b", "c"]
                    .iter()
                    .map(|suffix| format!(r#""subfield_{suffix}": 1"#))
                    .collect::<Vec<_>>()
                    .join(",");
                format!(r#""key_{key:04}": {{{subfields}}}"#)
            })
            .collect::<Vec<_>>()
            .join(",");
        let json = format!("{{{keys}}}");
        let batch = one_column(&[Some(json.as_str())]);
        let metadata = footer(&[batch], 1);
        let (payload, stats) = path_stats_json(&metadata);
        let nodes = stats["nodes"].as_array().expect("nodes");

        assert_eq!(2 + 2000 + 2000 * 3, nodes.len());
        assert!(nodes.len() > 4096);
        assert!(payload.len() > 256 * 1024);
        assert_eq!(stats["roots"], json!([1]));
        assert!(
            nodes
                .iter()
                .any(|node| node["parent"] == 1 && node["segment"] == "key_0000")
        );
        assert!(
            nodes
                .iter()
                .any(|node| node["parent"] == 1 && node["segment"] == "key_1999")
        );
        assert_eq!(
            stats["groups"],
            json!([{
                "rows": 1,
                "nodes": (1..nodes.len() as u32).collect::<Vec<_>>(),
                "opaque": [],
            }])
        );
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

    pub(crate) const CHECKSUM_CHARS: usize = 8;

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
