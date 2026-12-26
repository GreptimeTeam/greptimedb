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
//! tracks, and [`PathStats`] reads them back from the footer entry
//! [`JSON2_REMAINDER_PATHS_KEY`](crate::sst::parquet::JSON2_REMAINDER_PATHS_KEY) so a reader can skip
//! a row group without decoding it.
//!
//! Only the root `!__remainder__!` of a JSON2 layout v2 column is described, and every path is
//! relative to the JSON object of that column, which is looked up by its exact physical column name.
//! Object segments are exact keys, so the key `"a.b"` is the one-segment path `["a.b"]` and stays
//! distinct from the two-segment path `["a", "b"]`. Explicit (promoted) children of the root struct
//! are not described: a caller must only ask about paths its source cannot resolve from an explicit
//! column. Nesting is read from internal shapes when available, or through the native Variant
//! accessors otherwise, so no JSON value is rebuilt.
//!
//! A recorded path means some row of the row group holds a value or a JSON null there, so the
//! statistics prove the absence of a path. They cannot decide a predicate that is satisfied by a
//! missing path, such as `json_get(j, 'a') IS NULL`.
//!
//! Each array layer adds one shared element marker node. A path below an array records the keys
//! that occur in at least one element, not the element index; a literal object key such as `"0"`,
//! `"[*]"` or `""` stays a distinct key segment. An empty array records no element marker. Format
//! version 1 payloads have no element marker, so their opaque array nodes keep every path below
//! them possible. Only object keys and single fixed numeric indices are queried below.
//!
//! A payload whose checksum does not match, that cannot be decoded, or that does not describe the
//! row groups of the file is ignored. A missing or rejected payload only costs pruning, never
//! correctness.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::mem;

#[cfg(test)]
use std::sync::Arc;
#[cfg(test)]
use std::sync::atomic::{AtomicBool, Ordering};

use common_query::json_get::JsonPathSegment;
use datatypes::arrow::array::{Array, BinaryArray, DictionaryArray, StructArray};
use datatypes::arrow::datatypes::{SchemaRef, UInt32Type};
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::arrow_array::binary_array_value;
use datatypes::extension::json::{
    JSON2_REMAINDER_FIELD_NAME, is_json2_extension_type, json2_remainder_field,
};
use datatypes::vectors::json::{remainder_shape, strip_remainder_shape_schema};
use parquet::file::metadata::{KeyValue, ParquetMetaData};
use parquet::variant::{Variant, VariantArray, VariantMetadata};
use serde::{Deserialize, Serialize};

use crate::sst::parquet::JSON2_REMAINDER_PATHS_KEY;

/// Node id of the synthetic root that parents the node of every JSON2 column of a file.
const ROOT: u32 = 0;

/// Version of the encoded payload.
const FORMAT_VERSION: u8 = 2;

/// Version of a payload whose arrays are opaque and carry no element markers.
const LEGACY_FORMAT_VERSION: u8 = 1;

/// Hex digits of the CRC32 checksum prefixed to the encoded payload.
const CHECKSUM_CHARS: usize = 8;

/// Child name of the Variant metadata part.
const VARIANT_METADATA_FIELD: &str = "metadata";

/// Child name of the Variant value part.
const VARIANT_VALUE_FIELD: &str = "value";

/// Builds the JSON2 remainder path statistics of one SST while its writer appends batches.
///
/// The builder must be created per file and receive every batch of that file, in file order, with
/// the `row_group_rows` the writer cuts row groups at. Row groups are cut every `row_group_rows`
/// rows from the start of the file like the Parquet writers do, so the last one may be shorter.
/// A batch whose physical schema differs from the first one drops the statistics of the file.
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
    #[cfg(test)]
    shape_visits: usize,
    #[cfg(test)]
    variant_visits: usize,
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
            #[cfg(test)]
            shape_visits: 0,
            #[cfg(test)]
            variant_visits: 0,
        }
    }

    /// Adds the next batch written to the file.
    pub(crate) fn update(&mut self, batch: &RecordBatch) {
        let rows = batch.num_rows();
        if self.disabled || self.dropped || rows == 0 {
            return;
        }
        if !self.detect(batch) {
            return;
        }

        let columns = self.remainders(batch);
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
            if detected.as_ref() != schema.as_ref()
                && strip_remainder_shape_schema(detected).as_ref()
                    != strip_remainder_shape_schema(&schema).as_ref()
            {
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

    /// Locates the remainder parts of the described root columns of `batch`.
    fn remainders<'a>(&self, batch: &'a RecordBatch) -> Vec<RootColumn<'a>> {
        let mut columns = Vec::with_capacity(self.columns.len());
        for (index, root) in &self.columns {
            let column = batch.column(*index).as_any().downcast_ref::<StructArray>();
            let variants = column
                .and_then(|column| column.column_by_name(JSON2_REMAINDER_FIELD_NAME))
                .and_then(|remainder| remainder.as_any().downcast_ref::<StructArray>())
                .and_then(unshredded_variant);
            columns.push(RootColumn {
                root: *root,
                variants,
                shape: column.and_then(remainder_shape),
            });
        }
        columns
    }

    /// Records rows `offset..offset + len` of `batch` into the row group being built.
    fn record_slice(&mut self, columns: &[RootColumn<'_>], offset: usize, len: usize) {
        {
            let mut recorder = Recorder {
                trie: &mut self.trie,
                group: &mut self.current,
                #[cfg(test)]
                shape_visits: &mut self.shape_visits,
                #[cfg(test)]
                variant_visits: &mut self.variant_visits,
            };
            for column in columns {
                match &column.variants {
                    Some(variants) => {
                        recorder.record_column(column.root, variants, column.shape, offset, len)
                    }
                    None => recorder.group.mark_opaque(column.root),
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
        encode_payload(self.trie, self.roots.into_values().collect(), self.groups)
    }
}

/// Encodes the payload of one file from its trie, its root columns and its row groups.
fn encode_payload(trie: PathTrie, roots: Vec<u32>, groups: Vec<GroupPaths>) -> Option<String> {
    let mut nodes = Vec::with_capacity(trie.nodes.len());
    for (id, node) in trie.nodes.into_iter().enumerate() {
        let id = u32::try_from(id).ok()?;
        nodes.push(EncodedNode {
            parent: (id != ROOT).then_some(node.parent),
            segment: node.segment,
            array: node.array,
        });
    }
    let groups = groups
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

/// One JSON2 root column of a batch and the location of its remainders.
struct RootColumn<'a> {
    /// Trie node of the column name.
    root: u32,
    /// Unshredded Variant parts, or `None` when the column does not use that layout.
    variants: Option<VariantArray>,
    shape: Option<&'a DictionaryArray<UInt32Type>>,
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
    #[cfg(test)]
    shape_visits: &'a mut usize,
    #[cfg(test)]
    variant_visits: &'a mut usize,
}

impl Recorder<'_> {
    /// Records rows `offset..offset + len` of one root column.
    fn record_column(
        &mut self,
        root: u32,
        variants: &VariantArray,
        shapes: Option<&DictionaryArray<UInt32Type>>,
        offset: usize,
        len: usize,
    ) {
        self.group.add(root);
        // Nothing below a column that is already unknown can be decided by later rows.
        if self.group.is_opaque(root) {
            return;
        }

        let metadata = variants.metadata_column();
        let value = variants.value_column();
        let shape_values = shapes.and_then(|shapes| {
            shapes
                .values()
                .as_any()
                .downcast_ref::<BinaryArray>()
                .map(|values| (shapes, values))
        });
        let mut seen = HashSet::new();
        for index in offset..offset + len {
            // A null Variant cell, or a null part, describes no path.
            if variants.is_null(index) || value.is_null(index) || metadata.is_null(index) {
                continue;
            }
            // `binary_array_value` documents that it does not check for nulls.
            let metadata_bytes = binary_array_value(metadata, index);
            if metadata_bytes.is_empty() {
                self.group.mark_opaque(root);
                return;
            }
            let shape = shape_values.and_then(|(shapes, values)| {
                let key = shapes.key(index)?;
                values.is_valid(key).then(|| values.value(key))
            });
            if let Some(shape) = shape {
                if binary_array_value(value, index).is_empty() {
                    self.group.mark_opaque(root);
                    return;
                }
                let pair = (metadata_bytes, shape);
                if seen.contains(&pair) {
                    continue;
                }
                #[cfg(test)]
                {
                    *self.shape_visits += 1;
                }
                let dictionary = VariantMetadata::new(metadata_bytes);
                if let Some(paths) = shape_paths(&dictionary, shape) {
                    seen.insert(pair);
                    if !self.record_shape(root, paths) {
                        return;
                    }
                    continue;
                }
            }
            let value_bytes = binary_array_value(value, index);
            if value_bytes.is_empty() {
                self.group.mark_opaque(root);
                return;
            }
            #[cfg(test)]
            {
                *self.variant_visits += 1;
            }
            let variant = Variant::new(metadata_bytes, value_bytes);
            // Nothing below the column can be decided once a row made it unknown.
            if !self.record_row(root, variant) {
                return;
            }
        }
    }

    fn record_shape(&mut self, root: u32, paths: Vec<(usize, Option<&str>)>) -> bool {
        let mut nodes = vec![Some(root)];
        for (parent, segment) in paths {
            let Some(parent) = nodes[parent] else {
                nodes.push(None);
                continue;
            };
            let node = match segment {
                Some(segment) => self.trie.intern(parent, segment),
                None => self.trie.intern_array(parent),
            };
            if let Some(node) = node {
                self.group.add(node);
            } else {
                self.group.mark_opaque(parent);
                if parent == root {
                    return false;
                }
            }
            nodes.push(node);
        }
        true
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

fn shape_paths<'a>(
    metadata: &VariantMetadata<'a>,
    shape: &[u8],
) -> Option<Vec<(usize, Option<&'a str>)>> {
    fn read_node<'a>(
        parent: usize,
        input: &mut &[u8],
        metadata: &VariantMetadata<'a>,
        paths: &mut Vec<(usize, Option<&'a str>)>,
    ) -> Option<()> {
        let (&tag, rest) = input.split_first()?;
        *input = rest;
        match tag {
            0 => Some(()),
            2 => {
                let count = read_uleb128(input)?;
                if count == 0 {
                    return None;
                }
                for _ in 0..count {
                    let id = read_uleb128(input)?;
                    if id >= metadata.len() {
                        return None;
                    }
                    let name = metadata.get(id).ok()?;
                    let node = paths.len() + 1;
                    paths.push((parent, Some(name)));
                    read_node(node, input, metadata, paths)?;
                }
                Some(())
            }
            3 => {
                let count = read_uleb128(input)?;
                if count == 0 {
                    return None;
                }
                let elements = paths.len() + 1;
                paths.push((parent, None));
                for _ in 0..count {
                    read_node(elements, input, metadata, paths)?;
                }
                Some(())
            }
            _ => None,
        }
    }

    let mut remaining = shape;
    let mut paths = Vec::new();
    read_node(0, &mut remaining, metadata, &mut paths)?;
    remaining.is_empty().then_some(paths)
}

fn read_uleb128(input: &mut &[u8]) -> Option<usize> {
    let mut value = 0;
    let mut shift = 0;
    loop {
        let (&byte, rest) = input.split_first()?;
        *input = rest;
        let part = usize::from(byte & 0x7f);
        if shift >= usize::BITS || part > (usize::MAX >> shift) {
            return None;
        }
        value |= part << shift;
        if byte & 0x80 == 0 {
            return Some(value);
        }
        shift += 7;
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

/// JSON2 remainder path statistics of one file, restored from its footer entry.
///
/// The caller must only ask about paths that the source cannot resolve from an explicit column,
/// because only the root remainder of each JSON2 column is described. See the module documentation.
pub(crate) struct PathStats {
    /// Children of each trie node, keyed by segment.
    children: HashMap<u32, HashMap<String, u32>>,
    /// Element marker of each node that holds an array.
    array_children: HashMap<u32, u32>,
    /// Trie node of each described root column, keyed by the column name.
    roots: HashMap<String, u32>,
    /// Described row groups, in file order.
    groups: Vec<GroupPaths>,
    /// Whether the payload carries element markers, so paths below arrays are exact.
    exact: bool,
}

impl PathStats {
    /// Reads the statistics of a file, or nothing when the footer has no usable entry.
    pub(crate) fn from_metadata(metadata: &ParquetMetaData) -> Option<Self> {
        let mut entries = metadata
            .file_metadata()
            .key_value_metadata()?
            .iter()
            .filter(|kv| kv.key == JSON2_REMAINDER_PATHS_KEY);
        let payload = entries.next()?.value.as_deref()?;
        // A duplicated entry is ambiguous, so none of them can be trusted.
        if entries.next().is_some() {
            return None;
        }
        let stats = Self::decode(payload)?;

        // The payload must describe exactly the row groups written to this file.
        if stats.groups.len() != metadata.num_row_groups() {
            return None;
        }
        for (group, row_group) in stats.groups.iter().zip(metadata.row_groups()) {
            if i64::try_from(group.rows).ok()? != row_group.num_rows() {
                return None;
            }
        }
        Some(stats)
    }

    /// Returns whether this file describes its paths exactly and completely.
    ///
    /// A payload of the legacy format has no element markers, so a path below an array is only
    /// known to be possible, and an opaque node hides whatever its own values hold. Neither may
    /// stand in for what the rows of this file contribute.
    pub(crate) fn is_exact(&self) -> bool {
        self.exact && self.groups.iter().all(|group| group.opaque.is_empty())
    }

    /// Returns the sorted names of the JSON2 columns this file describes.
    pub(crate) fn described_columns(&self) -> Vec<&str> {
        let mut columns = self.roots.keys().map(String::as_str).collect::<Vec<_>>();
        columns.sort_unstable();
        columns
    }

    /// Returns whether row group `group` of `column` may hold `path` below the remainder of the
    /// JSON2 column `column`.
    ///
    /// A path is relative to the JSON object of the column. Returns `true` when the file does not
    /// describe the column or the row group, and below every node whose descendants are unknown.
    pub(crate) fn may_contain(&self, column: &str, group: usize, path: &[JsonPathSegment]) -> bool {
        let Some(root) = self.roots.get(column).copied() else {
            return true;
        };
        let Some(group) = self.groups.get(group) else {
            return true;
        };

        if !group.contains(root) {
            return true;
        }

        let mut node = root;
        for segment in path {
            // A node whose descendants are unknown decides every path below it.
            if group.is_opaque(node) {
                return true;
            }
            let child = match segment {
                JsonPathSegment::Key(key) => self
                    .children
                    .get(&node)
                    .and_then(|children| children.get(key))
                    .copied(),
                JsonPathSegment::Array => self.array_children.get(&node).copied(),
            };
            match child {
                Some(child) if group.contains(child) => node = child,
                _ => return false,
            }
        }
        group.contains(node)
    }

    /// Restores the statistics from the footer payload.
    fn decode(payload: &str) -> Option<Self> {
        let checksum = u32::from_str_radix(payload.get(..CHECKSUM_CHARS)?, 16).ok()?;
        let body = payload.get(CHECKSUM_CHARS..)?;
        if checksum != crc32fast::hash(body.as_bytes()) {
            return None;
        }

        let encoded = serde_json::from_str::<EncodedStats>(body).ok()?;
        let legacy = encoded.version == LEGACY_FORMAT_VERSION;
        if (encoded.version != FORMAT_VERSION && !legacy) || encoded.nodes.is_empty() {
            return None;
        }

        let node_count = encoded.nodes.len();
        let mut children: HashMap<u32, HashMap<String, u32>> = HashMap::new();
        let mut array_children: HashMap<u32, u32> = HashMap::new();
        let mut parents = vec![ROOT; node_count];
        // Column-level nodes by id, so the roots need not repeat the column names.
        let mut column_nodes: HashMap<u32, String> = HashMap::new();
        for (id, node) in encoded.nodes.iter().enumerate() {
            let id = u32::try_from(id).ok()?;
            if id == ROOT {
                if node.parent.is_some() || !node.segment.is_empty() || node.array {
                    return None;
                }
                continue;
            }
            // A parent below its child also rules out cycles.
            let parent = node.parent.filter(|parent| *parent < id)?;
            if node.array {
                // Array markers have no name and never sit at column level.
                if legacy || parent == ROOT || !node.segment.is_empty() {
                    return None;
                }
                if array_children.insert(parent, id).is_some() {
                    return None;
                }
            } else {
                // A column name is never empty, while an empty object key is legal.
                if parent == ROOT && node.segment.is_empty() {
                    return None;
                }
                let siblings = children.entry(parent).or_default();
                if siblings.insert(node.segment.clone(), id).is_some() {
                    return None;
                }
                if parent == ROOT {
                    column_nodes.insert(id, node.segment.clone());
                }
            }
            parents[id as usize] = parent;
        }

        if encoded.roots.is_empty() {
            return None;
        }
        let mut roots = HashMap::with_capacity(encoded.roots.len());
        for node in &encoded.roots {
            // A root must name a column-level node, and the name comes from that node.
            let column = column_nodes.get(node)?;
            if roots.insert(column.clone(), *node).is_some() {
                return None;
            }
        }
        // Every column-level node must be described by exactly one root.
        if roots.len() != column_nodes.len() {
            return None;
        }

        let mut groups = Vec::with_capacity(encoded.groups.len());
        let mut reachable = vec![false; node_count];
        for group in encoded.groups {
            let nodes = sorted_node_ids(group.nodes, node_count)?;
            let opaque = sorted_node_ids(group.opaque, node_count)?;
            if !opaque.iter().all(|node| nodes.binary_search(node).is_ok()) {
                return None;
            }

            // A query stops at the first member whose ancestors are missing, so a group must
            // describe a rooted subtree: every member has all its ancestors and every root column
            // is a member. Ids ascend and every parent id is smaller, so one pass suffices, and the
            // same members then clear the marks.
            for node in &nodes {
                let parent = parents[*node as usize];
                if parent != ROOT && !reachable[parent as usize] {
                    return None;
                }
                reachable[*node as usize] = true;
            }
            for root in roots.values() {
                if !reachable[*root as usize] {
                    return None;
                }
            }
            for node in &nodes {
                reachable[*node as usize] = false;
            }

            groups.push(GroupPaths {
                rows: usize::try_from(group.rows).ok()?,
                nodes,
                opaque,
            });
        }

        Some(Self {
            children,
            array_children,
            roots,
            groups,
            exact: !legacy,
        })
    }
}

/// Path statistics of source row groups whose rows a writer contributes unchanged.
///
/// A merge that appends whole inputs to one output row group can union their descriptions instead
/// of walking every value again. The union is exact only while each source still describes every
/// row it contributes, which the caller must prove: nothing here re-reads a row.
pub(crate) struct PathStatsCarry {
    sources: Vec<PathStats>,
    rows: usize,
    /// Set when a writer takes the entry of this carry.
    #[cfg(test)]
    adopted: Arc<AtomicBool>,
}

/// Reports whether a [`PathStatsCarry`] was adopted, for tests that cannot see the writer.
#[cfg(test)]
#[derive(Clone)]
pub(crate) struct PathStatsCarryWitness(Arc<AtomicBool>);

#[cfg(test)]
impl PathStatsCarryWitness {
    pub(crate) fn adopted(&self) -> bool {
        self.0.load(Ordering::Relaxed)
    }
}

impl PathStatsCarry {
    /// Creates a carry of `sources`, which together hold `rows` rows.
    ///
    /// The caller must have proven that the output row group holds exactly those rows in these
    /// numbers, that no source row is filtered or reordered into another group, and that the
    /// writer keeps every described column layout as it is.
    pub(crate) fn new(sources: Vec<PathStats>, rows: usize) -> Self {
        Self {
            sources,
            rows,
            #[cfg(test)]
            adopted: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Returns the rows of the source row groups.
    pub(crate) fn rows(&self) -> usize {
        self.rows
    }

    /// Returns a handle that reports whether a writer took this carry's entry.
    #[cfg(test)]
    pub(crate) fn witness(&self) -> PathStatsCarryWitness {
        PathStatsCarryWitness(self.adopted.clone())
    }

    /// Returns the footer entry of a file whose only row group holds `rows` rows, or nothing when
    /// the sources cannot describe one row group together.
    pub(crate) fn into_entry(self, rows: usize) -> Option<KeyValue> {
        if rows != self.rows {
            return None;
        }
        let entry = merge_entry(&self.sources, rows);
        #[cfg(test)]
        if entry.is_some() {
            self.adopted.store(true, Ordering::Relaxed);
        }
        entry
    }
}

/// Returns whether a merge of `rows` rows yields one row group that the writer never ends early.
///
/// Both Parquet writers buffer a row group and write it once it holds `capacity` rows, so a file
/// sees its bytes only after a full row group. A merge of at most `capacity` rows therefore fills
/// at most one row group, and the file size limit cannot end the file before the merge does — as
/// long as the merge does not fill that row group to its last row, and as long as the limit is not
/// zero, which trips on the first batch.
pub(crate) fn fits_one_row_group(
    rows: usize,
    capacity: usize,
    max_file_size: Option<usize>,
) -> bool {
    match max_file_size {
        None => rows <= capacity,
        Some(0) => false,
        Some(_) => rows < capacity,
    }
}

/// Returns the entry of one row group of `rows` rows that holds every row of `sources`.
///
/// Node ids are remapped by segment, so the sources' own tries are irrelevant: only the paths they
/// record, their element markers and their opaque marks are carried over.
fn merge_entry(sources: &[PathStats], rows: usize) -> Option<KeyValue> {
    let (first, rest) = sources.split_first()?;
    // A source without row groups describes nothing this row group could inherit.
    if sources.iter().any(|source| source.groups.is_empty()) {
        return None;
    }
    // The output describes exactly the columns of this merge, so a source describing another set
    // would either lose precision or describe a column its rows do not hold.
    let columns = first.described_columns();
    if rest.iter().any(|source| {
        source.roots.len() != columns.len()
            || !columns
                .iter()
                .all(|column| source.roots.contains_key(*column))
    }) {
        return None;
    }

    let mut trie = PathTrie::new();
    let mut roots = Vec::with_capacity(columns.len());
    for column in &columns {
        roots.push(trie.intern(ROOT, column)?);
    }

    let mut opaque = Vec::new();
    for source in sources {
        for source_group in &source.groups {
            for (column, root) in columns.iter().zip(&roots) {
                let source_root = *source.roots.get(*column)?;
                copy_paths(
                    &mut trie,
                    source,
                    source_group,
                    &mut opaque,
                    source_root,
                    *root,
                )?;
            }
        }
    }

    // Every node of the trie below the synthetic root occurs in the one row group.
    let node_count = u32::try_from(trie.nodes.len()).ok()?;
    opaque.sort_unstable();
    opaque.dedup();
    let group = GroupPaths {
        rows,
        nodes: (1..node_count).collect(),
        opaque,
    };
    let payload = encode_payload(trie, roots, vec![group])?;
    Some(KeyValue::new(
        JSON2_REMAINDER_PATHS_KEY.to_string(),
        payload,
    ))
}

/// Copies the paths `source_group` records below `source_root` into `trie` and `group`.
///
/// A node marked opaque keeps its mark, and the paths recorded below it before it became opaque
/// are copied as well: a query stops at the mark, so the extra nodes can never prune a row.
fn copy_paths(
    trie: &mut PathTrie,
    source: &PathStats,
    source_group: &GroupPaths,
    opaque: &mut Vec<u32>,
    source_root: u32,
    root: u32,
) -> Option<()> {
    // A decoded source describes the column in every row group; anything else is not exact.
    if !source_group.contains(source_root) {
        return None;
    }
    // Iterative so a deeply nested value cannot exhaust the stack.
    let mut pending = vec![(source_root, root)];
    while let Some((node, target)) = pending.pop() {
        if source_group.is_opaque(node) {
            opaque.push(target);
        }
        if let Some(children) = source.children.get(&node) {
            for (segment, child) in children {
                if source_group.contains(*child) {
                    pending.push((*child, trie.intern(target, segment)?));
                }
            }
        }
        if let Some(array) = source.array_children.get(&node)
            && source_group.contains(*array)
        {
            pending.push((*array, trie.intern_array(target)?));
        }
    }
    Some(())
}

/// Returns `ids` when it is strictly increasing and stays in `0..node_count`.
fn sorted_node_ids(ids: Vec<u32>, node_count: usize) -> Option<Vec<u32>> {
    let mut previous = None;
    for id in &ids {
        if *id as usize >= node_count || previous.is_some_and(|previous| previous >= *id) {
            return None;
        }
        previous = Some(*id);
    }
    Some(ids)
}

/// Encoded statistics of one file.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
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
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct EncodedNode {
    /// Parent node id, `None` for [`ROOT`].
    parent: Option<u32>,
    /// Segment leading from the parent to this node.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    segment: String,
    /// Whether this node is the shared element marker of one array layer.
    #[serde(default, skip_serializing_if = "is_false")]
    array: bool,
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// One encoded row group.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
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

    use datatypes::arrow::array::{
        ArrayRef, BinaryViewArray, Int64Array, StringArray, UInt32Array,
    };
    use datatypes::arrow::datatypes::{DataType, Field, Fields, Schema};
    use datatypes::extension::json::{Json2ExtensionType, JsonMetadata};
    use datatypes::json::JsonSettings;
    use datatypes::vectors::json::with_remainder_shape;
    use parquet::arrow::ArrowWriter;
    use parquet::file::metadata::ParquetMetaData;
    use parquet::file::properties::WriterProperties;
    use parquet::variant::{VariantType, json_to_variant};
    use serde_json::json;

    use super::test_util::{path_stats_json, stats_answers};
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

    /// Raw Variant metadata and value parts of one row.
    type VariantParts<'a> = (Option<&'a [u8]>, Option<&'a [u8]>);

    /// Returns a JSON2 layout v2 root column holding the given raw Variant parts.
    fn raw_variant_column(column: &str, parts: &[VariantParts<'_>]) -> (Field, ArrayRef) {
        let metadata: ArrayRef = Arc::new(BinaryViewArray::from_iter(parts.iter().map(|x| x.0)));
        let value: ArrayRef = Arc::new(BinaryViewArray::from_iter(parts.iter().map(|x| x.1)));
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

    /// Returns a batch with a shredded Variant remainder.
    fn shredded_variant_batch() -> RecordBatch {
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
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![field])),
            vec![Arc::new(data) as ArrayRef],
        )
        .unwrap()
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
        footer_with(
            batches,
            row_group_rows,
            build_stats(batches, row_group_rows).into_iter().collect(),
        )
    }

    /// Writes `batches` as one file with `key_values` as its footer entries.
    fn footer_with(
        batches: &[RecordBatch],
        row_group_rows: usize,
        key_values: Vec<KeyValue>,
    ) -> ParquetMetaData {
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(row_group_rows))
            .set_key_value_metadata(Some(key_values))
            .build();
        let mut buffer = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buffer, batches[0].schema(), Some(props))
            .expect("create writer");
        for batch in batches {
            writer.write(batch).expect("write batch");
        }
        writer.close().expect("close writer")
    }

    /// Builds the statistics of `batches` and reads them back from a file with the same row groups.
    fn stats_of(batches: &[RecordBatch], row_group_rows: usize) -> PathStats {
        let metadata = footer(batches, row_group_rows);
        PathStats::from_metadata(&metadata).expect("statistics of the written file")
    }

    /// Returns the checksummed footer value of `batches`.
    fn footer_value(batches: &[RecordBatch], row_group_rows: usize) -> String {
        build_stats(batches, row_group_rows)
            .expect("payload")
            .value
            .expect("payload value")
    }

    /// Returns `body` prefixed with its checksum.
    fn with_checksum(body: &str) -> String {
        format!("{:08x}{body}", crc32fast::hash(body.as_bytes()))
    }

    /// Returns the unchecksummed payload of `batches`.
    fn payload_of(batches: &[RecordBatch], row_group_rows: usize) -> serde_json::Value {
        let value = footer_value(batches, row_group_rows);
        let body = value.get(CHECKSUM_CHARS..).expect("checksum prefix");
        serde_json::from_str(body).expect("payload json")
    }

    fn path(segments: &[&str]) -> Vec<JsonPathSegment> {
        segments
            .iter()
            .map(|segment| JsonPathSegment::Key(segment.to_string()))
            .collect()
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

    fn with_shapes(
        batch: &RecordBatch,
        keys: Vec<Option<u32>>,
        values: Vec<Option<&[u8]>>,
    ) -> RecordBatch {
        let shape = DictionaryArray::<UInt32Type>::try_new(
            UInt32Array::from(keys),
            Arc::new(BinaryArray::from(values)),
        )
        .unwrap();
        let root = batch
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let root = with_remainder_shape(root, Arc::new(shape));
        let field = batch
            .schema_ref()
            .field(0)
            .clone()
            .with_data_type(root.data_type().clone());
        let schema = Arc::new(Schema::new_with_metadata(
            vec![field],
            batch.schema_ref().metadata().clone(),
        ));
        RecordBatch::try_new(schema, vec![Arc::new(root)]).unwrap()
    }

    fn recorded_stats(builder: PathStatsBuilder) -> PathStats {
        let entry = builder.finish().expect("statistics");
        PathStats::decode(entry.value.as_deref().unwrap()).unwrap()
    }

    fn assert_equivalent_stats(actual: &PathStats, expected: &PathStats) {
        fn paths(stats: &PathStats) -> Vec<Vec<JsonPathSegment>> {
            fn visit(
                stats: &PathStats,
                node: u32,
                current: &mut Vec<JsonPathSegment>,
                result: &mut Vec<Vec<JsonPathSegment>>,
            ) {
                result.push(current.clone());
                if let Some(children) = stats.children.get(&node) {
                    for (name, child) in children {
                        current.push(JsonPathSegment::Key(name.clone()));
                        visit(stats, *child, current, result);
                        current.pop();
                    }
                }
                if let Some(child) = stats.array_children.get(&node) {
                    current.push(JsonPathSegment::Array);
                    visit(stats, *child, current, result);
                    current.pop();
                }
            }

            let mut result = Vec::new();
            visit(stats, stats.roots["data"], &mut Vec::new(), &mut result);
            result
        }

        assert_eq!(actual.groups.len(), expected.groups.len());
        assert_eq!(actual.is_exact(), expected.is_exact());
        let all_paths = paths(actual)
            .into_iter()
            .chain(paths(expected))
            .collect::<Vec<_>>();
        for group in 0..actual.groups.len() {
            assert_eq!(actual.groups[group].rows, expected.groups[group].rows);
            assert_eq!(
                actual.groups[group].opaque.is_empty(),
                expected.groups[group].opaque.is_empty()
            );
            for path in &all_paths {
                assert_eq!(
                    actual.may_contain("data", group, path),
                    expected.may_contain("data", group, path),
                    "group {group}, path {path:?}",
                );
            }
        }
    }

    #[test]
    fn test_shape_deduplicates_referenced_pairs_per_row_group_slice() {
        let rows = [
            Some(r#"{"a":1}"#),
            Some(r#"{"a":2}"#),
            Some(r#"{"b":1}"#),
            Some(r#"{"b":2}"#),
            Some(r#"{"a":3}"#),
            None,
            Some(r#"{"b":3}"#),
            Some(r#"{"a":4}"#),
            Some(r#"{"b":4}"#),
        ];
        let batch = one_column(&rows);
        let marked = with_shapes(
            &batch,
            vec![
                Some(0),
                Some(1),
                Some(0),
                Some(0),
                Some(1),
                Some(0),
                Some(1),
                Some(0),
                Some(0),
            ],
            vec![Some(&[2, 1, 0, 0]), Some(&[2, 1, 0, 0]), Some(&[255])],
        );
        let mut actual = PathStatsBuilder::new(4);
        actual.update(&marked.slice(0, 2));
        actual.update(&marked.slice(2, 7));
        assert_eq!(actual.shape_visits, 5);
        assert_eq!(actual.variant_visits, 0);

        let mut expected = PathStatsBuilder::new(4);
        expected.update(&batch.slice(0, 2));
        expected.update(&batch.slice(2, 7));
        assert_eq!(expected.variant_visits, 8);
        let (actual, expected) = (recorded_stats(actual), recorded_stats(expected));
        assert_equivalent_stats(&actual, &expected);
        assert!(actual.may_contain("data", 0, &path(&["a"])));
        assert!(actual.may_contain("data", 0, &path(&["b"])));
        assert!(!actual.may_contain("data", 2, &path(&["a"])));
        assert!(actual.may_contain("data", 2, &path(&["b"])));
    }

    #[test]
    fn test_shape_different_structure_same_metadata_and_array_paths() {
        let rows = [
            Some(r#"{"a":1,"b":2}"#),
            Some(r#"{"a":{"b":2},"b":3}"#),
            Some(r#"{"a":4,"b":5}"#),
            Some(r#"{"events":[{"n":1},{"n":2}]}"#),
            Some(r#"{"events":[]}"#),
            Some(r#"{"a.b":null}"#),
            Some(r#"{"a":{"b":1}}"#),
            Some(r#"{"":{}}"#),
            Some("null"),
            Some(r#"{"events":[[{"n":1}],{"n":2}]}"#),
        ];
        let batch = one_column(&rows);
        let meta = batch
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap()
            .column_by_name(JSON2_REMAINDER_FIELD_NAME)
            .unwrap()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap()
            .column_by_name(VARIANT_METADATA_FIELD)
            .unwrap();
        assert_eq!(binary_array_value(meta, 0), binary_array_value(meta, 1));
        assert_eq!(binary_array_value(meta, 0), binary_array_value(meta, 2));
        let marked = with_shapes(
            &batch,
            vec![
                Some(0),
                Some(1),
                Some(0),
                Some(2),
                Some(3),
                Some(4),
                Some(5),
                Some(6),
                Some(7),
                Some(8),
            ],
            vec![
                Some(&[2, 2, 0, 0, 1, 0]),
                Some(&[2, 2, 0, 2, 1, 1, 0, 1, 0]),
                Some(&[2, 1, 0, 3, 2, 2, 1, 1, 0, 2, 1, 1, 0]),
                Some(&[2, 1, 0, 0]),
                Some(&[2, 1, 0, 0]),
                Some(&[2, 1, 0, 2, 1, 1, 0]),
                Some(&[2, 1, 0, 0]),
                Some(&[0]),
                Some(&[2, 1, 0, 3, 2, 3, 1, 2, 1, 1, 0, 2, 1, 1, 0]),
                Some(&[3, 0]),
            ],
        );
        let mut actual = PathStatsBuilder::new(3);
        actual.update(&marked);
        assert_eq!(actual.shape_visits, 9);
        assert_eq!(actual.variant_visits, 0);
        let mut expected = PathStatsBuilder::new(3);
        expected.update(&batch);
        let (actual, expected) = (recorded_stats(actual), recorded_stats(expected));
        assert_equivalent_stats(&actual, &expected);
        assert!(actual.may_contain("data", 0, &path(&["a", "b"])));
        assert!(!actual.may_contain("data", 0, &path(&["a.b"])));
        assert!(actual.may_contain(
            "data",
            1,
            &[
                JsonPathSegment::Key("events".into()),
                JsonPathSegment::Array,
                JsonPathSegment::Key("n".into())
            ]
        ));
        assert!(actual.may_contain("data", 1, &path(&["a.b"])));
        assert!(!actual.may_contain("data", 1, &path(&["a", "b"])));
        assert!(actual.may_contain(
            "data",
            3,
            &[
                JsonPathSegment::Key("events".into()),
                JsonPathSegment::Array,
                JsonPathSegment::Array,
                JsonPathSegment::Key("n".into()),
            ]
        ));
        assert!(actual.may_contain(
            "data",
            3,
            &[
                JsonPathSegment::Key("events".into()),
                JsonPathSegment::Array,
                JsonPathSegment::Key("n".into()),
            ]
        ));
    }

    #[test]
    fn test_shape_uleb128_large_counts_and_field_ids() {
        let fields = (0..130)
            .map(|index| format!(r#""k{index:03}":{index}"#))
            .collect::<Vec<_>>()
            .join(",");
        let object = format!("{{{fields}}}");
        let array = format!("[{}]", vec!["0"; 130].join(","));
        let batch = one_column(&[Some(&object), Some(&object), Some(&array)]);
        let mut object_shape = vec![2, 0x82, 1];
        for id in 0..130_u16 {
            if id < 128 {
                object_shape.push(id as u8);
            } else {
                object_shape.extend_from_slice(&[(id as u8 & 0x7f) | 0x80, 1]);
            }
            object_shape.push(0);
        }
        let mut array_shape = vec![3, 0x82, 1];
        array_shape.extend(std::iter::repeat_n(0, 130));
        let marked = with_shapes(
            &batch,
            vec![Some(0), Some(0), Some(1)],
            vec![Some(&object_shape), Some(&array_shape)],
        );
        let mut actual = PathStatsBuilder::new(2);
        actual.update(&marked);
        assert_eq!(actual.shape_visits, 2);
        assert_eq!(actual.variant_visits, 0);
        let mut expected = PathStatsBuilder::new(2);
        expected.update(&batch);
        let (actual, expected) = (recorded_stats(actual), recorded_stats(expected));
        assert_equivalent_stats(&actual, &expected);
        assert!(actual.may_contain("data", 0, &path(&["k129"])));
        assert!(actual.may_contain("data", 1, &[JsonPathSegment::Array]));
    }

    #[test]
    fn test_missing_or_invalid_shape_falls_back_and_schema_is_normalized() {
        let batch = one_column(&[
            Some(r#"{"x":1}"#),
            Some(r#"{"a":{"b":2}}"#),
            Some(r#"{"c":3}"#),
            Some(r#"{"d":4}"#),
            Some(r#"{"e":5}"#),
            None,
        ]);
        let marked = with_shapes(
            &batch,
            vec![Some(0), Some(1), None, Some(2), Some(3), Some(4)],
            vec![
                Some(&[2, 1, 0, 0]),
                Some(&[2, 1, 0, 2]),
                None,
                Some(&[2, 1, 9, 0]),
                Some(&[255]),
            ],
        );
        let mut actual = PathStatsBuilder::new(4);
        actual.update(&batch.slice(0, 1));
        actual.update(&marked.slice(1, 4));
        actual.update(&batch.slice(5, 1));
        assert_eq!(actual.shape_visits, 2);
        assert_eq!(actual.variant_visits, 5);
        let mut expected = PathStatsBuilder::new(4);
        expected.update(&batch);
        assert_equivalent_stats(&recorded_stats(actual), &recorded_stats(expected));

        let mut actual = PathStatsBuilder::new(4);
        actual.update(&marked.slice(0, 1));
        actual.update(&batch.slice(1, 5));
        let mut expected = PathStatsBuilder::new(4);
        expected.update(&batch);
        assert_equivalent_stats(&recorded_stats(actual), &recorded_stats(expected));

        let invalid_shape = [2, 1, 0, 2];
        let long = [0x80; 16];
        let (metadata, _) = variant_parts(r#"{"k":1}"#);
        let dict = VariantMetadata::new(&metadata);
        let mut max_id = vec![2, 1];
        let mut id = usize::MAX;
        while id >= 0x80 {
            max_id.push((id as u8 & 0x7f) | 0x80);
            id >>= 7;
        }
        max_id.extend_from_slice(&[id as u8, 0]);
        assert!(shape_paths(&dict, &max_id).is_none());
        for shape in [
            &invalid_shape[..],
            &[0, 0],
            &[2, 0],
            &[3, 0],
            &[2, 1, 1, 0],
            &[3, 0x80],
            &long,
            &[],
        ] {
            assert!(shape_paths(&dict, shape).is_none(), "{shape:?}");
        }
    }

    #[test]
    fn test_shape_normalization_does_not_mask_physical_schema_changes() {
        let batch = one_column(&[Some(r#"{"a":1}"#)]);
        let marked = with_shapes(&batch, vec![Some(0)], vec![Some(&[2, 1, 0, 0])]);
        let changed = json2_batch(&[("other", &[Some(r#"{"b":1}"#)])]);
        let mut builder = PathStatsBuilder::new(2);
        builder.update(&marked);
        builder.update(&changed);
        assert!(builder.finish().is_none());
    }

    #[test]
    fn test_shape_deduplication_is_per_column() {
        let batch = json2_batch(&[
            ("one", &[Some(r#"{"a":1}"#), Some(r#"{"a":2}"#)]),
            ("two", &[Some(r#"{"a":3}"#), Some(r#"{"a":4}"#)]),
        ]);
        let mut arrays = Vec::new();
        let mut fields = Vec::new();
        for index in 0..2 {
            let shape = DictionaryArray::<UInt32Type>::try_new(
                UInt32Array::from(vec![Some(0), Some(0)]),
                Arc::new(BinaryArray::from(vec![Some(&[2, 1, 0, 0][..])])),
            )
            .unwrap();
            let root = batch
                .column(index)
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap();
            let root = with_remainder_shape(root, Arc::new(shape));
            fields.push(
                batch
                    .schema_ref()
                    .field(index)
                    .clone()
                    .with_data_type(root.data_type().clone()),
            );
            arrays.push(Arc::new(root) as ArrayRef);
        }
        let marked = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap();
        let mut actual = PathStatsBuilder::new(2);
        actual.update(&marked);
        assert_eq!(actual.shape_visits, 2);
        assert_eq!(actual.variant_visits, 0);
        let mut expected = PathStatsBuilder::new(2);
        expected.update(&batch);
        let (actual, expected) = (recorded_stats(actual), recorded_stats(expected));
        for column in ["one", "two"] {
            for segments in [&["a"][..], &["missing"][..]] {
                assert_eq!(
                    actual.may_contain(column, 0, &path(segments)),
                    expected.may_contain(column, 0, &path(segments))
                );
            }
            assert!(actual.may_contain(column, 0, &path(&["a"])));
            assert!(!actual.may_contain(column, 0, &path(&["missing"])));
        }
    }

    #[test]
    fn test_shape_preserves_null_and_opaque_variant_parts() {
        let (metadata, value) = variant_parts(r#"{"a":1}"#);
        let parts: &[VariantParts<'_>] = &[
            (Some(&metadata), Some(&value)),
            (None, Some(&value)),
            (Some(&metadata), None),
            (None, None),
            (Some(&metadata), Some(&[])),
            (Some(&[]), Some(&value)),
            (Some(&metadata), Some(&value)),
        ];
        let (field, data) = raw_variant_column("data", parts);
        let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![data]).unwrap();
        let marked = with_shapes(
            &batch,
            vec![
                Some(0),
                Some(1),
                Some(1),
                Some(1),
                Some(1),
                Some(1),
                Some(0),
            ],
            vec![Some(&[2, 1, 0, 0]), Some(&[255])],
        );
        let mut actual = PathStatsBuilder::new(2);
        actual.update(&marked);
        assert_eq!(actual.shape_visits, 2);
        assert_eq!(actual.variant_visits, 0);
        let mut expected = PathStatsBuilder::new(2);
        expected.update(&batch);
        let (actual, expected) = (recorded_stats(actual), recorded_stats(expected));
        assert_equivalent_stats(&actual, &expected);
        assert!(!actual.groups[0].is_opaque(actual.roots["data"]));
        assert!(!actual.groups[1].is_opaque(actual.roots["data"]));
        assert!(actual.groups[2].is_opaque(actual.roots["data"]));
        assert!(!actual.groups[3].is_opaque(actual.roots["data"]));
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
        let parts: &[VariantParts<'_>] = &[
            (Some(metadata.as_slice()), Some(b"")),
            (Some(metadata.as_slice()), Some(value.as_slice())),
        ];
        let (field, array) = raw_variant_column("data", parts);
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
        let batch = shredded_variant_batch();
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
        let decoded = PathStats::from_metadata(&metadata).expect("wide stats");
        assert!(decoded.may_contain("data", 0, &path(&["k0"])));
        assert!(decoded.may_contain("data", 0, &path(&["k0", "v"])));
        assert!(decoded.may_contain("data", 0, &path(&["k255", "v"])));
        assert!(!decoded.may_contain("data", 0, &path(&["k256"])));
        assert!(!decoded.may_contain("data", 0, &path(&["k0", "missing"])));

        let long = "k".repeat(1024);
        let long_json = format!(r#"{{"p": {{"{long}": 1, "k": 1}}, "short": 2}}"#);
        let batch = one_column(&[Some(long_json.as_str())]);
        let metadata = footer(&[batch], 1);
        let (_, stats) = path_stats_json(&metadata);
        assert_eq!(
            stats,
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
            })
        );
        let decoded = PathStats::from_metadata(&metadata).expect("long stats");
        assert!(decoded.may_contain("data", 0, &path(&["p"])));
        assert!(decoded.may_contain("data", 0, &path(&["p", long.as_str()])));
        assert!(decoded.may_contain("data", 0, &path(&["p", "k"])));
        assert!(!decoded.may_contain("data", 0, &path(&["p", "missing"])));
        assert!(decoded.may_contain("data", 0, &path(&["short"])));
        assert!(!decoded.may_contain("data", 0, &path(&["missing"])));

        let log600 = format!(r#"{{"msg": "{}", "level": "info"}}"#, "l".repeat(600));
        let log4k = format!(r#"{{"msg": "{}", "level": "warn"}}"#, "l".repeat(4096));
        let log70k = format!(r#"{{"msg": "{}", "level": "error"}}"#, "l".repeat(70_000));
        let batch = one_column(&[
            Some(r#"{"id": 1}"#),
            Some(log600.as_str()),
            Some(log4k.as_str()),
            Some(log70k.as_str()),
        ]);
        let metadata = footer(&[batch], 4);
        let (_, stats) = path_stats_json(&metadata);
        assert_eq!(
            stats,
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
            })
        );
        let decoded = PathStats::from_metadata(&metadata).expect("long value stats");
        assert!(decoded.may_contain("data", 0, &path(&["id"])));
        assert!(decoded.may_contain("data", 0, &path(&["msg"])));
        assert!(decoded.may_contain("data", 0, &path(&["level"])));
        assert!(!decoded.may_contain("data", 0, &path(&["missing"])));
        assert!(!decoded.may_contain("data", 0, &path(&["msg", "missing"])));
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
        let decoded = PathStats::from_metadata(&metadata).expect("many keys stats");
        assert!(decoded.may_contain("data", 0, &path(&["key_0000"])));
        assert!(decoded.may_contain("data", 0, &path(&["key_0000", "subfield_a"])));
        assert!(decoded.may_contain("data", 0, &path(&["key_1999", "subfield_c"])));
        assert!(!decoded.may_contain("data", 0, &path(&["key_0000", "missing"])));
        assert!(!decoded.may_contain("data", 0, &path(&["key_2000"])));
        assert!(!decoded.may_contain("data", 0, &path(&["missing"])));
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

    #[test]
    fn test_stats_prune_paths_by_row_group() {
        let batch = one_column(&[
            Some(r#"{"a": {"b": 1}}"#),
            Some(r#"{"a": {"b": 2}}"#),
            Some(r#"{"c": 3}"#),
            Some(r#"{"c": {"d": 4}}"#),
        ]);
        let stats = stats_of(&[batch], 2);

        assert!(stats.may_contain("data", 0, &path(&["a"])));
        assert!(stats.may_contain("data", 0, &path(&["a", "b"])));
        assert!(!stats.may_contain("data", 0, &path(&["a", "c"])));
        assert!(!stats.may_contain("data", 0, &path(&["c"])));
        assert!(stats.may_contain("data", 1, &path(&["c"])));
        assert!(stats.may_contain("data", 1, &path(&["c", "d"])));
        assert!(!stats.may_contain("data", 1, &path(&["a"])));

        // An unknown column or row group cannot be pruned.
        assert!(stats.may_contain("other", 0, &path(&["a"])));
        assert!(stats.may_contain("data", 2, &path(&["a"])));
    }

    #[test]
    fn test_row_groups_include_the_final_partial_group() {
        let batch = one_column(&[
            Some(r#"{"a": 1}"#),
            Some(r#"{"b": 1}"#),
            Some(r#"{"c": 1}"#),
            Some(r#"{"d": 1}"#),
            Some(r#"{"e": 1}"#),
        ]);
        let metadata = footer(&[batch], 2);
        assert_eq!(3, metadata.num_row_groups());

        let stats = PathStats::from_metadata(&metadata).expect("statistics");
        assert!(stats.may_contain("data", 2, &path(&["e"])));
        assert!(!stats.may_contain("data", 2, &path(&["d"])));
        assert!(!stats.may_contain("data", 0, &path(&["c"])));
    }

    #[test]
    fn test_final_short_row_group_across_batches() {
        let batches = [
            one_column(&[Some(r#"{"a": 1}"#), Some(r#"{"b": 1}"#)]),
            one_column(&[Some(r#"{"c": 1}"#), Some(r#"{"d": 1}"#)]),
            one_column(&[Some(r#"{"e": 1}"#)]),
        ];
        let stats = stats_of(&batches, 4);

        assert!(stats.may_contain("data", 0, &path(&["a"])));
        assert!(stats.may_contain("data", 0, &path(&["d"])));
        assert!(!stats.may_contain("data", 0, &path(&["e"])));
        assert!(stats.may_contain("data", 1, &path(&["e"])));
        assert!(!stats.may_contain("data", 1, &path(&["a"])));
    }

    #[test]
    fn test_batches_spanning_row_groups() {
        let batches = [
            one_column(&[Some(r#"{"a": 1}"#), Some(r#"{"b": 1}"#)]),
            one_column(&[Some(r#"{"c": 1}"#), Some(r#"{"d": 1}"#)]),
            one_column(&[Some(r#"{"e": 1}"#), Some(r#"{"f": 1}"#)]),
        ];
        let stats = stats_of(&batches, 3);

        assert!(stats.may_contain("data", 0, &path(&["a"])));
        assert!(stats.may_contain("data", 0, &path(&["c"])));
        assert!(!stats.may_contain("data", 0, &path(&["d"])));
        assert!(stats.may_contain("data", 1, &path(&["d"])));
        assert!(stats.may_contain("data", 1, &path(&["f"])));
        assert!(!stats.may_contain("data", 1, &path(&["c"])));
    }

    #[test]
    fn test_single_row_group_covers_every_batch() {
        let batches = [
            one_column(&[Some(r#"{"a": 1}"#), Some(r#"{"b": 1}"#)]),
            one_column(&[Some(r#"{"c": 1}"#)]),
        ];
        let stats = stats_of(&batches, usize::MAX);

        assert!(stats.may_contain("data", 0, &path(&["a"])));
        assert!(stats.may_contain("data", 0, &path(&["c"])));
        assert!(!stats.may_contain("data", 0, &path(&["d"])));
        assert!(stats.may_contain("data", 1, &path(&["a"])));
    }

    #[test]
    fn test_misaligned_row_group_size_is_rejected() {
        let batch = one_column(&[
            Some(r#"{"a": 1}"#),
            Some(r#"{"b": 1}"#),
            Some(r#"{"c": 1}"#),
            Some(r#"{"d": 1}"#),
        ]);
        // Two recorded groups of three and one rows, but the file holds one row group.
        let recorded = build_stats(std::slice::from_ref(&batch), 3);
        let metadata = footer_with(&[batch], 4, recorded.into_iter().collect());
        assert!(PathStats::from_metadata(&metadata).is_none());

        // The same group count with different rows is rejected as well.
        let batch = one_column(&[
            Some(r#"{"a": 1}"#),
            Some(r#"{"b": 1}"#),
            Some(r#"{"c": 1}"#),
            Some(r#"{"d": 1}"#),
            Some(r#"{"e": 1}"#),
            Some(r#"{"f": 1}"#),
            Some(r#"{"g": 1}"#),
            Some(r#"{"h": 1}"#),
        ]);
        let recorded = build_stats(std::slice::from_ref(&batch), 4);
        let metadata = footer_with(&[batch], 5, recorded.into_iter().collect());
        assert_eq!(2, metadata.num_row_groups());
        assert!(PathStats::from_metadata(&metadata).is_none());
    }

    #[test]
    fn test_dotted_and_nested_segments_are_distinct() {
        let batch = one_column(&[Some(r#"{"a.b": 1}"#), Some(r#"{"x": 1}"#)]);
        let stats = stats_of(&[batch], 2);

        assert!(stats.may_contain("data", 0, &path(&["a.b"])));
        assert!(!stats.may_contain("data", 0, &path(&["a", "b"])));
        assert!(!stats.may_contain("data", 0, &path(&["a"])));

        let batch = one_column(&[Some(r#"{"a": {"b": 1}}"#), Some(r#"{"x": 1}"#)]);
        let stats = stats_of(&[batch], 2);

        assert!(stats.may_contain("data", 0, &path(&["a", "b"])));
        assert!(!stats.may_contain("data", 0, &path(&["a.b"])));
    }

    #[test]
    fn test_root_columns_are_independent() {
        let batch = json2_batch(&[
            ("j1", &[Some(r#"{"a": 1}"#), Some(r#"{"a": 2}"#)]),
            ("j2", &[Some(r#"{"b": 1}"#), Some(r#"{"b": 2}"#)]),
        ]);
        let stats = stats_of(&[batch], 2);

        assert!(stats.may_contain("j1", 0, &path(&["a"])));
        assert!(!stats.may_contain("j1", 0, &path(&["b"])));
        assert!(stats.may_contain("j2", 0, &path(&["b"])));
        assert!(!stats.may_contain("j2", 0, &path(&["a"])));
    }

    #[test]
    fn test_only_layout_v2_columns_are_described() {
        let (legacy_field, legacy) = legacy_column("legacy", 2);
        let (field, array) = json2_column("data", &[Some(r#"{"a": 1}"#), None]);
        let mixed = RecordBatch::try_new(
            Arc::new(Schema::new(vec![legacy_field, field])),
            vec![legacy, array],
        )
        .unwrap();
        let stats = stats_of(&[mixed], 2);

        assert!(stats.may_contain("data", 0, &path(&["a"])));
        // The legacy column is not described at all.
        assert!(stats.may_contain("legacy", 0, &path(&["a"])));
    }

    #[test]
    fn test_null_remainders_record_no_paths() {
        let batch = one_column(&[None, None]);
        let stats = stats_of(&[batch], 2);

        assert!(!stats.may_contain("data", 0, &path(&["a"])));
        assert!(stats.may_contain("data", 0, &path(&[])));
    }

    #[test]
    fn test_scalar_and_null_values_close_their_path() {
        let batch = one_column(&[Some(r#"{"a": 1, "b": null}"#), Some(r#"{"x": 1}"#)]);
        let stats = stats_of(&[batch], 2);

        assert!(stats.may_contain("data", 0, &path(&["a"])));
        assert!(stats.may_contain("data", 0, &path(&["b"])));
        assert!(!stats.may_contain("data", 0, &path(&["a", "nested"])));
        assert!(!stats.may_contain("data", 0, &path(&["b", "nested"])));
    }

    #[test]
    fn test_array_path_matrix_keeps_row_group_pruning_precise() {
        let key = |name: &str| JsonPathSegment::Key(name.to_string());
        let check = |stats: &PathStats, group: usize, path: &[JsonPathSegment], expected: bool| {
            assert_eq!(expected, stats.may_contain("data", group, path), "{path:?}");
        };

        // Scalar elements record no object keys, while literal keys stay object keys.
        let stats = stats_of(
            &[one_column(&[
                Some(r#"{"items": [1, 2]}"#),
                Some(r#"{"x": 1}"#),
            ])],
            2,
        );
        check(&stats, 0, &[key("items")], true);
        check(&stats, 0, &[key("items"), JsonPathSegment::Array], true);
        check(&stats, 0, &[key("items"), key("0")], false);
        check(&stats, 0, &[key("items"), key("name")], false);
        check(&stats, 0, &[key("missing")], false);

        // Element keys, nested markers, empty arrays and literal selector-like keys.
        let stats = stats_of(
            &[one_column(&[
                Some(r#"{"events": [{"other": 1}, {"name": 7}]}"#),
                Some(r#"{"events": [[{"name": 7}]]}"#),
                Some(r#"{"events": []}"#),
                Some(r#"{"events": {"0": {"name": 7}, "[*]": {"name": 7}, "": {"name": 7}}}"#),
            ])],
            1,
        );
        let events_name = [key("events"), JsonPathSegment::Array, key("name")];
        let events_array = [key("events"), JsonPathSegment::Array];
        check(&stats, 0, &events_name, true);
        check(
            &stats,
            0,
            &[key("events"), JsonPathSegment::Array, key("other")],
            true,
        );
        check(
            &stats,
            0,
            &[key("events"), JsonPathSegment::Array, key("missing")],
            false,
        );
        // An object path does not descend through an array marker.
        check(&stats, 0, &[key("events"), key("name")], false);
        check(
            &stats,
            1,
            &[
                key("events"),
                JsonPathSegment::Array,
                JsonPathSegment::Array,
                key("name"),
            ],
            true,
        );
        check(
            &stats,
            1,
            &[
                key("events"),
                JsonPathSegment::Array,
                JsonPathSegment::Array,
                key("missing"),
            ],
            false,
        );
        check(&stats, 2, &[key("events")], true);
        check(&stats, 2, &events_array, false);
        check(&stats, 2, &events_name, false);
        for name in ["0", "[*]", ""] {
            check(&stats, 3, &[key("events"), key(name), key("name")], true);
        }
        check(&stats, 3, &[key("events"), key("name")], false);
        check(&stats, 3, &events_name, false);

        // A long scalar array mixed with ordinary rows keeps siblings and the next group precise.
        let elements = (0..512)
            .map(|index| index.to_string())
            .collect::<Vec<_>>()
            .join(",");
        let row = format!(r#"{{"items": [{elements}], "z": 1}}"#);
        let stats = stats_of(
            &[one_column(&[
                Some(row.as_str()),
                Some(r#"{"id": 1}"#),
                Some(r#"{"nested": {"b": 1}}"#),
            ])],
            2,
        );
        check(&stats, 0, &[key("items")], true);
        check(&stats, 0, &[key("items"), key("x")], false);
        check(&stats, 0, &[key("z")], true);
        check(&stats, 0, &[key("z"), key("nested")], false);
        check(&stats, 0, &[key("missing")], false);
        check(&stats, 0, &[key("id")], true);
        check(&stats, 1, &[key("nested"), key("b")], true);
        check(&stats, 1, &[key("items")], false);
        check(&stats, 1, &[key("missing")], false);
    }

    #[test]
    fn test_opaque_child_keeps_sibling_pruning() {
        let batch = one_column(&[Some(r#"{"items": [{"x": 1}], "z": 1}"#)]);
        let stats = stats_of(&[batch], 1);

        assert!(stats.may_contain("data", 0, &path(&["items"])));
        assert!(!stats.may_contain("data", 0, &path(&["items", "x"])));
        assert!(stats.may_contain(
            "data",
            0,
            &[
                JsonPathSegment::Key("items".to_string()),
                JsonPathSegment::Array,
                JsonPathSegment::Key("x".to_string())
            ]
        ));
        assert!(stats.may_contain("data", 0, &path(&["z"])));
        assert!(!stats.may_contain("data", 0, &path(&["z", "nested"])));
        assert!(!stats.may_contain("data", 0, &path(&["missing"])));
    }

    #[test]
    fn test_opaque_root_stops_the_batch() {
        let (metadata, value) = variant_parts(r#"{"a": 1}"#);

        // Row 0 cannot be decoded and makes the root of the first row group opaque, so its later
        // rows are skipped.
        let first: &[VariantParts<'_>] = &[
            (Some(metadata.as_slice()), Some(b"")),
            (Some(metadata.as_slice()), Some(value.as_slice())),
            (Some(metadata.as_slice()), Some(value.as_slice())),
        ];
        let (field, array) = raw_variant_column("data", first);
        let first = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![array]).unwrap();
        let (field, array) = raw_variant_column(
            "data",
            &[
                (Some(metadata.as_slice()), Some(value.as_slice())),
                (Some(metadata.as_slice()), Some(value.as_slice())),
            ],
        );
        let second = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![array]).unwrap();
        let stats = PathStats::decode(&footer_value(&[first, second], 3)).expect("decode");

        // The skipped rows of the first group are unknown, not absent.
        assert!(stats.may_contain("data", 0, &path(&["a"])));
        assert!(stats.may_contain("data", 0, &path(&["missing"])));
        // The next row group is unaffected by the skip.
        assert!(stats.may_contain("data", 1, &path(&["a"])));
        assert!(!stats.may_contain("data", 1, &path(&["missing"])));
    }

    #[test]
    fn test_null_variant_parts_record_no_paths() {
        let parts: &[VariantParts<'_>] = &[(None, None), (None, None)];
        let (field, array) = raw_variant_column("data", parts);
        let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![array]).unwrap();
        let stats = PathStats::decode(&footer_value(&[batch], 2)).expect("decode");

        assert!(!stats.may_contain("data", 0, &path(&["a"])));
        assert!(stats.may_contain("data", 0, &path(&[])));
    }

    #[test]
    fn test_bad_variant_parts_are_opaque_per_group() {
        let (metadata, value) = variant_parts(r#"{"a": 1}"#);
        // One row group per row, so each kind of corruption can be asserted on its own.
        let parts: &[VariantParts<'_>] = &[
            // A value part that cannot be decoded.
            (Some(b"\x01\x00\x00"), Some(b"")),
            // A valid row between the two undecodable ones.
            (Some(metadata.as_slice()), Some(value.as_slice())),
            // A metadata part that cannot be decoded.
            (Some(b""), Some(b"\x09A")),
        ];
        let (field, array) = raw_variant_column("data", parts);
        let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![array]).unwrap();
        let stats = PathStats::decode(&footer_value(&[batch], 1)).expect("decode");

        // The bad value hides every path below the column of its own row group.
        assert!(stats.may_contain("data", 0, &path(&["a"])));
        assert!(stats.may_contain("data", 0, &path(&["missing"])));
        // The valid row group keeps its exact description.
        assert!(stats.may_contain("data", 1, &path(&["a"])));
        assert!(!stats.may_contain("data", 1, &path(&["missing"])));
        // The bad metadata hides every path below the column of its own row group.
        assert!(stats.may_contain("data", 2, &path(&["a"])));
        assert!(stats.may_contain("data", 2, &path(&["missing"])));
    }

    #[test]
    fn test_shredded_variant_layout_is_opaque() {
        let batch = shredded_variant_batch();
        let stats = PathStats::decode(&footer_value(&[batch], 1)).expect("decode");

        assert!(stats.may_contain("data", 0, &path(&["a"])));
        assert!(stats.may_contain("data", 0, &path(&["missing"])));
    }

    #[test]
    fn test_empty_object_key_round_trip() {
        let sorted = r#"{"": {"a": 1}, "b": 2}"#;
        let unsorted = r#"{"": {"x": 1}, "a": 1}"#;

        // One row per row group, so each shape is judged on its own group.
        let batch = one_column(&[Some(sorted), Some(unsorted), Some(r#"{"c": 1}"#)]);
        let stats = stats_of(&[batch], 1);

        // Group 0, the sorted dictionary: every path is decided exactly.
        assert!(stats.may_contain("data", 0, &path(&[""])));
        assert!(stats.may_contain("data", 0, &path(&["", "a"])));
        assert!(stats.may_contain("data", 0, &path(&["b"])));
        assert!(!stats.may_contain("data", 0, &path(&["", "y"])));
        assert!(!stats.may_contain("data", 0, &path(&["missing"])));

        // Group 1, the unsorted dictionary: its paths are described exactly.
        assert!(stats.may_contain("data", 1, &path(&[""])));
        assert!(stats.may_contain("data", 1, &path(&["", "x"])));
        assert!(stats.may_contain("data", 1, &path(&["a"])));
        assert!(!stats.may_contain("data", 1, &path(&["", "y"])));
        assert!(!stats.may_contain("data", 1, &path(&["missing"])));

        // Group 2, an ordinary row: still prunable and not polluted by its neighbours.
        assert!(stats.may_contain("data", 2, &path(&["c"])));
        assert!(!stats.may_contain("data", 2, &path(&[""])));
        assert!(!stats.may_contain("data", 2, &path(&["x"])));
        assert!(!stats.may_contain("data", 2, &path(&["missing"])));
    }

    #[test]
    fn test_legacy_opaque_array_payload_stays_possible() {
        let body = r#"{"version":1,"nodes":[{"parent":null,"segment":""},{"parent":0,"segment":"data"},{"parent":1,"segment":"events"}],"roots":[1],"groups":[{"rows":1,"nodes":[1,2],"opaque":[2]}]}"#;
        let stats = PathStats::decode(&with_checksum(body)).expect("legacy decode");

        assert!(stats.may_contain(
            "data",
            0,
            &[
                JsonPathSegment::Key("events".to_string()),
                JsonPathSegment::Array,
                JsonPathSegment::Key("name".to_string())
            ]
        ));
        assert!(stats.may_contain("data", 0, &path(&["events", "name"])));
        assert!(!stats.may_contain("data", 0, &path(&["missing"])));
    }

    #[test]
    fn test_array_marker_payload_is_structured() {
        let batch = one_column(&[Some(r#"{"a": [{"b": 1}]}"#)]);
        let payload = payload_of(&[batch], 1);
        let nodes = payload["nodes"].as_array().expect("nodes");
        let marker = nodes
            .iter()
            .position(|node| node["array"].as_bool() == Some(true))
            .expect("array marker");
        let stats = PathStats::decode(&with_checksum(&payload.to_string())).expect("decode");
        let array_b = [
            JsonPathSegment::Key("a".to_string()),
            JsonPathSegment::Array,
            JsonPathSegment::Key("b".to_string()),
        ];
        assert!(stats.may_contain("data", 0, &array_b));
        assert!(!stats.may_contain(
            "data",
            0,
            &[
                JsonPathSegment::Key("a".to_string()),
                JsonPathSegment::Array,
                JsonPathSegment::Key("missing".to_string())
            ]
        ));

        let mutated = |change: &dyn Fn(&mut serde_json::Value)| {
            let mut value = payload.clone();
            change(&mut value);
            PathStats::decode(&with_checksum(&value.to_string()))
        };
        assert!(mutated(&|value| value["nodes"][marker]["segment"] = json!("a")).is_none());
        assert!(mutated(&|value| value["nodes"][marker]["parent"] = json!(ROOT)).is_none());
        assert!(mutated(&|value| value["version"] = json!(LEGACY_FORMAT_VERSION)).is_none());
    }

    #[test]
    fn test_sliced_batch() {
        let batch = one_column(&[
            Some(r#"{"a": 1}"#),
            Some(r#"{"b": 1}"#),
            None,
            Some(r#"{"c": 1}"#),
        ]);
        let stats = stats_of(&[batch.slice(1, 2)], 2);

        assert!(stats.may_contain("data", 0, &path(&["b"])));
        assert!(!stats.may_contain("data", 0, &path(&["a"])));
        assert!(!stats.may_contain("data", 0, &path(&["c"])));
    }

    #[test]
    fn test_duplicate_footer_entry_is_rejected() {
        let batch = one_column(&[Some(r#"{"a": 1}"#), Some(r#"{"a": 2}"#)]);
        let first = build_stats(std::slice::from_ref(&batch), 2).expect("statistics");
        let second = build_stats(std::slice::from_ref(&batch), 2).expect("statistics");
        let metadata = footer_with(&[batch], 2, vec![first, second]);
        let entries = metadata
            .file_metadata()
            .key_value_metadata()
            .expect("footer entries")
            .iter()
            .filter(|kv| kv.key == JSON2_REMAINDER_PATHS_KEY)
            .count();
        assert_eq!(2, entries);

        // Neither of the two entries can be attributed to the file.
        assert!(PathStats::from_metadata(&metadata).is_none());
    }

    #[test]
    fn test_checksum_rejects_well_formed_changes() {
        let batch = one_column(&[Some(r#"{"a": {"b": 1}}"#), Some(r#"{"c": 1}"#)]);
        let value = footer_value(&[batch], 2);
        assert!(PathStats::decode(&value).is_some());

        // Both replacements keep the payload well formed, so only the checksum can reject them.
        assert!(PathStats::decode(&value.replacen("\"data\"", "\"datb\"", 1)).is_none());
        assert!(PathStats::decode(&value.replacen("\"c\"", "\"d\"", 1)).is_none());
        assert!(PathStats::decode(&value[..value.len() - 1]).is_none());
        assert!(PathStats::decode(&value[..CHECKSUM_CHARS - 1]).is_none());
        assert!(PathStats::decode("").is_none());

        // A payload that is not well formed fails even with a matching checksum.
        let body = value.get(CHECKSUM_CHARS..).unwrap().to_string();
        assert!(PathStats::decode(&with_checksum(&body[..body.len() / 2])).is_none());
        assert!(PathStats::decode(&with_checksum("{}")).is_none());
    }

    #[test]
    fn test_decoded_payload_rejects_inconsistent_contents() {
        let batch = one_column(&[Some(r#"{"a": {"b": 1}}"#), Some(r#"{"c": 1}"#)]);
        let payload = payload_of(&[batch], 2);
        let mutate = |change: &dyn Fn(&mut serde_json::Value)| {
            let mut value = payload.clone();
            change(&mut value);
            PathStats::decode(&with_checksum(&value.to_string()))
        };

        // A different version and an unknown field are rejected.
        assert!(mutate(&|value| value["version"] = json!(FORMAT_VERSION + 1)).is_none());
        assert!(mutate(&|value| value["extra"] = json!(1)).is_none());
        // A parent that does not precede its child would allow a cycle.
        assert!(mutate(&|value| value["nodes"][1]["parent"] = json!(3)).is_none());
        // The synthetic root must not have a parent or a segment.
        assert!(mutate(&|value| value["nodes"][0]["parent"] = json!(0)).is_none());
        assert!(mutate(&|value| value["nodes"][0]["segment"] = json!("data")).is_none());
        // An empty trie, an empty segment and duplicate siblings are rejected.
        assert!(mutate(&|value| value["nodes"] = json!([])).is_none());
        assert!(mutate(&|value| value["nodes"][1]["segment"] = json!("")).is_none());
        assert!(
            mutate(&|value| value["nodes"]
                .as_array_mut()
                .unwrap()
                .push(json!({"parent": 0, "segment": "data"})))
            .is_none()
        );
        // A root must name a column-level node, once.
        assert!(mutate(&|value| value["roots"][0] = json!(ROOT)).is_none());
        assert!(mutate(&|value| value["roots"][0] = json!(999)).is_none());
        assert!(mutate(&|value| value["roots"][0] = json!(2)).is_none());
        assert!(
            mutate(&|value| {
                let root = value["roots"][0].clone();
                value["roots"].as_array_mut().unwrap().push(root);
            })
            .is_none()
        );
        // A column-level node without a root is rejected.
        assert!(
            mutate(&|value| value["nodes"]
                .as_array_mut()
                .unwrap()
                .push(json!({"parent": 0, "segment": "orphan"})))
            .is_none()
        );
        // A row group must contain every root column and the ancestors of every member.
        assert!(mutate(&|value| value["groups"][0]["nodes"] = json!([])).is_none());
        assert!(mutate(&|value| value["groups"][0]["nodes"] = json!([2, 3])).is_none());
        assert!(mutate(&|value| value["groups"][0]["nodes"] = json!([1, 3])).is_none());
        // Row group node ids must be sorted, in range and include the opaque ones.
        assert!(mutate(&|value| value["groups"][0]["nodes"] = json!([1, 1])).is_none());
        assert!(mutate(&|value| value["groups"][0]["nodes"] = json!([999])).is_none());
        assert!(mutate(&|value| value["groups"][0]["opaque"] = json!([999])).is_none());
        assert!(mutate(&|value| value["groups"][0]["opaque"] = json!([ROOT])).is_none());
    }

    /// Returns the decoded entry of a carry over `sources`, which hold `rows` rows together.
    fn carried(sources: Vec<PathStats>, rows: usize) -> PathStats {
        let entry = PathStatsCarry::new(sources, rows)
            .into_entry(rows)
            .expect("merged entry");
        PathStats::decode(entry.value.as_deref().expect("payload")).expect("decoded entry")
    }

    #[test]
    fn test_carry_unions_complete_sources_into_one_row_group() {
        // Two files of one column: their rows are disjoint in the paths they hold.
        let first = stats_of(
            &[one_column(&[Some(r#"{"a":1}"#), Some(r#"{"a":{"b":2}}"#)])],
            4,
        );
        let second = stats_of(&[one_column(&[Some(r#"{"c":1}"#)])], 4);
        let merged = carried(vec![first, second], 3);

        assert_eq!(vec!["data"], merged.described_columns());
        assert_eq!(1, merged.groups.len());
        assert_eq!(3, merged.groups[0].rows);
        let probes = [path(&["a"]), path(&["a", "b"]), path(&["c"]), path(&["d"])];
        let probes = probes.iter().map(Vec::as_slice).collect::<Vec<_>>();
        assert_eq!(
            vec![vec![vec![true, true, true, false]]],
            stats_answers(&merged, &probes)
        );
    }

    #[test]
    fn test_carry_answers_do_not_depend_on_source_order() {
        let first = || stats_of(&[one_column(&[Some(r#"{"a":1}"#), None])], 4);
        let second = || stats_of(&[one_column(&[Some(r#"{"b":1}"#)])], 4);
        let probes = [
            path(&["a"]),
            path(&["b"]),
            path(&["a", "b"]),
            path(&["missing"]),
        ];
        let probes = probes.iter().map(Vec::as_slice).collect::<Vec<_>>();

        let forward = carried(vec![first(), second()], 3);
        let backward = carried(vec![second(), first()], 3);
        assert_eq!(
            stats_answers(&forward, &probes),
            stats_answers(&backward, &probes),
            "the union of the sources does not depend on their order"
        );
    }

    #[test]
    fn test_carry_keeps_unknown_sources_unknown() {
        let described = stats_of(&[one_column(&[Some(r#"{"a":1}"#)])], 4);
        // A shredded remainder is not described, so every path below its root stays possible.
        let unknown = stats_of(&[shredded_variant_batch()], 4);
        let merged = carried(vec![described, unknown], 2);

        assert!(merged.may_contain("data", 0, &path(&["a"])));
        assert!(merged.may_contain("data", 0, &path(&["missing"])));
    }

    #[test]
    fn test_carry_keeps_array_element_markers() {
        let source = stats_of(&[one_column(&[Some(r#"{"arr":[{"k":1}]}"#)])], 4);
        let merged = carried(vec![source], 1);

        let elements = |key: &str| {
            vec![
                JsonPathSegment::Key("arr".to_string()),
                JsonPathSegment::Array,
                JsonPathSegment::Key(key.to_string()),
            ]
        };
        assert!(merged.may_contain("data", 0, &elements("k")));
        assert!(!merged.may_contain("data", 0, &elements("missing")));
    }

    #[test]
    fn test_carry_rejects_rows_it_does_not_describe() {
        let source = stats_of(&[one_column(&[Some(r#"{"a":1}"#)])], 4);
        assert!(PathStatsCarry::new(vec![source], 1).into_entry(2).is_none());
    }

    #[test]
    fn test_carry_needs_room_in_one_row_group() {
        // Without a file size limit only a merge larger than the row group can be split.
        assert!(fits_one_row_group(8, 8, None));
        assert!(fits_one_row_group(7, 8, None));
        assert!(!fits_one_row_group(9, 8, None));
        // A merge that fills its row group makes the writer see bytes, so a positive limit may
        // end the file before the merge ends.
        assert!(fits_one_row_group(7, 8, Some(1)));
        assert!(!fits_one_row_group(8, 8, Some(1)));
        // A limit of zero trips on the first batch of any size.
        assert!(!fits_one_row_group(1, 8, Some(0)));
        assert!(!fits_one_row_group(0, 8, Some(0)));
    }

    #[test]
    fn test_stats_are_exact_only_without_legacy_or_unknown_paths() {
        let batches = [one_column(&[Some(r#"{"a":1}"#)])];
        assert!(stats_of(&batches, 4).is_exact());

        // A payload without element markers keeps every path below an array possible.
        let mut payload = payload_of(&batches, 4);
        payload["version"] = json!(1);
        let legacy = PathStats::decode(&with_checksum(&payload.to_string()))
            .expect("legacy statistics decode");
        assert!(!legacy.is_exact());

        // So does a node whose own values are unknown.
        assert!(!stats_of(&[shredded_variant_batch()], 4).is_exact());
    }

    #[test]
    fn test_carry_rejects_sources_describing_different_columns() {
        let one = stats_of(&[json2_batch(&[("data", &[Some(r#"{"a":1}"#)])])], 4);
        let two = stats_of(
            &[json2_batch(&[
                ("data", &[Some(r#"{"a":1}"#)]),
                ("other", &[Some(r#"{"b":1}"#)]),
            ])],
            4,
        );
        assert_eq!(vec!["data"], one.described_columns());
        assert_eq!(vec!["data", "other"], two.described_columns());
        assert!(
            PathStatsCarry::new(vec![one, two], 2)
                .into_entry(2)
                .is_none()
        );
    }
}

#[cfg(test)]
pub(crate) mod test_util {
    use std::sync::Arc;

    use common_query::json_get::JsonPathSegment;
    use datatypes::arrow::array::{ArrayRef, Int64Array, StructArray};
    use datatypes::arrow::datatypes::{DataType, Field, Fields, Schema};
    use datatypes::arrow::record_batch::RecordBatch;
    use datatypes::json::JsonSettings;
    use parquet::file::metadata::ParquetMetaData;
    use store_api::metadata::RegionMetadataRef;

    use super::{PathStats, PathStatsBuilder};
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

    /// Returns the statistics recorded in the footer of `metadata`.
    pub(crate) fn footer_stats(metadata: &ParquetMetaData) -> PathStats {
        PathStats::from_metadata(metadata).unwrap_or_else(|| {
            let entries = metadata
                .file_metadata()
                .key_value_metadata()
                .map(|entries| {
                    entries
                        .iter()
                        .map(|kv| (kv.key.clone(), kv.value.clone()))
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            panic!(
                "no path statistics: row groups {:?}, entries {:?}",
                metadata
                    .row_groups()
                    .iter()
                    .map(|group| group.num_rows())
                    .collect::<Vec<_>>(),
                entries
            )
        })
    }

    /// Returns the statistics of `bytes` rebuilt by recording its rows, as its writer did.
    pub(crate) fn replayed_stats(bytes: bytes::Bytes, row_group_rows: usize) -> PathStats {
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .expect("parquet reader")
            .build()
            .expect("row reader");
        let mut builder = PathStatsBuilder::new(row_group_rows);
        for batch in reader {
            builder.update(&batch.expect("row batch"));
        }
        let entry = builder.finish().expect("recorded statistics");
        PathStats::decode(entry.value.as_deref().expect("statistics value"))
            .expect("decoded statistics")
    }

    /// Returns what `stats` answers for `probes`, per described column and row group.
    ///
    /// Two descriptions of the same rows answer the same, whatever their node ids are.
    pub(crate) fn stats_answers(
        stats: &PathStats,
        probes: &[&[JsonPathSegment]],
    ) -> Vec<Vec<Vec<bool>>> {
        let columns = stats.described_columns();
        (0..stats.groups.len())
            .map(|group| {
                columns
                    .iter()
                    .map(|column| {
                        probes
                            .iter()
                            .map(|path| stats.may_contain(column, group, path))
                            .collect()
                    })
                    .collect()
            })
            .collect()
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
