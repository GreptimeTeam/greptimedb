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

//! In-memory file-level inverted directory of JSON2 remainder paths.
//!
//! A [`SstVersion`](crate::sst::version::SstVersion) owns one directory. The directory is shared
//! by snapshots of an unchanged file set and replaced by a fresh empty one when the file set or
//! metadata changes. Its first applicable query assigns a dense ordinal to every file in the
//! pinned version, and readers fill it from the footer statistics they already load. A file stays
//! unknown for a column until a reader observes usable statistics for that column identity, so
//! missing or unreadable statistics only cost pruning.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Mutex, MutexGuard, OnceLock};

use common_query::json_get::JsonPathSegment;
use datatypes::prelude::ConcreteDataType;
use parquet::schema::types::SchemaDescriptor;
use roaring::RoaringBitmap;
use store_api::metadata::{ColumnMetadata, RegionMetadata};
use store_api::storage::ColumnId;

use crate::sst::file::{FileHandle, Level, RegionFileId};
use crate::sst::parquet::json_path_stats::{JsonPathStep, PathEdge, PathStats, json_path_key};
use crate::sst::parquet::read_columns::json2_struct_can_continue;

/// Identity of a JSON2 column a query and a file must share before the directory decides it.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Json2ColumnIdentity {
    column_id: ColumnId,
    name: String,
    data_type: ConcreteDataType,
}

impl Json2ColumnIdentity {
    /// Returns the identity of `column` when it is a JSON2 column.
    pub(crate) fn new(column: &ColumnMetadata) -> Option<Self> {
        column.column_schema.data_type.is_json2().then(|| Self {
            column_id: column.column_id,
            name: column.column_schema.name.clone(),
            data_type: column.column_schema.data_type.clone(),
        })
    }
}

/// Physical file ordinal of one handle in a pinned version.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct JsonPathFileSlot {
    pub(crate) region_file_id: RegionFileId,
    pub(crate) level: Level,
}

struct DirectoryFiles {
    slots: Vec<FileHandle>,
    eligible: RoaringBitmap,
    by_key: HashMap<(Level, RegionFileId), u32>,
    all: RoaringBitmap,
}

/// Returns whether the last dense ordinal of `file_count` files fits in `u32`.
///
/// An empty file set has no ordinal to overflow, and `u32::MAX + 1` files end at `u32::MAX`.
fn last_ordinal_fits(file_count: usize) -> bool {
    file_count
        .checked_sub(1)
        .is_none_or(|last| u32::try_from(last).is_ok())
}

impl DirectoryFiles {
    fn new(files: Vec<FileHandle>) -> Option<Self> {
        if !last_ordinal_fits(files.len()) {
            return None;
        }
        let mut by_key = HashMap::with_capacity(files.len());
        let mut all = RoaringBitmap::new();
        let mut eligible = RoaringBitmap::new();
        for (ordinal, handle) in files.iter().enumerate() {
            let ordinal = ordinal as u32;
            if handle.meta_ref().json2_path_stats_trusted {
                eligible.insert(ordinal);
            }
            by_key.insert((handle.level(), handle.file_id()), ordinal);
            all.insert(ordinal);
        }
        Some(Self {
            slots: files,
            eligible,
            by_key,
            all,
        })
    }

    fn ordinal(&self, level: Level, file_id: RegionFileId) -> Option<u32> {
        self.by_key.get(&(level, file_id)).copied()
    }

    fn slot(&self, ordinal: u32) -> Option<JsonPathFileSlot> {
        self.slots
            .get(ordinal as usize)
            .map(|handle| JsonPathFileSlot {
                region_file_id: handle.file_id(),
                level: handle.level(),
            })
    }
}

/// Index of the column root prefix in [`ColumnPostings::nodes`].
const ROOT_PREFIX: usize = 0;

/// Postings of one path prefix of a learned column.
#[derive(Default)]
struct PostingNode {
    /// Prefixes one step below this one, keyed by that step.
    children: HashMap<JsonPathStep, usize>,
    /// Files whose learned paths include this prefix.
    exact: RoaringBitmap,
    /// Files whose learned paths below this prefix are not completely described.
    prefix: RoaringBitmap,
}

/// File-level inverted path postings of one JSON2 column identity.
///
/// Every prefix is one node of a flat vector and names its children by index, so learning adds
/// one node per prefix and dropping a column never recurses through a nested trie.
struct ColumnPostings {
    /// Prefix nodes; the column root is [`ROOT_PREFIX`] and a child always has a larger index.
    nodes: Vec<PostingNode>,
    /// Covered ordinals are always eligible in the pinned file set.
    covered: RoaringBitmap,
}

impl Default for ColumnPostings {
    fn default() -> Self {
        Self {
            nodes: vec![PostingNode::default()],
            covered: RoaringBitmap::new(),
        }
    }
}

impl ColumnPostings {
    /// Returns the prefix of `step` below `parent`, creating it on demand.
    fn child(&mut self, parent: usize, step: &JsonPathStep) -> usize {
        if let Some(child) = self.nodes[parent].children.get(step) {
            return *child;
        }
        let child = self.nodes.len();
        self.nodes.push(PostingNode::default());
        self.nodes[parent].children.insert(step.clone(), child);
        child
    }

    /// Publishes `edges` as the learned paths of `ordinal`.
    ///
    /// Returns `None` when an edge names a parent the list does not hold, so a malformed list
    /// never publishes coverage.
    fn publish(&mut self, ordinal: u32, edges: &[PathEdge]) -> Option<()> {
        let mut nodes = Vec::with_capacity(edges.len());
        for edge in edges {
            let parent = match edge.parent {
                Some(parent) => *nodes.get(parent)?,
                None => ROOT_PREFIX,
            };
            let node = self.child(parent, &edge.step);
            if edge.exact {
                self.nodes[node].exact.insert(ordinal);
            }
            if edge.prefix {
                self.nodes[node].prefix.insert(ordinal);
            }
            nodes.push(node);
        }
        Some(())
    }

    /// Adds the files of every prefix on `path` to `output`.
    fn collect_candidates(&self, path: &[JsonPathStep], output: &mut RoaringBitmap) {
        let mut node = ROOT_PREFIX;
        for step in path {
            *output |= &self.nodes[node].prefix;
            let Some(child) = self.nodes[node].children.get(step) else {
                return;
            };
            node = *child;
        }
        *output |= &self.nodes[node].exact;
        *output |= &self.nodes[node].prefix;
    }
}

/// Learned paths of one file column.
struct LearnedColumn {
    /// Paths recorded by the row-group statistics of the file.
    entries: Vec<PathEdge>,
    /// Paths the physical schema materializes outside those statistics.
    exceptions: Vec<PathEdge>,
}

/// File-level inverted directory of JSON2 remainder paths for one pinned SST version.
pub(crate) struct JsonPathDirectory {
    files: OnceLock<Option<DirectoryFiles>>,
    columns: Mutex<HashMap<Json2ColumnIdentity, ColumnPostings>>,
}

impl Default for JsonPathDirectory {
    fn default() -> Self {
        Self {
            files: OnceLock::new(),
            columns: Mutex::new(HashMap::new()),
        }
    }
}

impl fmt::Debug for JsonPathDirectory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JsonPathDirectory")
            .field(
                "files",
                &self.initialized_files().map(|files| files.slots.len()),
            )
            .finish_non_exhaustive()
    }
}

impl JsonPathDirectory {
    fn column_postings(&self) -> MutexGuard<'_, HashMap<Json2ColumnIdentity, ColumnPostings>> {
        self.columns.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn initialized_files(&self) -> Option<&DirectoryFiles> {
        self.files.get()?.as_ref()
    }

    /// Assigns dense ordinals to the files of the pinned version on first use.
    ///
    /// A file set whose dense ordinals do not fit in `u32` is remembered as unavailable.
    pub(crate) fn init_files(&self, files: impl FnOnce() -> Vec<FileHandle>) {
        self.files.get_or_init(|| DirectoryFiles::new(files()));
    }

    /// Returns the physical handle slot of `ordinal` in the pinned version.
    pub(crate) fn file_slot(&self, ordinal: u32) -> Option<JsonPathFileSlot> {
        self.initialized_files()?.slot(ordinal)
    }

    pub(crate) fn allows_handle(&self, handle: &FileHandle) -> bool {
        let Some(files) = self.initialized_files() else {
            return false;
        };
        let Some(ordinal) = files.ordinal(handle.level(), handle.file_id()) else {
            return false;
        };
        files.eligible.contains(ordinal)
            && std::ptr::eq(files.slots[ordinal as usize].meta_ref(), handle.meta_ref())
    }

    pub(crate) fn uncovered_candidates(
        &self,
        metadata: &RegionMetadata,
        targets: &[(String, Vec<JsonPathSegment>)],
        candidates: &RoaringBitmap,
    ) -> Option<RoaringBitmap> {
        let files = self.initialized_files()?;
        let eligible_candidates = candidates & &files.eligible;
        if eligible_candidates.is_empty() {
            return Some(eligible_candidates);
        }
        let columns = self.column_postings();
        let mut uncovered = RoaringBitmap::new();
        for (name, path) in targets {
            if path.is_empty() {
                continue;
            }
            let Some(identity) = metadata
                .column_by_name(name)
                .and_then(Json2ColumnIdentity::new)
            else {
                continue;
            };
            if let Some(postings) = columns.get(&identity) {
                uncovered |= &(&eligible_candidates - &postings.covered);
            } else {
                return Some(eligible_candidates);
            }
            if uncovered.len() == eligible_candidates.len() {
                break;
            }
        }
        Some(uncovered)
    }

    /// Returns the ordinals of files that may hold every query path.
    ///
    /// Returns `None` before the file ordinals were assigned, when the pinned file set has
    /// no dense ordinal representation, or when there is no path to decide. Every returned
    /// file must be read; a file omitted from the result is proven to miss at least one
    /// required path.
    pub(crate) fn candidate_ordinals(
        &self,
        metadata: &RegionMetadata,
        targets: &[(String, Vec<JsonPathSegment>)],
    ) -> Option<RoaringBitmap> {
        let files = self.initialized_files()?;
        if targets.is_empty() {
            return None;
        }
        let columns = self.column_postings();
        let mut candidates: Option<RoaringBitmap> = None;
        for (name, path) in targets {
            if path.is_empty() {
                continue;
            }
            let Some(column) = metadata.column_by_name(name) else {
                continue;
            };
            let Some(identity) = Json2ColumnIdentity::new(column) else {
                continue;
            };
            let Some(postings) = columns.get(&identity) else {
                continue;
            };
            let mut path_candidates = if postings.covered.len() == files.all.len() {
                RoaringBitmap::new()
            } else {
                &files.all - &postings.covered
            };
            postings.collect_candidates(&json_path_key(path), &mut path_candidates);
            candidates = Some(match candidates {
                Some(mut current) => {
                    current &= &path_candidates;
                    current
                }
                None => path_candidates,
            });
            if candidates.as_ref().is_some_and(RoaringBitmap::is_empty) {
                break;
            }
        }
        Some(candidates.unwrap_or_else(|| files.all.clone()))
    }

    /// Learns the paths and materialized prefixes of one observed file column.
    ///
    /// The reader calls this after it loaded the file footer. A file that was never assigned an
    /// ordinal with the same pinned metadata view is ignored. Already-covered columns skip the
    /// summary, and coverage is published only after the postings.
    pub(crate) fn learn(
        &self,
        handle: &FileHandle,
        source_metadata: &RegionMetadata,
        schema: &SchemaDescriptor,
        stats: &PathStats,
    ) {
        let Some(files) = self.initialized_files() else {
            return;
        };
        let Some(ordinal) = files.ordinal(handle.level(), handle.file_id()) else {
            return;
        };
        if !self.allows_handle(handle) {
            return;
        }

        let mut uncovered = Vec::new();
        {
            let columns = self.column_postings();
            for column in &source_metadata.column_metadatas {
                let Some(identity) = Json2ColumnIdentity::new(column) else {
                    continue;
                };
                if columns
                    .get(&identity)
                    .is_some_and(|postings| postings.covered.contains(ordinal))
                {
                    continue;
                }
                uncovered.push((column, identity));
            }
        }
        if uncovered.is_empty() {
            return;
        }

        let names = uncovered
            .iter()
            .map(|(column, _)| column.column_schema.name.as_str())
            .collect::<Vec<_>>();
        let entries = stats.column_path_edges(&names);
        let mut learned = Vec::new();
        for ((column, identity), entries) in uncovered.into_iter().zip(entries) {
            let Some(entries) = entries else {
                continue;
            };
            let Some(exceptions) = schema_exceptions(schema, &column.column_schema.name) else {
                continue;
            };
            learned.push((
                identity,
                LearnedColumn {
                    entries,
                    exceptions,
                },
            ));
        }
        if learned.is_empty() {
            return;
        }

        let mut columns = self.column_postings();
        for (identity, learned) in learned {
            let postings = columns.entry(identity).or_default();
            // Another reader may have learned this column between the check and the lock.
            if postings.covered.contains(ordinal) {
                continue;
            }
            // Both lists are published before the coverage, so a reader never trusts a column
            // that was learned only halfway.
            if postings.publish(ordinal, &learned.entries).is_none()
                || postings.publish(ordinal, &learned.exceptions).is_none()
            {
                continue;
            }
            postings.covered.insert(ordinal);
        }
    }
}

/// Returns the materialized path exceptions of `column`'s physical schema.
///
/// An exact materialized ordinary struct blocks only a query that stops at that path. A
/// primitive, list, Variant or repeated explicit field blocks its descendants, and an array
/// step below an ordinary struct stays undecided. Missing keys below an ordinary struct are
/// not blocked: their values live in the remainder described by the statistics. The list holds
/// one edge per physical schema node, with the step of that node only.
fn schema_exceptions(schema: &SchemaDescriptor, column: &str) -> Option<Vec<PathEdge>> {
    let mut roots = schema
        .root_schema()
        .get_fields()
        .iter()
        .filter(|field| field.name() == column);
    let (Some(root), None) = (roots.next(), roots.next()) else {
        return None;
    };
    if !json2_struct_can_continue(root) {
        return None;
    }

    // An array step below the column root is never described by the statistics.
    let mut edges = vec![PathEdge {
        parent: None,
        step: JsonPathStep::Array,
        exact: false,
        prefix: true,
    }];
    let mut stack = vec![(root.as_ref(), None)];
    while let Some((parent, parent_edge)) = stack.pop() {
        for child in parent.get_fields() {
            let edge = edges.len();
            let step = JsonPathStep::Key(child.name().to_string());
            if json2_struct_can_continue(child.as_ref()) {
                edges.push(PathEdge {
                    parent: parent_edge,
                    step,
                    exact: true,
                    prefix: false,
                });
                edges.push(PathEdge {
                    parent: Some(edge),
                    step: JsonPathStep::Array,
                    exact: false,
                    prefix: true,
                });
                stack.push((child.as_ref(), Some(edge)));
            } else {
                edges.push(PathEdge {
                    parent: parent_edge,
                    step,
                    exact: false,
                    prefix: true,
                });
            }
        }
    }
    Some(edges)
}

/// Test helpers shared by directory tests in sibling modules.
#[cfg(test)]
impl JsonPathDirectory {
    /// Creates a directory with the given files already assigned dense ordinals.
    pub(crate) fn for_test(files: impl IntoIterator<Item = (RegionFileId, Level)>) -> Self {
        let directory = Self::default();
        let purger = crate::test_util::new_noop_file_purger();
        let files = files
            .into_iter()
            .map(|(id, level)| {
                FileHandle::new(
                    crate::sst::file::FileMeta {
                        region_id: id.region_id(),
                        file_id: id.file_id(),
                        level,
                        json2_path_stats_trusted: true,
                        ..Default::default()
                    },
                    purger.clone(),
                )
            })
            .collect();
        directory.init_files(|| files);
        directory
    }

    pub(crate) fn for_handles(files: impl IntoIterator<Item = FileHandle>) -> Self {
        let directory = Self::default();
        directory.init_files(|| files.into_iter().collect());
        directory
    }

    fn learn_for_test(
        &self,
        file_id: RegionFileId,
        level: Level,
        metadata: &RegionMetadata,
        schema: &SchemaDescriptor,
        stats: &PathStats,
    ) {
        let Some(files) = self.initialized_files() else {
            return;
        };
        let Some(ordinal) = files.ordinal(level, file_id) else {
            return;
        };
        self.learn(&files.slots[ordinal as usize], metadata, schema, stats);
    }

    /// Returns the number of files covered for the identity of `column`.
    pub(crate) fn covered_count_for_test(&self, column: &ColumnMetadata) -> u64 {
        let Some(identity) = Json2ColumnIdentity::new(column) else {
            return 0;
        };
        self.column_postings()
            .get(&identity)
            .map_or(0, |postings| postings.covered.len())
    }

    /// Marks `ordinal` covered for `column` in directory tests.
    pub(crate) fn seed_covered_for_test(&self, ordinal: u32, column: &ColumnMetadata) {
        let Some(identity) = Json2ColumnIdentity::new(column) else {
            return;
        };
        if self
            .initialized_files()
            .is_none_or(|files| !files.eligible.contains(ordinal))
        {
            return;
        }
        self.column_postings()
            .entry(identity)
            .or_default()
            .covered
            .insert(ordinal);
    }

    /// Returns the number of learned prefixes of `column` in directory tests.
    pub(crate) fn node_count_for_test(&self, column: &ColumnMetadata) -> usize {
        let Some(identity) = Json2ColumnIdentity::new(column) else {
            return 0;
        };
        self.column_postings()
            .get(&identity)
            .map_or(0, |postings| postings.nodes.len())
    }

    /// Adds a present path posting for `ordinal` in directory tests.
    pub(crate) fn seed_present_for_test(
        &self,
        ordinal: u32,
        column: &ColumnMetadata,
        path: &[&str],
    ) {
        let Some(identity) = Json2ColumnIdentity::new(column) else {
            return;
        };
        let mut columns = self.column_postings();
        let postings = columns.entry(identity).or_default();
        let mut node = ROOT_PREFIX;
        for key in path {
            node = postings.child(node, &JsonPathStep::Key((*key).to_string()));
        }
        postings.nodes[node].exact.insert(ordinal);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use api::v1::SemanticType;
    use common_query::json_get::JsonPathSegment;
    use datatypes::arrow::array::{ArrayRef, StringArray, StructArray};
    use datatypes::arrow::datatypes::{DataType, Field, Fields, Schema};
    use datatypes::arrow::record_batch::RecordBatch;
    use datatypes::extension::json::{
        JSON2_REMAINDER_FIELD_NAME, Json2ExtensionType, JsonMetadata,
    };
    use datatypes::json::JsonSettings;
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::ColumnSchema;
    use datatypes::types::json_type::JsonNativeType;
    use parquet::arrow::ArrowWriter;
    use parquet::basic::{LogicalType, Repetition, VariantType};
    use parquet::file::metadata::ParquetMetaData;
    use parquet::file::properties::WriterProperties;
    use parquet::schema::types::{SchemaDescriptor, Type};
    use parquet::variant::json_to_variant;
    use roaring::RoaringBitmap;
    use store_api::metadata::{ColumnMetadata, RegionMetadata, RegionMetadataBuilder};
    use store_api::storage::{FileId, RegionId};

    use super::*;
    use crate::sst::parquet::json_path_stats::{PathStats, PathStatsBuilder};
    use crate::sst::parquet::read_columns::json_path_in_remainder_only;

    fn key_path(keys: &[&str]) -> Vec<JsonPathSegment> {
        keys.iter()
            .map(|key| JsonPathSegment::Key((*key).to_string()))
            .collect()
    }

    fn path_metadata(column: &str, column_id: u32, data_type: ConcreteDataType) -> RegionMetadata {
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1, 1));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(column.to_string(), data_type, true),
                semantic_type: SemanticType::Field,
                column_id,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts".to_string(),
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: column_id + 1,
            });
        builder.primary_key(vec![]);
        builder.build().unwrap()
    }

    fn json2_metadata(column: &str) -> RegionMetadata {
        path_metadata(column, 0, ConcreteDataType::json2(JsonNativeType::object()))
    }

    fn json2_pair_metadata() -> RegionMetadata {
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1, 1));
        for (column, column_id) in [("j1", 0), ("j2", 1)] {
            builder.push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    column.to_string(),
                    ConcreteDataType::json2(JsonNativeType::object()),
                    true,
                ),
                semantic_type: SemanticType::Field,
                column_id,
            });
        }
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts".to_string(),
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 2,
            })
            .primary_key(vec![]);
        builder.build().unwrap()
    }

    fn json2_batch_columns(columns: &[(&str, &[Option<&str>])]) -> RecordBatch {
        let mut fields = Vec::with_capacity(columns.len());
        let mut arrays = Vec::with_capacity(columns.len());
        for (column, values) in columns {
            let json: ArrayRef = Arc::new(StringArray::from(values.to_vec()));
            let remainder = json_to_variant(&json).unwrap();
            let remainder_field = Arc::new(remainder.field(JSON2_REMAINDER_FIELD_NAME));
            let remainder: ArrayRef = ArrayRef::from(remainder);
            let children = Fields::from(vec![remainder_field]);
            let data = StructArray::new(children.clone(), vec![remainder], None);
            let field = Field::new((*column).to_string(), DataType::Struct(children), true)
                .with_extension_type(Json2ExtensionType::new(Arc::new(JsonMetadata::new(
                    JsonSettings::default(),
                ))));
            fields.push(field);
            arrays.push(Arc::new(data) as ArrayRef);
        }
        RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
    }

    /// One file written by [`ArrowWriter`], with the footer its readers see.
    struct FileStats {
        metadata: ParquetMetaData,
    }

    impl FileStats {
        /// Returns the statistics of the file footer.
        fn stats(&self) -> PathStats {
            PathStats::from_metadata(&self.metadata).expect("statistics of the written file")
        }

        /// Returns the physical schema `ArrowWriter` wrote for the file.
        fn schema(&self) -> &SchemaDescriptor {
            self.metadata.file_metadata().schema_descr()
        }

        /// Returns the number of row groups of the file.
        fn row_groups(&self) -> usize {
            self.metadata.num_row_groups()
        }
    }

    fn file_stats(values: &[Option<&str>], row_group_rows: usize) -> FileStats {
        file_stats_columns(&[("data", values)], row_group_rows)
    }

    fn file_stats_columns(columns: &[(&str, &[Option<&str>])], row_group_rows: usize) -> FileStats {
        let batch = json2_batch_columns(columns);
        let mut builder = PathStatsBuilder::new(row_group_rows);
        builder.update(&batch);
        let key_value = builder.finish().unwrap();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(row_group_rows))
            .set_key_value_metadata(Some(vec![key_value]))
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        FileStats {
            metadata: writer.close().unwrap(),
        }
    }

    /// Returns the physical schema `ArrowWriter` writes for one JSON2 column.
    fn written_remainder_schema() -> SchemaDescriptor {
        file_stats(&[Some(r#"{"a": 1}"#)], 1).schema().clone()
    }

    /// Returns a JSON2 column schema of `depth` nested ordinary structs ending in a leaf.
    fn nested_group_schema(depth: usize) -> SchemaDescriptor {
        let mut child = Arc::new(
            Type::primitive_type_builder("leaf", parquet::basic::Type::INT64)
                .with_repetition(Repetition::OPTIONAL)
                .build()
                .unwrap(),
        );
        for level in 0..depth {
            child = Arc::new(
                Type::group_type_builder(&format!("l{level}"))
                    .with_repetition(Repetition::OPTIONAL)
                    .with_fields(vec![child])
                    .build()
                    .unwrap(),
            );
        }
        let root = Arc::new(
            Type::group_type_builder("data")
                .with_repetition(Repetition::OPTIONAL)
                .with_fields(vec![child])
                .build()
                .unwrap(),
        );
        SchemaDescriptor::new(Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![root])
                .build()
                .unwrap(),
        ))
    }

    /// Returns a JSON object nested `depth` levels deep with `keys` leaves at its bottom.
    fn nested_object(depth: usize, keys: usize) -> String {
        let mut body = String::from("7");
        if keys > 0 {
            let leaves = (0..keys)
                .map(|key| format!("\"k{key}\":{key}"))
                .collect::<Vec<_>>()
                .join(",");
            body = format!("{{{leaves}}}");
        }
        for _ in 0..depth {
            body = format!("{{\"a\":{body}}}");
        }
        body
    }

    fn materialized_schema() -> SchemaDescriptor {
        let operation = Arc::new(
            Type::primitive_type_builder("operation", parquet::basic::Type::INT64)
                .with_repetition(Repetition::OPTIONAL)
                .build()
                .unwrap(),
        );
        let commit = Arc::new(
            Type::group_type_builder("commit")
                .with_repetition(Repetition::OPTIONAL)
                .with_fields(vec![operation])
                .build()
                .unwrap(),
        );
        let hot = Arc::new(
            Type::primitive_type_builder("hot", parquet::basic::Type::INT64)
                .with_repetition(Repetition::OPTIONAL)
                .build()
                .unwrap(),
        );
        let list_element = Arc::new(
            Type::primitive_type_builder("element", parquet::basic::Type::INT64)
                .with_repetition(Repetition::REPEATED)
                .build()
                .unwrap(),
        );
        let events = Arc::new(
            Type::group_type_builder("events")
                .with_repetition(Repetition::OPTIONAL)
                .with_logical_type(Some(LogicalType::List))
                .with_fields(vec![list_element])
                .build()
                .unwrap(),
        );
        let variant_leaf = Arc::new(
            Type::primitive_type_builder("leaf", parquet::basic::Type::INT64)
                .with_repetition(Repetition::OPTIONAL)
                .build()
                .unwrap(),
        );
        let variant = Arc::new(
            Type::group_type_builder("variant")
                .with_repetition(Repetition::OPTIONAL)
                .with_logical_type(Some(LogicalType::Variant(VariantType {
                    specification_version: None,
                })))
                .with_fields(vec![variant_leaf])
                .build()
                .unwrap(),
        );
        let repeated = Arc::new(
            Type::primitive_type_builder("rep", parquet::basic::Type::INT64)
                .with_repetition(Repetition::REPEATED)
                .build()
                .unwrap(),
        );
        let remainder = Arc::new(
            Type::group_type_builder(JSON2_REMAINDER_FIELD_NAME)
                .with_repetition(Repetition::OPTIONAL)
                .with_logical_type(Some(LogicalType::Variant(VariantType {
                    specification_version: None,
                })))
                .with_fields(vec![])
                .build()
                .unwrap(),
        );
        let root = Arc::new(
            Type::group_type_builder("data")
                .with_repetition(Repetition::OPTIONAL)
                .with_fields(vec![remainder, commit, hot, events, variant, repeated])
                .build()
                .unwrap(),
        );
        SchemaDescriptor::new(Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![root])
                .build()
                .unwrap(),
        ))
    }

    fn file_ids(count: usize) -> Vec<RegionFileId> {
        (0..count)
            .map(|_| RegionFileId::new(RegionId::new(1, 1), FileId::random()))
            .collect()
    }

    fn checksummed(body: &str) -> String {
        format!("{:08x}{body}", crc32fast::hash(body.as_bytes()))
    }

    #[test]
    fn test_json_path_directory_matches_may_contain_and_layout() {
        let schema = materialized_schema();
        let metadata = json2_metadata("data");
        let opaque_body = r#"{"version":1,"nodes":[{"parent":null,"segment":""},{"parent":0,"segment":"data"},{"parent":1,"segment":"ok"},{"parent":1,"segment":"z"},{"parent":1,"segment":"q"}],"roots":[1],"groups":[{"rows":1,"nodes":[1,2,3],"opaque":[3]},{"rows":1,"nodes":[1,4],"opaque":[]}]}"#;
        let files = vec![
            file_stats(
                &[
                    Some(r#"{"a":{"x":1},"b":{"c":7},"events":[{"name":7}],"z":1}"#),
                    Some(r#"{"q":1}"#),
                ],
                1,
            ),
            file_stats(
                &[
                    Some(r#"{"events":{"name":7},"a":2}"#),
                    Some(r#"{"b":{"c":8}}"#),
                ],
                2,
            ),
            file_stats(&[None, None], 1),
        ];
        let legacy = || PathStats::decode_for_test(&checksummed(opaque_body)).expect("payload");
        let all_stats = files
            .iter()
            .map(FileStats::stats)
            .chain([legacy()])
            .collect::<Vec<_>>();
        let all_row_groups = files
            .iter()
            .map(FileStats::row_groups)
            .chain([2])
            .collect::<Vec<_>>();
        let ids = file_ids(files.len() + 1);
        let directory = JsonPathDirectory::for_test(ids.iter().map(|id| (*id, 0)));
        for (id, file) in ids.iter().zip(&files) {
            directory.learn_for_test(*id, 0, &metadata, &schema, &file.stats());
        }
        directory.learn_for_test(ids[files.len()], 0, &metadata, &schema, &legacy());
        let column = metadata.column_by_name("data").unwrap();
        assert_eq!(ids.len() as u64, directory.covered_count_for_test(column));

        let mut paths = vec![
            key_path(&["a"]),
            key_path(&["a", "x"]),
            key_path(&["a", "missing"]),
            key_path(&["b", "c"]),
            key_path(&["b", "missing"]),
            key_path(&["hot"]),
            key_path(&["hot", "child"]),
            key_path(&["commit"]),
            key_path(&["commit", "operation"]),
            key_path(&["commit", "nope"]),
            vec![
                JsonPathSegment::Key("commit".to_string()),
                JsonPathSegment::Array,
            ],
            vec![
                JsonPathSegment::Key("commit".to_string()),
                JsonPathSegment::Array,
                JsonPathSegment::Key("x".to_string()),
            ],
            key_path(&["events"]),
            key_path(&["events", "name"]),
            key_path(&["variant"]),
            key_path(&["variant", "leaf"]),
            key_path(&["rep"]),
            key_path(&["rep", "child"]),
            key_path(&["z", "anything"]),
            key_path(&["ok"]),
            key_path(&["missing"]),
            vec![
                JsonPathSegment::Array,
                JsonPathSegment::Key("a".to_string()),
            ],
        ];
        for events_path in [
            vec![
                JsonPathSegment::Key("events".to_string()),
                JsonPathSegment::Array,
                JsonPathSegment::Key("name".to_string()),
            ],
            vec![
                JsonPathSegment::Key("events".to_string()),
                JsonPathSegment::Array,
                JsonPathSegment::Key("missing".to_string()),
            ],
        ] {
            paths.push(events_path);
        }

        for path in paths {
            let mut expected = RoaringBitmap::new();
            for (index, stats) in all_stats.iter().enumerate() {
                let layout_allows = !json_path_in_remainder_only(&schema, "data", &path);
                let stats_may =
                    (0..all_row_groups[index]).any(|group| stats.may_contain("data", group, &path));
                if layout_allows || stats_may {
                    expected.insert(index as u32);
                }
            }
            let actual = directory
                .candidate_ordinals(&metadata, &[("data".to_string(), path.clone())])
                .unwrap();
            assert_eq!(expected, actual, "{path:?}");
        }

        // A materialized hot field does not make the whole file unknown for unrelated paths.
        assert!(
            directory
                .candidate_ordinals(&metadata, &[("data".to_string(), key_path(&["missing"]))])
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn test_json_path_directory_opaque_and_exact_arrays() {
        let schema = written_remainder_schema();
        let metadata = json2_metadata("data");
        let legacy_body = r#"{"version":1,"nodes":[{"parent":null,"segment":""},{"parent":0,"segment":"data"},{"parent":1,"segment":"events"}],"roots":[1],"groups":[{"rows":1,"nodes":[1,2],"opaque":[2]}]}"#;
        let legacy = || PathStats::decode_for_test(&checksummed(legacy_body)).expect("payload");
        let written = file_stats(
            &[Some(r#"{"a":[[{"b":1}]],"0":{"x":1},"arr":[{"0":1}]}"#)],
            1,
        );
        let ids = file_ids(2);
        let directory = JsonPathDirectory::for_test(ids.iter().map(|id| (*id, 0)));
        directory.learn_for_test(ids[0], 0, &metadata, &schema, &written.stats());
        directory.learn_for_test(ids[1], 0, &metadata, &schema, &legacy());

        for (path, expected) in [
            (
                vec![
                    JsonPathSegment::Key("a".to_string()),
                    JsonPathSegment::Array,
                    JsonPathSegment::Array,
                    JsonPathSegment::Key("b".to_string()),
                ],
                RoaringBitmap::from_iter([0]),
            ),
            (
                vec![
                    JsonPathSegment::Key("a".to_string()),
                    JsonPathSegment::Array,
                    JsonPathSegment::Key("b".to_string()),
                ],
                RoaringBitmap::new(),
            ),
            (key_path(&["0", "x"]), RoaringBitmap::from_iter([0])),
            (
                vec![
                    JsonPathSegment::Key("arr".to_string()),
                    JsonPathSegment::Key("0".to_string()),
                ],
                RoaringBitmap::new(),
            ),
            (
                vec![
                    JsonPathSegment::Key("arr".to_string()),
                    JsonPathSegment::Array,
                    JsonPathSegment::Key("0".to_string()),
                ],
                RoaringBitmap::from_iter([0]),
            ),
            (
                vec![
                    JsonPathSegment::Key("events".to_string()),
                    JsonPathSegment::Array,
                    JsonPathSegment::Key("name".to_string()),
                ],
                RoaringBitmap::from_iter([1]),
            ),
            (key_path(&["missing"]), RoaringBitmap::new()),
        ] {
            let actual = directory
                .candidate_ordinals(&metadata, &[("data".to_string(), path.clone())])
                .unwrap();
            assert_eq!(expected, actual, "{path:?}");
        }
    }

    #[test]
    fn test_json_path_directory_requires_observed_column_identity() {
        let schema = written_remainder_schema();
        let metadata = json2_metadata("data");
        let file = file_stats(&[Some(r#"{"a":1}"#)], 1);
        let ids = file_ids(1);
        let directory = JsonPathDirectory::for_test(ids.iter().map(|id| (*id, 0)));

        // An unobserved file stays unknown for every path.
        let path = key_path(&["a"]);
        let targets = [("data".to_string(), path.clone())];
        assert_eq!(
            RoaringBitmap::from_iter([0]),
            directory.candidate_ordinals(&metadata, &targets).unwrap()
        );

        directory.learn_for_test(ids[0], 0, &metadata, &schema, &file.stats());
        assert_eq!(
            RoaringBitmap::from_iter([0]),
            directory.candidate_ordinals(&metadata, &targets).unwrap()
        );
        assert!(
            directory
                .candidate_ordinals(&metadata, &[("data".to_string(), key_path(&["missing"]))])
                .unwrap()
                .is_empty()
        );

        // Another column ID or type with the same name is a different column.
        let other_id = path_metadata("data", 5, ConcreteDataType::json2(JsonNativeType::object()));
        let other_type = path_metadata("data", 0, ConcreteDataType::json2(JsonNativeType::String));
        for metadata in [&other_id, &other_type] {
            assert_eq!(
                RoaringBitmap::from_iter([0]),
                directory
                    .candidate_ordinals(metadata, &[("data".to_string(), key_path(&["missing"]))])
                    .unwrap()
            );
        }
    }

    #[test]
    fn test_json_path_directory_uncovered_candidates_respect_trust_and_coverage() {
        let metadata = json2_pair_metadata();
        let ids = file_ids(3);
        let purger = crate::test_util::new_noop_file_purger();
        let handles = ids
            .iter()
            .enumerate()
            .map(|(index, id)| {
                FileHandle::new(
                    crate::sst::file::FileMeta {
                        region_id: id.region_id(),
                        file_id: id.file_id(),
                        json2_path_stats_trusted: index != 1,
                        ..Default::default()
                    },
                    purger.clone(),
                )
            })
            .collect::<Vec<_>>();
        let directory = JsonPathDirectory::for_handles(handles);
        let column1 = metadata.column_by_name("j1").unwrap();
        let column2 = metadata.column_by_name("j2").unwrap();
        directory.seed_covered_for_test(0, column1);
        directory.seed_covered_for_test(1, column1);
        directory.seed_covered_for_test(2, column2);
        assert_eq!(1, directory.covered_count_for_test(column1));
        assert_eq!(1, directory.covered_count_for_test(column2));

        let all = RoaringBitmap::from_iter(0..3);
        let target1 = ("j1".to_string(), key_path(&["a"]));
        let target2 = ("j2".to_string(), key_path(&["b"]));
        let uncovered = |targets: &[(String, Vec<JsonPathSegment>)], candidates: &RoaringBitmap| {
            directory
                .uncovered_candidates(&metadata, targets, candidates)
                .unwrap()
        };
        assert_eq!(
            RoaringBitmap::from_iter([2]),
            uncovered(std::slice::from_ref(&target1), &all)
        );
        assert_eq!(
            RoaringBitmap::from_iter([0]),
            uncovered(std::slice::from_ref(&target2), &all)
        );
        assert_eq!(
            RoaringBitmap::from_iter([0, 2]),
            uncovered(&[target1.clone(), target2], &all)
        );
        assert_eq!(
            RoaringBitmap::from_iter([2]),
            uncovered(&[target1], &RoaringBitmap::from_iter([1, 2]))
        );
        assert!(uncovered(&[("unknown".to_string(), key_path(&["a"]))], &all).is_empty());

        let fresh = JsonPathDirectory::for_test([(ids[0], 0), (ids[2], 0)]);
        assert_eq!(
            RoaringBitmap::from_iter([0, 1]),
            fresh
                .uncovered_candidates(&metadata, &[("j1".to_string(), key_path(&["a"]))], &all)
                .unwrap()
        );
        fresh.seed_covered_for_test(0, column1);
        assert_eq!(
            RoaringBitmap::from_iter([0, 1]),
            fresh
                .uncovered_candidates(
                    &metadata,
                    &[
                        ("j1".to_string(), key_path(&["a"])),
                        ("j2".to_string(), key_path(&["b"])),
                    ],
                    &all,
                )
                .unwrap()
        );
    }

    #[test]
    fn test_json_path_directory_requires_actual_group_contributions() {
        let schema = written_remainder_schema();
        let metadata = json2_metadata("data");
        let body = r#"{"version":1,"nodes":[{"parent":null,"segment":""},{"parent":0,"segment":"data"},{"parent":1,"segment":"a"}],"roots":[1],"groups":[{"rows":1,"nodes":[1],"opaque":[]}]}"#;
        let stats = PathStats::decode_for_test(&checksummed(body)).unwrap();
        let ids = file_ids(1);
        let directory = JsonPathDirectory::for_test(ids.iter().map(|id| (*id, 0)));
        directory.learn_for_test(ids[0], 0, &metadata, &schema, &stats);

        // The trie holds `a` but no row group records it, so it contributes nothing.
        assert!(
            directory
                .candidate_ordinals(&metadata, &[("data".to_string(), key_path(&["a"]))])
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn test_json_path_directory_keeps_opaque_root_and_ignores_unknown_file_fills() {
        let schema = written_remainder_schema();
        let metadata = json2_metadata("data");
        let opaque_root_body = r#"{"version":1,"nodes":[{"parent":null,"segment":""},{"parent":0,"segment":"data"}],"roots":[1],"groups":[{"rows":1,"nodes":[1],"opaque":[1]}]}"#;
        let opaque =
            || PathStats::decode_for_test(&checksummed(opaque_root_body)).expect("payload");
        let ids = file_ids(2);
        let directory = JsonPathDirectory::for_test(ids.iter().map(|id| (*id, 0)));

        // A root opaque in any row group leaves every path unknown for that file.
        directory.learn_for_test(ids[0], 0, &metadata, &schema, &opaque());
        let column = metadata.column_by_name("data").unwrap();
        assert_eq!(0, directory.covered_count_for_test(column));
        assert_eq!(
            RoaringBitmap::from_iter([0, 1]),
            directory
                .candidate_ordinals(&metadata, &[("data".to_string(), key_path(&["missing"]))])
                .unwrap()
        );

        // A file that does not own a slot in this directory is ignored.
        let filled = file_stats(&[Some(r#"{"a":1}"#)], 1);
        directory.learn_for_test(ids[1], 1, &metadata, &schema, &filled.stats());
        assert_eq!(0, directory.covered_count_for_test(column));
    }

    #[test]
    fn test_json_path_directory_intersects_targets_and_over_retains_same_file() {
        let schema = written_remainder_schema();
        let metadata = json2_metadata("data");
        let files = vec![
            file_stats(&[Some(r#"{"p1":1}"#)], 1),
            file_stats(&[Some(r#"{"p2":1}"#)], 1),
            file_stats(&[Some(r#"{"p1":1}"#), Some(r#"{"p2":1}"#)], 1),
        ];
        let ids = file_ids(files.len());
        let directory = JsonPathDirectory::for_test(ids.iter().map(|id| (*id, 0)));
        for (id, file) in ids.iter().zip(&files) {
            directory.learn_for_test(*id, 0, &metadata, &schema, &file.stats());
        }

        assert_eq!(
            RoaringBitmap::from_iter([0, 2]),
            directory
                .candidate_ordinals(&metadata, &[("data".to_string(), key_path(&["p1"]))])
                .unwrap()
        );
        assert_eq!(
            RoaringBitmap::from_iter([2]),
            directory
                .candidate_ordinals(
                    &metadata,
                    &[
                        ("data".to_string(), key_path(&["p1"])),
                        ("data".to_string(), key_path(&["p2"])),
                    ]
                )
                .unwrap()
        );
        assert!(
            directory
                .candidate_ordinals(&metadata, &[("data".to_string(), key_path(&["p3"]))])
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            RoaringBitmap::from_iter([0, 2]),
            directory
                .candidate_ordinals(
                    &metadata,
                    &[
                        ("unknown".to_string(), key_path(&["p1"])),
                        ("data".to_string(), key_path(&["p1"])),
                    ]
                )
                .unwrap()
        );

        // File 2 keeps both paths in different row groups; file-level selection over-retains it
        // and the existing row-group statistics still decide each group.
        let third = files[2].stats();
        let mut expected_groups = RoaringBitmap::new();
        for group in 0..files[2].row_groups() {
            if third.may_contain("data", group, &key_path(&["p1"]))
                && third.may_contain("data", group, &key_path(&["p2"]))
            {
                expected_groups.insert(group as u32);
            }
        }
        assert!(expected_groups.is_empty());
    }

    #[test]
    fn test_json_path_directory_learn_skips_covered_columns() {
        let schema = written_remainder_schema();
        let metadata = json2_metadata("data");
        let first = file_stats(&[Some(r#"{"a":1}"#)], 1);
        let second = file_stats(&[Some(r#"{"b":1}"#)], 1);
        let ids = file_ids(1);
        let directory = JsonPathDirectory::for_test(ids.iter().map(|id| (*id, 0)));
        let candidates = |path: Vec<JsonPathSegment>| {
            directory
                .candidate_ordinals(&metadata, &[("data".to_string(), path)])
                .unwrap()
        };

        directory.learn_for_test(ids[0], 0, &metadata, &schema, &first.stats());
        assert_eq!(RoaringBitmap::from_iter([0]), candidates(key_path(&["a"])));
        assert!(candidates(key_path(&["b"])).is_empty());

        // The second observation of the same file and column is ignored.
        directory.learn_for_test(ids[0], 0, &metadata, &schema, &second.stats());
        assert_eq!(RoaringBitmap::from_iter([0]), candidates(key_path(&["a"])));
        assert!(candidates(key_path(&["b"])).is_empty());
        let column = metadata.column_by_name("data").unwrap();
        assert_eq!(1, directory.covered_count_for_test(column));
    }

    #[test]
    fn test_json_path_directory_learns_each_json2_column() {
        let metadata = json2_pair_metadata();
        let file = file_stats_columns(
            &[("j1", &[Some(r#"{"a":1}"#)]), ("j2", &[Some(r#"{"b":1}"#)])],
            1,
        );
        let schema = file.schema();
        let ids = file_ids(1);
        let directory = JsonPathDirectory::for_test(ids.iter().map(|id| (*id, 0)));
        directory.learn_for_test(ids[0], 0, &metadata, schema, &file.stats());

        for column in ["j1", "j2"] {
            assert_eq!(
                1,
                directory.covered_count_for_test(metadata.column_by_name(column).unwrap())
            );
        }
        let candidates = |column: &str, key: &str| {
            directory
                .candidate_ordinals(&metadata, &[(column.to_string(), key_path(&[key]))])
                .unwrap()
        };
        assert_eq!(RoaringBitmap::from_iter([0]), candidates("j1", "a"));
        assert!(candidates("j1", "b").is_empty());
        assert_eq!(RoaringBitmap::from_iter([0]), candidates("j2", "b"));
        assert!(candidates("j2", "a").is_empty());
    }

    #[test]
    fn test_json_path_directory_ordinal_boundary() {
        let ids = file_ids(1);
        assert!(last_ordinal_fits(0));
        assert!(last_ordinal_fits(1));

        let empty = DirectoryFiles::new(Vec::new()).unwrap();
        assert!(empty.slots.is_empty());
        assert_eq!(None, empty.ordinal(0, ids[0]));
        assert_eq!(None, empty.slot(0));

        let directory = JsonPathDirectory::for_test([(ids[0], 0)]);
        let single = directory.initialized_files().unwrap();
        assert_eq!(Some(0), single.ordinal(0, ids[0]));
        assert_eq!(
            JsonPathFileSlot {
                region_file_id: ids[0],
                level: 0,
            },
            single.slot(0).unwrap()
        );

        let max_ordinal = u32::MAX as usize;
        assert!(last_ordinal_fits(max_ordinal));
        if let Some(exact) = max_ordinal.checked_add(1) {
            assert!(last_ordinal_fits(exact));
            assert!(!last_ordinal_fits(exact + 1));
        }
    }

    #[test]
    fn test_json_path_directory_unavailable_falls_back() {
        let schema = written_remainder_schema();
        let metadata = json2_metadata("data");
        let file = file_stats(&[Some(r#"{"a":1}"#)], 1);
        let ids = file_ids(1);
        let directory = JsonPathDirectory::default();
        assert!(directory.files.set(None).is_ok());

        // Re-initialization cannot replace a snapshot whose ordinals were unrepresentable.
        directory.init_files(Vec::new);
        let targets = [("data".to_string(), key_path(&["a"]))];
        assert!(directory.candidate_ordinals(&metadata, &targets).is_none());
        assert!(directory.file_slot(0).is_none());

        directory.learn_for_test(ids[0], 0, &metadata, &schema, &file.stats());
        let column = metadata.column_by_name("data").unwrap();
        assert_eq!(0, directory.covered_count_for_test(column));
        assert!(directory.candidate_ordinals(&metadata, &targets).is_none());
    }

    #[test]
    fn test_json_path_directory_summaries_are_linear() {
        const DEPTH: usize = 16;
        const LEAVES: usize = 8;

        let metadata = json2_metadata("data");
        let column = metadata.column_by_name("data").unwrap();
        let schema = written_remainder_schema();
        let chain = file_stats(&[Some(&nested_object(DEPTH, 0))], 1);
        let shared = file_stats(&[Some(&nested_object(DEPTH, LEAVES))], 1);

        // A chain records one edge of one step per level, so the summary never holds the prefix
        // of a level once per level below it.
        let edges = chain
            .stats()
            .column_path_edges(&["data"])
            .pop()
            .flatten()
            .expect("described column");
        assert_eq!(DEPTH, edges.len());
        assert_eq!(None, edges[0].parent);
        for (index, edge) in edges.iter().enumerate().skip(1) {
            assert_eq!(Some(index - 1), edge.parent);
        }

        // The same depth above several leaves shares its prefix: every leaf adds one edge.
        let edges = shared
            .stats()
            .column_path_edges(&["data"])
            .pop()
            .flatten()
            .expect("described column");
        assert_eq!(DEPTH + LEAVES, edges.len());
        assert_eq!(1, edges.iter().filter(|edge| edge.parent.is_none()).count());

        // The learned postings hold one node per distinct prefix: the leaves of the wider shape
        // add one node each below the shared prefix, whatever the depth of that prefix is.
        let ids = file_ids(2);
        let narrow = JsonPathDirectory::for_test(ids.iter().map(|id| (*id, 0)));
        narrow.learn_for_test(ids[0], 0, &metadata, &schema, &chain.stats());
        let wide = JsonPathDirectory::for_test(ids.iter().map(|id| (*id, 0)));
        wide.learn_for_test(ids[0], 0, &metadata, &schema, &shared.stats());
        let wide_nodes = wide.node_count_for_test(column);
        assert_eq!(narrow.node_count_for_test(column) + LEAVES, wide_nodes);

        // A second file of the same shape shares every prefix and adds no node.
        let repeated = file_stats(&[Some(&nested_object(DEPTH, LEAVES))], 1);
        wide.learn_for_test(ids[1], 0, &metadata, &schema, &repeated.stats());
        assert_eq!(wide_nodes, wide.node_count_for_test(column));
    }

    #[test]
    fn test_schema_exceptions_are_linear() {
        const DEPTH: usize = 8;

        // One array exception for the column root, two for every ordinary struct level and one
        // for the leaf: one edge per schema node, never one whole path per node.
        let edges = schema_exceptions(&nested_group_schema(DEPTH), "data").expect("exceptions");
        assert_eq!(2 * DEPTH + 2, edges.len());
        assert_eq!(None, edges[0].parent);
    }
}
