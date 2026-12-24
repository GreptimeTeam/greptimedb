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

use crate::sst::file::{Level, RegionFileId};
use crate::sst::parquet::json_path_stats::{JsonPathKey, JsonPathStep, PathStats, json_path_key};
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
    slots: Vec<JsonPathFileSlot>,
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
    fn new(files: Vec<(RegionFileId, Level)>) -> Option<Self> {
        if !last_ordinal_fits(files.len()) {
            return None;
        }
        let mut slots = Vec::with_capacity(files.len());
        let mut by_key = HashMap::with_capacity(files.len());
        let mut all = RoaringBitmap::new();
        for (region_file_id, level) in files {
            let ordinal = slots.len() as u32;
            slots.push(JsonPathFileSlot {
                region_file_id,
                level,
            });
            by_key.insert((level, region_file_id), ordinal);
            all.insert(ordinal);
        }
        Some(Self { slots, by_key, all })
    }

    fn ordinal(&self, level: Level, file_id: RegionFileId) -> Option<u32> {
        self.by_key.get(&(level, file_id)).copied()
    }

    fn slot(&self, ordinal: u32) -> Option<JsonPathFileSlot> {
        self.slots.get(ordinal as usize).copied()
    }
}

/// File-level inverted path postings of one JSON2 column identity.
#[derive(Default)]
struct ColumnPostings {
    root: PostingNode,
    covered: RoaringBitmap,
}

impl ColumnPostings {
    fn node_mut(&mut self, path: &[JsonPathStep]) -> &mut PostingNode {
        let mut node = &mut self.root;
        for step in path {
            node = node.children.entry(step.clone()).or_default();
        }
        node
    }
}

/// Posting node of one path prefix.
#[derive(Default)]
struct PostingNode {
    children: HashMap<JsonPathStep, PostingNode>,
    exact: RoaringBitmap,
    prefix: RoaringBitmap,
}

impl PostingNode {
    fn collect_candidates(&self, path: &[JsonPathStep], output: &mut RoaringBitmap) {
        let mut node = self;
        for step in path {
            *output |= &node.prefix;
            let Some(child) = node.children.get(step) else {
                return;
            };
            node = child;
        }
        *output |= &node.exact;
        *output |= &node.prefix;
    }
}

/// Learned paths of one file column.
struct LearnedColumn {
    exact: Vec<JsonPathKey>,
    prefix: Vec<JsonPathKey>,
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
    pub(crate) fn init_files(&self, files: impl FnOnce() -> Vec<(RegionFileId, Level)>) {
        self.files.get_or_init(|| DirectoryFiles::new(files()));
    }

    /// Returns the physical handle slot of `ordinal` in the pinned version.
    pub(crate) fn file_slot(&self, ordinal: u32) -> Option<JsonPathFileSlot> {
        self.initialized_files()?.slot(ordinal)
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
            postings
                .root
                .collect_candidates(&json_path_key(path), &mut path_candidates);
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
    /// The reader calls this after decoding the file footer it already loaded. A file that
    /// was never assigned an ordinal in this directory, including one from another version,
    /// is ignored. Covered columns skip the footer expansion, and all posting updates are
    /// built before publishing them under the short lock.
    pub(crate) fn learn(
        &self,
        file_id: RegionFileId,
        level: Level,
        source_metadata: &RegionMetadata,
        schema: &SchemaDescriptor,
        stats: &PathStats,
    ) {
        let Some(files) = self.initialized_files() else {
            return;
        };
        let Some(ordinal) = files.ordinal(level, file_id) else {
            return;
        };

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
        let entries = stats.column_path_entries(&names);
        let mut learned = Vec::new();
        for ((column, identity), entries) in uncovered.into_iter().zip(entries) {
            let Some(entries) = entries else {
                continue;
            };
            let Some((exact_materialized, prefix_materialized)) =
                schema_exceptions(schema, &column.column_schema.name)
            else {
                continue;
            };
            let mut exact = entries.present;
            exact.extend(exact_materialized);
            let mut prefix = entries.opaque;
            prefix.extend(prefix_materialized);
            learned.push((identity, LearnedColumn { exact, prefix }));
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
            for path in learned.exact {
                postings.node_mut(&path).exact.insert(ordinal);
            }
            for path in learned.prefix {
                postings.node_mut(&path).prefix.insert(ordinal);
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
/// not blocked: their values live in the remainder described by the statistics.
fn schema_exceptions(
    schema: &SchemaDescriptor,
    column: &str,
) -> Option<(Vec<JsonPathKey>, Vec<JsonPathKey>)> {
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

    let mut exact = Vec::new();
    let mut prefix = vec![vec![JsonPathStep::Array]];
    let mut stack = vec![(root.as_ref(), JsonPathKey::new())];
    while let Some((parent, path)) = stack.pop() {
        for child in parent.get_fields() {
            let mut child_path = path.clone();
            child_path.push(JsonPathStep::Key(child.name().to_string()));
            if json2_struct_can_continue(child.as_ref()) {
                exact.push(child_path.clone());
                let mut array_path = child_path.clone();
                array_path.push(JsonPathStep::Array);
                prefix.push(array_path);
                stack.push((child.as_ref(), child_path));
            } else {
                prefix.push(child_path);
            }
        }
    }
    Some((exact, prefix))
}

/// Returns whether `source` column of a file may be decided for `name` under `expected`.
///
/// A column of another ID or type with the same name is a different column, so its file
/// stays unknown and no file-level or row-group pruning may use it.
pub(crate) fn json2_source_column_matches_expected(
    expected: Option<&RegionMetadata>,
    source: &RegionMetadata,
    name: &str,
) -> bool {
    let Some(source_column) = source.column_by_name(name) else {
        return false;
    };
    let Some(source_identity) = Json2ColumnIdentity::new(source_column) else {
        return false;
    };
    match expected {
        Some(expected) => expected
            .column_by_name(name)
            .and_then(Json2ColumnIdentity::new)
            .is_some_and(|expected| expected == source_identity),
        None => source_column.column_schema.data_type.is_json2(),
    }
}

/// Test helpers shared by directory tests in sibling modules.
#[cfg(test)]
impl JsonPathDirectory {
    /// Creates a directory with the given files already assigned dense ordinals.
    pub(crate) fn for_test(files: impl IntoIterator<Item = (RegionFileId, Level)>) -> Self {
        let directory = Self::default();
        let files = files.into_iter().collect::<Vec<_>>();
        directory.init_files(|| files);
        directory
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
        self.column_postings()
            .entry(identity)
            .or_default()
            .covered
            .insert(ordinal);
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
        let path = path
            .iter()
            .map(|key| JsonPathStep::Key((*key).to_string()))
            .collect::<Vec<_>>();
        self.column_postings()
            .entry(identity)
            .or_default()
            .node_mut(&path)
            .exact
            .insert(ordinal);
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
    use parquet::file::properties::WriterProperties;
    use parquet::schema::types::{SchemaDescriptor, Type};
    use parquet::variant::json_to_variant;
    use roaring::RoaringBitmap;
    use store_api::metadata::{ColumnMetadata, RegionMetadata, RegionMetadataBuilder};
    use store_api::storage::{FileId, RegionId};

    use super::*;
    use crate::sst::parquet::json_path_stats::PathStatsBuilder;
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

    struct FileStats {
        stats: PathStats,
        row_groups: usize,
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
        let metadata = writer.close().unwrap();
        let row_groups = metadata.num_row_groups();
        let stats = PathStats::from_metadata(&metadata).unwrap();
        FileStats { stats, row_groups }
    }

    fn remainder_schema() -> SchemaDescriptor {
        let metadata = Arc::new(
            Type::primitive_type_builder("metadata", parquet::basic::Type::BYTE_ARRAY)
                .with_repetition(Repetition::REQUIRED)
                .build()
                .unwrap(),
        );
        let value = Arc::new(
            Type::primitive_type_builder("value", parquet::basic::Type::BYTE_ARRAY)
                .with_repetition(Repetition::REQUIRED)
                .build()
                .unwrap(),
        );
        let remainder = Arc::new(
            Type::group_type_builder(JSON2_REMAINDER_FIELD_NAME)
                .with_repetition(Repetition::OPTIONAL)
                .with_logical_type(Some(LogicalType::Variant(VariantType {
                    specification_version: None,
                })))
                .with_fields(vec![metadata, value])
                .build()
                .unwrap(),
        );
        let root = Arc::new(
            Type::group_type_builder("data")
                .with_repetition(Repetition::OPTIONAL)
                .with_fields(vec![remainder])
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

    fn two_column_schema() -> SchemaDescriptor {
        let metadata = Arc::new(
            Type::primitive_type_builder("metadata", parquet::basic::Type::BYTE_ARRAY)
                .with_repetition(Repetition::REQUIRED)
                .build()
                .unwrap(),
        );
        let value = Arc::new(
            Type::primitive_type_builder("value", parquet::basic::Type::BYTE_ARRAY)
                .with_repetition(Repetition::REQUIRED)
                .build()
                .unwrap(),
        );
        let remainder = Arc::new(
            Type::group_type_builder(JSON2_REMAINDER_FIELD_NAME)
                .with_repetition(Repetition::OPTIONAL)
                .with_logical_type(Some(LogicalType::Variant(VariantType {
                    specification_version: None,
                })))
                .with_fields(vec![metadata, value])
                .build()
                .unwrap(),
        );
        let root = |name: &str| {
            Arc::new(
                Type::group_type_builder(name)
                    .with_repetition(Repetition::OPTIONAL)
                    .with_fields(vec![remainder.clone()])
                    .build()
                    .unwrap(),
            )
        };
        SchemaDescriptor::new(Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![root("j1"), root("j2")])
                .build()
                .unwrap(),
        ))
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
            FileStats {
                stats: PathStats::decode_for_test(&checksummed(opaque_body)).unwrap(),
                row_groups: 2,
            },
        ];
        let ids = file_ids(files.len());
        let directory = JsonPathDirectory::for_test(ids.iter().map(|id| (*id, 0)));
        for (id, file) in ids.iter().zip(&files) {
            directory.learn(*id, 0, &metadata, &schema, &file.stats);
        }
        let column = metadata.column_by_name("data").unwrap();
        assert_eq!(files.len() as u64, directory.covered_count_for_test(column));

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
            for (index, file) in files.iter().enumerate() {
                let layout_allows = !json_path_in_remainder_only(&schema, "data", &path);
                let stats_may =
                    (0..file.row_groups).any(|group| file.stats.may_contain("data", group, &path));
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
    fn test_json_path_directory_legacy_opaque_array_and_v2_arrays() {
        let schema = remainder_schema();
        let metadata = json2_metadata("data");
        let legacy_body = r#"{"version":1,"nodes":[{"parent":null,"segment":""},{"parent":0,"segment":"data"},{"parent":1,"segment":"events"}],"roots":[1],"groups":[{"rows":1,"nodes":[1,2],"opaque":[2]}]}"#;
        let legacy = PathStats::decode_for_test(&checksummed(legacy_body)).unwrap();
        let files = vec![
            file_stats(
                &[Some(r#"{"a":[[{"b":1}]],"0":{"x":1},"arr":[{"0":1}]}"#)],
                1,
            ),
            FileStats {
                stats: legacy,
                row_groups: 1,
            },
        ];
        let ids = file_ids(files.len());
        let directory = JsonPathDirectory::for_test(ids.iter().map(|id| (*id, 0)));
        for (id, file) in ids.iter().zip(&files) {
            directory.learn(*id, 0, &metadata, &schema, &file.stats);
        }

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
        let schema = remainder_schema();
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

        directory.learn(ids[0], 0, &metadata, &schema, &file.stats);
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
    fn test_json_path_directory_requires_actual_group_contributions() {
        let schema = remainder_schema();
        let metadata = json2_metadata("data");
        let body = r#"{"version":2,"nodes":[{"parent":null,"segment":""},{"parent":0,"segment":"data"},{"parent":1,"segment":"a"}],"roots":[1],"groups":[{"rows":1,"nodes":[1],"opaque":[]}]}"#;
        let stats = PathStats::decode_for_test(&checksummed(body)).unwrap();
        let ids = file_ids(1);
        let directory = JsonPathDirectory::for_test(ids.iter().map(|id| (*id, 0)));
        directory.learn(ids[0], 0, &metadata, &schema, &stats);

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
        let schema = remainder_schema();
        let metadata = json2_metadata("data");
        let opaque_root_body = r#"{"version":1,"nodes":[{"parent":null,"segment":""},{"parent":0,"segment":"data"}],"roots":[1],"groups":[{"rows":1,"nodes":[1],"opaque":[1]}]}"#;
        let stats = FileStats {
            stats: PathStats::decode_for_test(&checksummed(opaque_root_body)).unwrap(),
            row_groups: 1,
        };
        let ids = file_ids(2);
        let directory = JsonPathDirectory::for_test(ids.iter().map(|id| (*id, 0)));

        // A root opaque in any row group leaves every path unknown for that file.
        directory.learn(ids[0], 0, &metadata, &schema, &stats.stats);
        let column = metadata.column_by_name("data").unwrap();
        assert_eq!(0, directory.covered_count_for_test(column));
        assert_eq!(
            RoaringBitmap::from_iter([0, 1]),
            directory
                .candidate_ordinals(&metadata, &[("data".to_string(), key_path(&["missing"]))])
                .unwrap()
        );

        // A file that does not own a slot in this directory is ignored.
        directory.learn(
            ids[1],
            1,
            &metadata,
            &schema,
            &file_stats(&[Some(r#"{"a":1}"#)], 1).stats,
        );
        assert_eq!(0, directory.covered_count_for_test(column));
    }

    #[test]
    fn test_json_path_directory_intersects_targets_and_over_retains_same_file() {
        let schema = remainder_schema();
        let metadata = json2_metadata("data");
        let files = vec![
            file_stats(&[Some(r#"{"p1":1}"#)], 1),
            file_stats(&[Some(r#"{"p2":1}"#)], 1),
            file_stats(&[Some(r#"{"p1":1}"#), Some(r#"{"p2":1}"#)], 1),
        ];
        let ids = file_ids(files.len());
        let directory = JsonPathDirectory::for_test(ids.iter().map(|id| (*id, 0)));
        for (id, file) in ids.iter().zip(&files) {
            directory.learn(*id, 0, &metadata, &schema, &file.stats);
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
        let mut expected_groups = RoaringBitmap::new();
        for group in 0..files[2].row_groups {
            if files[2]
                .stats
                .may_contain("data", group, &key_path(&["p1"]))
                && files[2]
                    .stats
                    .may_contain("data", group, &key_path(&["p2"]))
            {
                expected_groups.insert(group as u32);
            }
        }
        assert!(expected_groups.is_empty());
    }

    #[test]
    fn test_json_path_directory_learn_skips_covered_columns() {
        let schema = remainder_schema();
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

        directory.learn(ids[0], 0, &metadata, &schema, &first.stats);
        assert_eq!(RoaringBitmap::from_iter([0]), candidates(key_path(&["a"])));
        assert!(candidates(key_path(&["b"])).is_empty());

        // The second observation of the same file and column is ignored.
        directory.learn(ids[0], 0, &metadata, &schema, &second.stats);
        assert_eq!(RoaringBitmap::from_iter([0]), candidates(key_path(&["a"])));
        assert!(candidates(key_path(&["b"])).is_empty());
        let column = metadata.column_by_name("data").unwrap();
        assert_eq!(1, directory.covered_count_for_test(column));
    }

    #[test]
    fn test_json_path_directory_learns_each_json2_column() {
        let schema = two_column_schema();
        let metadata = json2_pair_metadata();
        let file = file_stats_columns(
            &[("j1", &[Some(r#"{"a":1}"#)]), ("j2", &[Some(r#"{"b":1}"#)])],
            1,
        );
        let ids = file_ids(1);
        let directory = JsonPathDirectory::for_test(ids.iter().map(|id| (*id, 0)));
        directory.learn(ids[0], 0, &metadata, &schema, &file.stats);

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

        let single = DirectoryFiles::new(vec![(ids[0], 0)]).unwrap();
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
        let schema = remainder_schema();
        let metadata = json2_metadata("data");
        let file = file_stats(&[Some(r#"{"a":1}"#)], 1);
        let ids = file_ids(1);
        let directory = JsonPathDirectory::default();
        assert!(directory.files.set(None).is_ok());

        // Re-initialization cannot replace a snapshot whose ordinals were unrepresentable.
        directory.init_files(|| ids.iter().map(|id| (*id, 0)).collect());
        let targets = [("data".to_string(), key_path(&["a"]))];
        assert!(directory.candidate_ordinals(&metadata, &targets).is_none());
        assert!(directory.file_slot(0).is_none());

        directory.learn(ids[0], 0, &metadata, &schema, &file.stats);
        let column = metadata.column_by_name("data").unwrap();
        assert_eq!(0, directory.covered_count_for_test(column));
        assert!(directory.candidate_ordinals(&metadata, &targets).is_none());
    }
}
