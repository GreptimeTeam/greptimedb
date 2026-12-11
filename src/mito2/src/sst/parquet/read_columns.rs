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

use std::collections::HashSet;
use std::ops::Range;

use common_telemetry::debug;
use datatypes::arrow::datatypes::{DataType as ArrowType, Schema as ArrowSchema};
use datatypes::extension::json::{JSON2_REMAINDER_FIELD_NAME, is_json2_extension_type};
use datatypes::schema::STRING_DICTIONARY_TYPE;
use parquet::arrow::ProjectionMask;
use parquet::basic::{ConvertedType, Encoding, EncodingMask, PageType, Type as PhysicalType};
use parquet::file::metadata::{ColumnChunkMetaData, ParquetMetaData};
use parquet::schema::types::{ColumnDescriptor, SchemaDescriptor};

use store_api::storage::ColumnId;

use crate::error::Result as MitoResult;
use crate::read::read_columns::ReadColumns;
use crate::sst::file::RegionFileId;
use crate::sst::parquet::format::json_nested_paths;

/// A nested field access path inside one parquet root column.
pub type ParquetNestedPath = Vec<String>;

/// The parquet columns to read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParquetReadColumns {
    /// Root parquet column indices in the same order as `cols`.
    ///
    /// Most readers need these indices as a borrowed slice for Arrow schema
    /// projection or parquet root-column projection. Keeping them here avoids
    /// repeatedly collecting `cols.iter().map(|col| col.root_index)`.
    root_indices: Vec<usize>,
    cols: Vec<ParquetReadColumn>,
    has_nested: bool,
}

impl ParquetReadColumns {
    /// Builds parquet read columns from deduplicated, normalized input.
    ///
    /// `cols` must not contain duplicate root indices, and nested paths must
    /// already be merged. Empty `nested_paths` means reading the whole root column.
    ///
    /// This constructor does not validate or merge input.
    pub fn from_deduped(cols: Vec<ParquetReadColumn>) -> Self {
        let has_nested = cols.iter().any(|col| !col.nested_paths.is_empty());
        let root_indices = cols.iter().map(|col| col.root_index).collect();
        Self {
            root_indices,
            cols,
            has_nested,
        }
    }

    /// Builds root-column projections from root indices that are already
    /// deduplicated.
    ///
    /// Note: this constructor does not check for duplicates.
    pub fn from_deduped_root_indices(root_indices: impl IntoIterator<Item = usize>) -> Self {
        let root_indices = root_indices.into_iter().collect::<Vec<_>>();
        let cols = root_indices
            .iter()
            .copied()
            .map(ParquetReadColumn::new)
            .collect();
        Self {
            root_indices,
            cols,
            has_nested: false,
        }
    }

    pub fn columns(&self) -> &[ParquetReadColumn] {
        &self.cols
    }

    pub fn has_nested(&self) -> bool {
        self.has_nested
    }

    pub fn root_indices_iter(&self) -> impl Iterator<Item = usize> + '_ {
        self.root_indices.iter().copied()
    }

    /// Returns root parquet column indices.
    pub fn root_indices(&self) -> &[usize] {
        &self.root_indices
    }
}

/// Read requirement for a single parquet root column.
///
/// `root_index` identifies the root column in the parquet schema.
///
/// If `nested_paths` is empty, the whole root column is read. Otherwise, only
/// leaves under the specified nested paths are read.
///
/// To construct a [`ParquetReadColumn`]:
/// - `ParquetReadColumn::new(0)` reads the whole root column at index `0`.
/// - `ParquetReadColumn::new(0).with_nested_paths(vec![vec!["j".into(), "b".into()]])`
///   reads only leaves under `j.b`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParquetReadColumn {
    /// Root field index in the parquet schema.
    root_index: usize,
    /// Nested paths to read under this root column.
    ///
    /// Each path includes the root column itself. For example, for a root
    /// column `j`, path `["j", "a", "b"]` refers to `j.a.b`.
    ///
    /// If empty, the whole root column is read.
    nested_paths: Vec<ParquetNestedPath>,
}

impl ParquetReadColumn {
    pub fn new(root_index: usize) -> Self {
        Self {
            root_index,
            nested_paths: vec![],
        }
    }

    pub fn with_nested_paths(self, nested_paths: Vec<ParquetNestedPath>) -> Self {
        Self {
            nested_paths,
            ..self
        }
    }

    /// Merges additional nested paths into this root column.
    pub fn merge_nested_paths(&mut self, nested_paths: Vec<ParquetNestedPath>) {
        let reads_whole_root = self.nested_paths.is_empty() || nested_paths.is_empty();
        if reads_whole_root {
            // Empty nested paths means reading the whole root column.
            self.nested_paths = vec![];
        } else {
            self.nested_paths.extend(nested_paths);
        }
    }

    pub fn root_index(&self) -> usize {
        self.root_index
    }

    pub fn nested_paths(&self) -> &[ParquetNestedPath] {
        &self.nested_paths
    }
}

/// Nested leaf selection semantics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NestedSelectionPolicy {
    /// Also read the nearest JSONB Variant ancestor, or the remainder when it may
    /// contain an unresolved path or children of a materialized object.
    ///
    /// For example, if `j.cold` has no matching field or Variant ancestor, read the
    /// remainder because it may contain `j.cold`. When requesting a materialized
    /// object such as `j.commit`, also read the remainder because it may contain
    /// unmaterialized children of `j.commit`.
    Json2,
}

impl NestedSelectionPolicy {
    /// Selects all leaves needed for one JSON2 root, including fallback data.
    fn select_leaves(
        self,
        schema: &SchemaDescriptor,
        leaf_range: Range<usize>,
        col: &ParquetReadColumn,
        selected: &mut HashSet<usize>,
    ) {
        select_json2_leaves(
            schema,
            leaf_range,
            col.root_index,
            &col.nested_paths,
            selected,
        );
    }
}

/// Projection plan built for a parquet file.
#[derive(Clone)]
pub struct ProjectionMaskPlan {
    /// `mask` is the projection mask applied to the parquet reader.
    pub mask: ProjectionMask,
    /// A boolean mask in output schema order indicating whether each projected root
    /// has data read from the current parquet file.
    ///
    /// - `true`: parquet reads either requested nested data or a fallback parent
    ///   for this root.
    /// - `false`: this root is absent and must be synthesized later.
    ///
    /// The length of `projected_root_presence` is always equal to the
    /// number of fields in the output schema.
    pub projected_root_presence: Vec<bool>,
}

/// Builds a projection mask plan for reading a parquet file.
///
/// `parquet_read_cols` defines the requested root columns and optional
/// nested paths to read.
///
/// `parquet_schema_desc` is the schema descriptor of the current parquet
/// file. It is used to resolve requested nested paths to actual leaf
/// column indices.
///
/// `source_schema` is the Arrow schema of the current parquet file. It is used
/// only for nested projections to identify JSON2 root fields.
///
/// See [`ProjectionMaskPlan`] for the returned value.
///
/// For example, if the query requests `j.a` and `k`, but the current
/// parquet file only contains leaves under `j.b` and `k`, then the
/// returned plan keeps `k` in the projection mask and marks `j` as
/// not present in the output, so it can be synthesized during
/// post-processing.
pub(crate) fn build_projection_plan(
    parquet_read_cols: &ParquetReadColumns,
    parquet_schema_desc: &SchemaDescriptor,
    source_schema: &ArrowSchema,
) -> MitoResult<ProjectionMaskPlan> {
    if !parquet_read_cols.has_nested() {
        let mask =
            ProjectionMask::roots(parquet_schema_desc, parquet_read_cols.root_indices_iter());

        return Ok(ProjectionMaskPlan {
            mask,
            projected_root_presence: vec![true; parquet_read_cols.columns().len()],
        });
    }

    let (matched_leaves, matched_roots) =
        build_parquet_leaves_indices(parquet_schema_desc, parquet_read_cols, source_schema)?;

    let projected_root_presence = parquet_read_cols
        .columns()
        .iter()
        .map(|col| matched_roots.contains(&col.root_index()))
        .collect();

    let mask = ProjectionMask::leaves(parquet_schema_desc, matched_leaves);

    Ok(ProjectionMaskPlan {
        mask,
        projected_root_presence,
    })
}

/// Builds parquet leaf-column indices for reading a parquet file.
///
/// Returns `(matched_leaves, matched_roots)`:
/// - `matched_leaves`: matched leaf-column indices in the current parquet file schema.
/// - `matched_roots`: root-field indices read from the current parquet file schema.
fn build_parquet_leaves_indices(
    parquet_schema_desc: &SchemaDescriptor,
    projection: &ParquetReadColumns,
    source_schema: &ArrowSchema,
) -> MitoResult<(Vec<usize>, HashSet<usize>)> {
    let root_leaf_ranges = group_requested_leaf_ranges(parquet_schema_desc, projection);

    let mut matched_leaves = HashSet::new();
    let mut matched_roots = HashSet::with_capacity(projection.columns().len());

    for col in projection.columns() {
        let before = matched_leaves.len();

        let leaf_range = root_leaf_ranges[col.root_index()].clone();

        if col.nested_paths().is_empty() {
            matched_leaves.extend(leaf_range);
        } else if is_json2_extension_type(&source_schema.fields()[col.root_index()]) {
            NestedSelectionPolicy::Json2.select_leaves(
                parquet_schema_desc,
                leaf_range,
                col,
                &mut matched_leaves,
            );
        } else {
            select_prefix_leaves(
                parquet_schema_desc,
                leaf_range,
                &col.nested_paths,
                &mut matched_leaves,
            );
        }

        // Requested roots are unique, and leaves belong to exactly one root.
        if matched_leaves.len() > before {
            matched_roots.insert(col.root_index());
        }
    }

    let mut matched_leaves = matched_leaves.into_iter().collect::<Vec<_>>();
    matched_leaves.sort_unstable();

    Ok((matched_leaves, matched_roots))
}

/// Groups file-level leaf ranges for requested roots.
fn group_requested_leaf_ranges(
    schema: &SchemaDescriptor,
    projection: &ParquetReadColumns,
) -> Vec<Range<usize>> {
    let root_count = schema.root_schema().get_fields().len();
    let mut requested = vec![false; root_count];
    for col in projection.columns() {
        requested[col.root_index()] = true;
    }

    let mut ranges = vec![0..0; root_count];
    let mut leaf_idx = 0;
    while leaf_idx < schema.num_columns() {
        let root_idx = schema.get_column_root_idx(leaf_idx);
        let start = leaf_idx;
        while leaf_idx < schema.num_columns() && schema.get_column_root_idx(leaf_idx) == root_idx {
            leaf_idx += 1;
        }
        if requested[root_idx] {
            ranges[root_idx] = start..leaf_idx;
        }
    }
    ranges
}

/// The chunk-wide encoding list includes the dictionary page and levels.
fn all_data_pages_dictionary(chunk: &ColumnChunkMetaData) -> bool {
    let mask = chunk.page_encoding_stats_mask().copied().or_else(|| {
        let stats = chunk.page_encoding_stats()?;
        Some(EncodingMask::new_from_encodings(
            stats
                .iter()
                .filter(|s| matches!(s.page_type, PageType::DATA_PAGE | PageType::DATA_PAGE_V2))
                .map(|s| &s.encoding),
        ))
    });
    chunk.dictionary_page_offset().is_some()
        && mask.is_some_and(|mask| {
            mask.as_i32() != 0
                && mask
                    .encodings()
                    .all(|e| matches!(e, Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY))
        })
}

/// A scan-wide type change checked against each SST's physical layout.
pub(crate) struct OutputFieldTypeChange<'a> {
    path: Vec<&'a str>,
    column_id: ColumnId,
    is_json_projection: bool,
}

impl<'a> OutputFieldTypeChange<'a> {
    pub(crate) fn new(
        root: &'a str,
        current: &'a ArrowType,
        requested: &'a ArrowType,
        column_id: ColumnId,
        read_cols: &ReadColumns,
    ) -> Option<Self> {
        let mut path = vec![root];
        let (source, target) = changed_leaf_types(current, requested, &mut path)?;
        if !source.is_string() || target != &*STRING_DICTIONARY_TYPE {
            debug!(
                column_id,
                ?source,
                ?target,
                "Skipping output field override: unsupported type change"
            );
            return None;
        }
        let projected = read_cols.json_target_type(column_id);
        if let Some(ty) = projected
            && json_nested_paths(root, ty).as_slice() != [path.as_slice()]
        {
            // A sibling may require reconstructing this root from the JSON2 remainder.
            return None;
        }
        Some(Self {
            path,
            column_id,
            is_json_projection: projected.is_some(),
        })
    }

    pub(crate) fn supported_by(&self, file_id: RegionFileId, meta: &ParquetMetaData) -> bool {
        let reject = |reason: &str| {
            debug!(%file_id, column_id = self.column_id, reason, "Skipping output field override");
            false
        };
        let schema = meta.file_metadata().schema_descr();
        let Some(index) = schema
            .columns()
            .iter()
            .position(|c| c.path().parts() == self.path)
        else {
            return reject("projected leaf missing from SST");
        };
        let stored = schema.get_column_root(index).get_basic_info();
        if (stored.has_id() && stored.id() as ColumnId != self.column_id)
            || (!stored.has_id() && !self.is_json_projection)
        {
            return reject("stored column identity does not match");
        }
        if schema.columns()[index].converted_type() != ConvertedType::UTF8 {
            return reject("stored leaf is not UTF8");
        }
        if meta.num_row_groups() == 0
            || !meta
                .row_groups()
                .iter()
                .all(|rg| all_data_pages_dictionary(rg.column(index)))
        {
            return reject("cannot verify dictionary encoding for every data page");
        }
        true
    }
}

/// Locate the single changed field. Its ancestors must preserve all sibling fields
/// and the changed field's name, position, nullability and metadata.
fn changed_leaf_types<'a>(
    mut current: &'a ArrowType,
    mut requested: &'a ArrowType,
    path: &mut Vec<&'a str>,
) -> Option<(&'a ArrowType, &'a ArrowType)> {
    while let (ArrowType::Struct(source), ArrowType::Struct(target)) = (current, requested) {
        if source.len() != target.len() {
            return None;
        }
        let mut changed = source.iter().zip(target).filter(|(a, b)| a != b);
        let (a, b) = changed.next()?;
        if changed.next().is_some()
            || a.as_ref().clone().with_data_type(b.data_type().clone()) != **b
        {
            return None;
        }
        path.push(a.name());
        current = a.data_type();
        requested = b.data_type();
    }
    (current != requested).then_some((current, requested))
}

/// V2 can additionally store missing paths and object children in the remainder.
fn select_json2_leaves(
    schema: &SchemaDescriptor,
    leaf_range: Range<usize>,
    root_index: usize,
    paths: &[ParquetNestedPath],
    selected: &mut HashSet<usize>,
) {
    let prefix_matched = select_prefix_leaves(schema, leaf_range, paths, selected);
    let mut needs_remainder = false;
    for (matched, path) in prefix_matched.iter().zip(paths) {
        if *matched {
            needs_remainder |= path_points_to_struct(schema, root_index, path);
        } else if let Some(idx) = find_nearest_variant_parent(schema, root_index, path) {
            selected.insert(idx);
        } else {
            needs_remainder = true;
        }
    }
    if needs_remainder {
        selected.extend(find_remainder_leaves(schema, root_index));
    }
}

/// Selects prefix matches and returns a match flag for each requested nested path.
fn select_prefix_leaves(
    schema: &SchemaDescriptor,
    leaf_range: Range<usize>,
    paths: &[ParquetNestedPath],
    selected: &mut HashSet<usize>,
) -> Vec<bool> {
    let mut prefix_matched = vec![false; paths.len()];
    for leaf_idx in leaf_range {
        let leaf_path = schema.columns()[leaf_idx].path().parts();
        let mut matched_leaf = false;
        for (path, matched) in paths.iter().zip(&mut prefix_matched) {
            if leaf_path.starts_with(path) {
                *matched = true;
                matched_leaf = true;
            }
        }
        if matched_leaf {
            selected.insert(leaf_idx);
        }
    }
    prefix_matched
}

/// Returns whether a nested path points to an explicitly materialized object.
///
/// JSON2 v2 can split an object's children between its Struct field and the remainder,
/// so reading the Struct leaves alone may produce an incomplete object.
fn path_points_to_struct(
    parquet_schema_desc: &SchemaDescriptor,
    root_idx: usize,
    path: &[String],
) -> bool {
    let Some(mut field) = parquet_schema_desc.root_schema().get_fields().get(root_idx) else {
        return false;
    };
    for name in path.iter().skip(1) {
        if !field.is_group() {
            return false;
        }
        let Some(child) = field.get_fields().iter().find(|field| field.name() == name) else {
            return false;
        };
        field = child;
    }
    field.is_group()
}

/// Finds the Parquet leaves backing a JSON2 v2 remainder field.
///
/// The remainder is a sibling of explicitly materialized fields, so prefix matching a
/// requested path cannot find it. These leaves are needed when an explicit path is absent
/// or an explicitly materialized object may have additional children in the remainder.
fn find_remainder_leaves(parquet_schema_desc: &SchemaDescriptor, root_idx: usize) -> Vec<usize> {
    parquet_schema_desc
        .columns()
        .iter()
        .enumerate()
        .filter_map(|(i, column)| {
            let path = column.path().parts();
            (parquet_schema_desc.get_column_root_idx(i) == root_idx
                && path.get(1).is_some_and(|x| x == JSON2_REMAINDER_FIELD_NAME))
            .then_some(i)
        })
        .collect::<Vec<_>>()
}

fn find_nearest_variant_parent(
    parquet_schema_desc: &SchemaDescriptor,
    root_idx: usize,
    nested_path: &[String],
) -> Option<usize> {
    // TODO(fys): Build a variant path index if fallback lookup becomes hot.
    if nested_path.len() <= 1 {
        return None;
    }

    // JSON2 root columns are always structured fields. Fallback only applies to
    // variant leaves below the root.
    for parent_len in (2..nested_path.len()).rev() {
        let parent_path = &nested_path[..parent_len];
        for (leaf_idx, leaf_col) in parquet_schema_desc.columns().iter().enumerate() {
            if parquet_schema_desc.get_column_root_idx(leaf_idx) != root_idx {
                continue;
            }
            if leaf_col.path().parts() == parent_path && is_variant_leaf(leaf_col) {
                return Some(leaf_idx);
            }
        }
    }

    None
}

fn is_variant_leaf(leaf_col: &ColumnDescriptor) -> bool {
    // TODO(fys): Recognize JSON2 variant type from Arrow extension metadata
    // if the parquet Arrow schema preserves it for nested fields.
    matches!(
        leaf_col.physical_type(),
        PhysicalType::BYTE_ARRAY | PhysicalType::FIXED_LEN_BYTE_ARRAY
    ) && leaf_col.logical_type_ref().is_none()
        && leaf_col.converted_type() == ConvertedType::NONE
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datatypes::arrow::datatypes::{DataType, Field, Fields, Schema as ArrowSchema};
    use datatypes::extension::json::{Json2ExtensionType, JsonMetadata};
    use datatypes::json::JsonSettings;
    use datatypes::types::json_type::JsonNativeType;
    use parquet::basic::{LogicalType, Repetition, VariantType};
    use parquet::errors::ParquetError;
    use parquet::schema::types::Type;

    use super::*;

    #[test]
    fn test_changed_leaf_types_preserves_siblings() {
        let fields = |a, b| {
            ArrowType::Struct(vec![Field::new("a", a, true), Field::new("b", b, false)].into())
        };
        let source = fields(ArrowType::Int32, ArrowType::Boolean);
        let target = fields(ArrowType::Int64, ArrowType::Boolean);
        let mut path = vec!["root"];
        assert_eq!(
            changed_leaf_types(&source, &target, &mut path),
            Some((&ArrowType::Int32, &ArrowType::Int64))
        );
        assert_eq!(path, ["root", "a"]);

        let two_changes = fields(ArrowType::Int64, ArrowType::Utf8);
        assert!(changed_leaf_types(&source, &two_changes, &mut vec!["root"]).is_none());
    }

    #[test]
    fn output_field_override_requires_only_the_changed_json_path() {
        let fields = |a| ArrowType::Struct(vec![Field::new("a", a, true)].into());
        let source = fields(ArrowType::Utf8View);
        let target = fields(STRING_DICTIONARY_TYPE.clone());
        for (names, supported) in [
            (vec!["a"], true),
            (vec!["b"], false),
            (vec!["a", "b"], false),
        ] {
            let projected = JsonNativeType::Object(
                names
                    .into_iter()
                    .map(|name| (name.into(), JsonNativeType::String))
                    .collect(),
            );
            let cols = ReadColumns::new([1]).with_json_target_types([(1, projected)].into());
            assert_eq!(
                OutputFieldTypeChange::new("root", &source, &target, 1, &cols).is_some(),
                supported
            );
        }
    }

    #[test]
    fn test_all_data_pages_dictionary() -> Result<(), ParquetError> {
        let chunk = ColumnChunkMetaData::builder(build_test_nested_parquet_schema().column(0))
            .set_dictionary_page_offset(Some(0))
            .build()?;
        assert!(!all_data_pages_dictionary(
            &chunk
                .clone()
                .into_builder()
                .clear_page_encoding_stats()
                .build()?
        ));
        for (encodings, expected) in [
            (vec![Encoding::RLE_DICTIONARY], true),
            (vec![Encoding::PLAIN, Encoding::RLE_DICTIONARY], false),
            (vec![Encoding::PLAIN_DICTIONARY], true),
            (vec![Encoding::PLAIN, Encoding::RLE], false),
        ] {
            let chunk = chunk
                .clone()
                .into_builder()
                .set_page_encoding_stats_mask(EncodingMask::new_from_encodings(encodings.iter()))
                .build()?;
            assert_eq!(all_data_pages_dictionary(&chunk), expected);
        }
        Ok(())
    }

    #[test]
    fn test_build_projection_mask_without_nested_paths() {
        let parquet_schema_desc = build_test_nested_parquet_schema();
        let projection = ParquetReadColumns::from_deduped_root_indices([0, 1]);

        let plan = build_projection_plan(&projection, &parquet_schema_desc, &[None; 2]);

        assert_eq!(vec![true, true], plan.projected_root_presence);
        assert_eq!(
            ProjectionMask::roots(&parquet_schema_desc, [0, 1]),
            plan.mask
        );
    }

    #[test]
    fn test_reads_whole_root() {
        let parquet_schema_desc = build_test_nested_parquet_schema();

        let projection = ParquetReadColumns::from_deduped(vec![ParquetReadColumn::new(0)]);

        let (matched_leaves, matched_roots) = build_parquet_leaves_indices_with_policies(
            &parquet_schema_desc,
            &projection,
            &[None; 2],
        );
        assert_eq!(vec![0, 1, 2], matched_leaves);
        assert_eq!(HashSet::from([0]), matched_roots);
    }

    #[test]
    fn test_filters_nested_paths() {
        let parquet_schema_desc = build_test_nested_parquet_schema();

        let projection = ParquetReadColumns::from_deduped(vec![
            ParquetReadColumn::new(0)
                .with_nested_paths(vec![vec!["j".to_string(), "b".to_string()]]),
            ParquetReadColumn::new(1),
        ]);

        let (matched_leaves, matched_roots) = build_parquet_leaves_indices_with_policies(
            &parquet_schema_desc,
            &projection,
            &[None; 2],
        );
        assert_eq!(vec![1, 2, 3], matched_leaves);
        assert_eq!(HashSet::from([0, 1]), matched_roots);
    }

    #[test]
    fn test_reads_middle_level_path() {
        let parquet_schema_desc = build_test_nested_parquet_schema();

        let projection = ParquetReadColumns::from_deduped(vec![
            ParquetReadColumn::new(0)
                .with_nested_paths(vec![vec!["j".to_string(), "b".to_string()]]),
        ]);

        let (matched_leaves, matched_roots) = build_parquet_leaves_indices_with_policies(
            &parquet_schema_desc,
            &projection,
            &[None; 2],
        );
        assert_eq!(vec![1, 2], matched_leaves);
        assert_eq!(HashSet::from([0]), matched_roots);
    }

    #[test]
    fn test_parent_path_covers_redundant_child_path() {
        let parquet_schema_desc = build_test_nested_parquet_schema();
        let nested_paths = vec![
            vec!["j".to_string(), "b".to_string()],
            vec!["j".to_string(), "b".to_string(), "c".to_string()],
        ];

        let read_column = ParquetReadColumn::new(0).with_nested_paths(nested_paths);
        let projection = ParquetReadColumns::from_deduped(vec![read_column]);

        let (matched_leaves, matched_roots) = build_parquet_leaves_indices_with_policies(
            &parquet_schema_desc,
            &projection,
            &[None; 2],
        );
        assert_eq!(vec![1, 2], matched_leaves);
        assert_eq!(HashSet::from([0]), matched_roots);
    }

    #[test]
    fn test_reads_leaf_level_path() {
        let parquet_schema_desc = build_test_nested_parquet_schema();

        let projection =
            ParquetReadColumns::from_deduped(vec![ParquetReadColumn::new(0).with_nested_paths(
                vec![vec!["j".to_string(), "b".to_string(), "c".to_string()]],
            )]);

        let (matched_leaves, matched_roots) = build_parquet_leaves_indices_with_policies(
            &parquet_schema_desc,
            &projection,
            &[None; 2],
        );
        assert_eq!(vec![1], matched_leaves);
        assert_eq!(HashSet::from([0]), matched_roots);
    }

    #[test]
    fn test_build_projection_mask_with_unmatched_roots() {
        let parquet_schema_desc = build_test_nested_parquet_schema();

        let projection = ParquetReadColumns::from_deduped(vec![
            ParquetReadColumn::new(0)
                .with_nested_paths(vec![vec!["j".to_string(), "missing".to_string()]]),
            ParquetReadColumn::new(1),
        ]);

        let plan = build_projection_plan(&projection, &parquet_schema_desc, &[None; 2]);

        assert_eq!(vec![false, true], plan.projected_root_presence);
        assert_eq!(
            ProjectionMask::leaves(&parquet_schema_desc, vec![3]),
            plan.mask
        );
    }

    #[test]
    fn test_v2_routes_missing_path_to_remainder() -> Result<(), ParquetError> {
        let parquet = build_test_v2_schema()?;
        let projection =
            ParquetReadColumns::from_deduped(vec![ParquetReadColumn::new(0).with_nested_paths(
                vec![
                    vec!["j".to_string(), "cold".to_string()],
                    vec!["j".to_string(), "another".to_string()],
                ],
            )]);

        let plan =
            build_projection_plan(&projection, &parquet, &[Some(NestedSelectionPolicy::Json2)]);

        assert_eq!(vec![true], plan.projected_root_presence);
        assert_eq!(ProjectionMask::leaves(&parquet, [0, 1]), plan.mask);
        Ok(())
    }

    #[test]
    fn test_v2_explicit_path_does_not_read_remainder() -> Result<(), ParquetError> {
        let parquet = build_test_v2_schema()?;
        let projection = ParquetReadColumns::from_deduped(vec![
            ParquetReadColumn::new(0)
                .with_nested_paths(vec![vec!["j".to_string(), "hot".to_string()]]),
        ]);

        let plan =
            build_projection_plan(&projection, &parquet, &[Some(NestedSelectionPolicy::Json2)]);

        assert_eq!(vec![true], plan.projected_root_presence);
        assert_eq!(ProjectionMask::leaves(&parquet, [3]), plan.mask);
        Ok(())
    }

    #[test]
    fn test_v2_container_path_reads_remainder() -> Result<(), ParquetError> {
        let parquet = build_test_v2_schema()?;
        let projection = ParquetReadColumns::from_deduped(vec![
            ParquetReadColumn::new(0)
                .with_nested_paths(vec![vec!["j".to_string(), "commit".to_string()]]),
        ]);

        let plan =
            build_projection_plan(&projection, &parquet, &[Some(NestedSelectionPolicy::Json2)]);

        assert_eq!(vec![true], plan.projected_root_presence);
        assert_eq!(ProjectionMask::leaves(&parquet, [0, 1, 2]), plan.mask);
        Ok(())
    }

    // A nested path under an explicit Variant is stored entirely in that Variant parent. The
    // remainder may preserve `opaque: null`, but it cannot contain `opaque.leaf`, so reading the
    // nearest Variant parent is sufficient.
    #[test]
    fn test_v2_variant_parent_path_reads_parent() -> Result<(), ParquetError> {
        let parquet = build_test_v2_schema()?;
        let projection =
            ParquetReadColumns::from_deduped(vec![ParquetReadColumn::new(0).with_nested_paths(
                vec![vec![
                    "j".to_string(),
                    "opaque".to_string(),
                    "leaf".to_string(),
                ]],
            )]);

        let plan =
            build_projection_plan(&projection, &parquet, &[Some(NestedSelectionPolicy::Json2)]);

        assert_eq!(vec![true], plan.projected_root_presence);
        assert_eq!(ProjectionMask::leaves(&parquet, [4]), plan.mask);
        Ok(())
    }

    #[test]
    fn test_merges_mixed_paths() {
        let parquet_schema_desc = build_test_nested_parquet_schema();

        let projection =
            ParquetReadColumns::from_deduped(vec![ParquetReadColumn::new(0).with_nested_paths(
                vec![
                    vec!["j".to_string(), "a".to_string()],
                    vec!["j".to_string(), "b".to_string(), "d".to_string()],
                ],
            )]);

        let (matched_leaves, matched_roots) = build_parquet_leaves_indices_with_policies(
            &parquet_schema_desc,
            &projection,
            &[None; 2],
        );
        assert_eq!(vec![0, 2], matched_leaves);
        assert_eq!(HashSet::from([0]), matched_roots);
    }

    #[test]
    fn test_merge_nested_paths_extends_paths() {
        let mut col = ParquetReadColumn::new(0)
            .with_nested_paths(vec![vec!["j".to_string(), "a".to_string()]]);

        col.merge_nested_paths(vec![vec!["j".to_string(), "b".to_string()]]);

        assert_eq!(
            &[
                vec!["j".to_string(), "a".to_string()],
                vec!["j".to_string(), "b".to_string()],
            ],
            col.nested_paths()
        );
    }

    #[test]
    fn test_merge_nested_paths_with_whole_root() {
        let mut col = ParquetReadColumn::new(0)
            .with_nested_paths(vec![vec!["j".to_string(), "a".to_string()]]);

        col.merge_nested_paths(vec![]);

        assert!(col.nested_paths().is_empty());
    }

    // Test schema:
    // schema
    // |- j
    // |  |- a: INT64
    // |  `- b
    // |     |- c: INT64
    // |     `- d: INT64
    // `- k: INT64
    fn build_test_nested_parquet_schema() -> SchemaDescriptor {
        let leaf_a = Arc::new(
            Type::primitive_type_builder("a", parquet::basic::Type::INT64)
                .with_repetition(Repetition::REQUIRED)
                .build()
                .unwrap(),
        );
        let leaf_c = Arc::new(
            Type::primitive_type_builder("c", parquet::basic::Type::INT64)
                .with_repetition(Repetition::REQUIRED)
                .build()
                .unwrap(),
        );
        let leaf_d = Arc::new(
            Type::primitive_type_builder("d", parquet::basic::Type::INT64)
                .with_repetition(Repetition::REQUIRED)
                .build()
                .unwrap(),
        );
        let group_b = Arc::new(
            Type::group_type_builder("b")
                .with_repetition(Repetition::REQUIRED)
                .with_fields(vec![leaf_c, leaf_d])
                .build()
                .unwrap(),
        );
        let root_j = Arc::new(
            Type::group_type_builder("j")
                .with_repetition(Repetition::REQUIRED)
                .with_fields(vec![leaf_a, group_b])
                .build()
                .unwrap(),
        );
        let root_k = Arc::new(
            Type::primitive_type_builder("k", parquet::basic::Type::INT64)
                .with_repetition(Repetition::REQUIRED)
                .build()
                .unwrap(),
        );
        let schema = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![root_j, root_k])
                .build()
                .unwrap(),
        );

        SchemaDescriptor::new(schema)
    }

    fn build_test_v2_schema() -> Result<SchemaDescriptor, ParquetError> {
        let metadata = Arc::new(
            Type::primitive_type_builder("metadata", parquet::basic::Type::BYTE_ARRAY)
                .with_repetition(Repetition::REQUIRED)
                .build()?,
        );
        let value = Arc::new(
            Type::primitive_type_builder("value", parquet::basic::Type::BYTE_ARRAY)
                .with_repetition(Repetition::REQUIRED)
                .build()?,
        );
        let remainder = Arc::new(
            Type::group_type_builder(JSON2_REMAINDER_FIELD_NAME)
                .with_repetition(Repetition::OPTIONAL)
                .with_logical_type(Some(LogicalType::Variant(VariantType {
                    specification_version: None,
                })))
                .with_fields(vec![metadata, value])
                .build()?,
        );
        let operation = Arc::new(
            Type::primitive_type_builder("operation", parquet::basic::Type::INT64)
                .with_repetition(Repetition::OPTIONAL)
                .build()?,
        );
        let commit = Arc::new(
            Type::group_type_builder("commit")
                .with_repetition(Repetition::OPTIONAL)
                .with_fields(vec![operation])
                .build()?,
        );
        let hot = Arc::new(
            Type::primitive_type_builder("hot", parquet::basic::Type::INT64)
                .with_repetition(Repetition::OPTIONAL)
                .build()?,
        );
        // Normally there are no other explicit Variant fields exist if a remainder field is present.
        // However, when structured values reach JSON2_MAX_STRUCTURED_DEPTH, there are. `opaque`
        // models such a deep leaf without building a deeply nested test schema.
        let opaque = Arc::new(
            Type::primitive_type_builder("opaque", parquet::basic::Type::BYTE_ARRAY)
                .with_repetition(Repetition::OPTIONAL)
                .build()?,
        );
        let root = Arc::new(
            Type::group_type_builder("j")
                .with_repetition(Repetition::OPTIONAL)
                .with_fields(vec![remainder, commit, hot, opaque])
                .build()?,
        );
        Ok(SchemaDescriptor::new(Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![root])
                .build()?,
        )))
    }

    fn source_schema(policies: &[Option<NestedSelectionPolicy>]) -> ArrowSchema {
        ArrowSchema::new(
            policies
                .iter()
                .enumerate()
                .map(|(index, policy)| {
                    let field = Field::new(
                        format!("root_{index}"),
                        DataType::Struct(Fields::empty()),
                        true,
                    );
                    match policy {
                        None => field,
                        Some(NestedSelectionPolicy::Json2) => {
                            field.with_extension_type(Json2ExtensionType::new(Arc::new(
                                JsonMetadata::new(JsonSettings::default()),
                            )))
                        }
                    }
                })
                .collect::<Vec<_>>(),
        )
    }

    fn build_projection_plan(
        cols: &ParquetReadColumns,
        parquet_schema: &SchemaDescriptor,
        policies: &[Option<NestedSelectionPolicy>],
    ) -> ProjectionMaskPlan {
        super::build_projection_plan(cols, parquet_schema, &source_schema(policies)).unwrap()
    }

    fn build_parquet_leaves_indices_with_policies(
        parquet_schema: &SchemaDescriptor,
        projection: &ParquetReadColumns,
        policies: &[Option<NestedSelectionPolicy>],
    ) -> (Vec<usize>, HashSet<usize>) {
        super::build_parquet_leaves_indices(parquet_schema, projection, &source_schema(policies))
            .unwrap()
    }
}
