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

use common_query::json_get::JsonPathSegment;
use datatypes::arrow::datatypes::Schema as ArrowSchema;
use datatypes::extension::json::{JSON2_REMAINDER_FIELD_NAME, is_json2_extension_type};
use parquet::arrow::ProjectionMask;
use parquet::basic::{ConvertedType, LogicalType, Repetition, Type as PhysicalType};
use parquet::schema::types::{ColumnDescriptor, SchemaDescriptor, Type as SchemaType};

use crate::error::Result as MitoResult;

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
        select_json2_leaves(schema, leaf_range, col, selected);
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

/// Resolves the unique non-repeated parquet leaf at the exact segmented `path`
/// (root column name first).
///
/// Returns `None` unless exactly one leaf has that path and no ancestor is repeated, so
/// the leaf's encoded rows are row-group rows. The caller proves the Arrow leaf type.
pub(crate) fn find_leaf_index(schema: &SchemaDescriptor, path: &[String]) -> Option<usize> {
    let mut leaves = schema
        .columns()
        .iter()
        .enumerate()
        .filter(|(_, column)| column.path().parts() == path);
    let (leaf, column) = leaves.next()?;
    // A duplicate path is ambiguous, so it cannot be resolved to one leaf.
    if leaves.next().is_some() {
        return None;
    }
    // A repeated ancestor would make the leaf array a list whose entries are not rows.
    if column.max_rep_level() != 0 {
        return None;
    }
    Some(leaf)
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
            select_prefix_leaves(parquet_schema_desc, leaf_range, col, &mut matched_leaves);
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

/// V2 can additionally store missing paths and object children in the remainder.
fn select_json2_leaves(
    schema: &SchemaDescriptor,
    leaf_range: Range<usize>,
    col: &ParquetReadColumn,
    selected: &mut HashSet<usize>,
) {
    let prefix_matched = select_prefix_leaves(schema, leaf_range, col, selected);
    let mut needs_remainder = false;
    for (matched, path) in prefix_matched.iter().zip(&col.nested_paths) {
        if *matched {
            needs_remainder |= path_points_to_struct(schema, col.root_index, path);
        } else if let Some(idx) = find_nearest_variant_parent(schema, col.root_index, path) {
            selected.insert(idx);
        } else {
            needs_remainder = true;
        }
    }
    if needs_remainder {
        selected.extend(find_remainder_leaves(schema, col.root_index));
    }
}

/// Selects prefix matches and returns a match flag for each requested nested path.
fn select_prefix_leaves(
    schema: &SchemaDescriptor,
    leaf_range: Range<usize>,
    col: &ParquetReadColumn,
    selected: &mut HashSet<usize>,
) -> Vec<bool> {
    let mut prefix_matched = vec![false; col.nested_paths().len()];
    for leaf_idx in leaf_range {
        let leaf_path = schema.columns()[leaf_idx].path().parts();
        let mut matched_leaf = false;
        for (path, matched) in col.nested_paths().iter().zip(&mut prefix_matched) {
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

fn json2_struct_can_continue(field: &SchemaType) -> bool {
    if !field.is_group() {
        return false;
    }
    let info = field.get_basic_info();
    info.logical_type_ref().is_none()
        && info.converted_type() == ConvertedType::NONE
        && info.has_repetition()
        && info.repetition() != Repetition::REPEATED
        && !matches!(field.get_fields(), [child] if child.get_basic_info().has_repetition()
            && child.get_basic_info().repetition() == Repetition::REPEATED)
        && !matches!(field.get_fields(), [metadata, value]
            if metadata.name() == "metadata" && value.name() == "value")
}

/// Returns whether a path can only be stored in a JSON2 v2 remainder.
///
/// `schema` must describe the complete physical file, not a projected schema. The caller
/// must also establish that the root uses the supported JSON2 v2 layout.
pub(crate) fn json_path_in_remainder_only(
    schema: &SchemaDescriptor,
    column: &str,
    path: &[JsonPathSegment],
) -> bool {
    if path.is_empty()
        || path.iter().any(|segment| {
            matches!(segment, JsonPathSegment::Key(key) if key == JSON2_REMAINDER_FIELD_NAME)
        })
    {
        return false;
    }
    let mut roots = schema
        .root_schema()
        .get_fields()
        .iter()
        .filter(|field| field.name() == column);
    let (Some(mut field), None) = (roots.next(), roots.next()) else {
        return false;
    };
    if !json2_struct_can_continue(field) {
        return false;
    }
    let mut remainders = field
        .get_fields()
        .iter()
        .filter(|field| field.name() == JSON2_REMAINDER_FIELD_NAME);
    let (Some(remainder), None) = (remainders.next(), remainders.next()) else {
        return false;
    };
    let info = remainder.get_basic_info();
    if !remainder.is_group()
        || !matches!(
            info.logical_type_ref(),
            Some(LogicalType::Variant(variant)) if variant.specification_version.is_none()
        )
        || info.converted_type() != ConvertedType::NONE
        || !info.has_repetition()
        || info.repetition() != Repetition::OPTIONAL
        || remainder.get_fields().len() != 2
    {
        return false;
    }
    for (field, name) in remainder.get_fields().iter().zip(["metadata", "value"]) {
        let info = field.get_basic_info();
        if field.name() != name
            || !field.is_primitive()
            || field.get_physical_type() != PhysicalType::BYTE_ARRAY
            || info.logical_type_ref().is_some()
            || info.converted_type() != ConvertedType::NONE
            || !info.has_repetition()
            || info.repetition() != Repetition::REQUIRED
        {
            return false;
        }
    }
    for segment in path {
        if !json2_struct_can_continue(field) {
            return false;
        }
        let JsonPathSegment::Key(name) = segment else {
            return false;
        };
        let mut children = field
            .get_fields()
            .iter()
            .filter(|field| field.name() == name);
        match (children.next(), children.next()) {
            (None, _) => return true,
            (Some(child), None) => field = child,
            _ => return false,
        }
    }
    false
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
    // Only called below a JSON2 root. JsonNativeType::Variant is stored as JSONB
    // in an unannotated Binary field. JSON2 has no separate opaque binary type
    // and its writer sets no Arrow extension on these leaves.
    matches!(
        leaf_col.physical_type(),
        PhysicalType::BYTE_ARRAY | PhysicalType::FIXED_LEN_BYTE_ARRAY
    ) && leaf_col.logical_type_ref().is_none()
        && leaf_col.converted_type() == ConvertedType::NONE
}

#[cfg(test)]
mod tests {
    use std::error::Error;
    use std::panic::resume_unwind;
    use std::sync::Arc;
    use std::thread;

    use arrow_schema::extension::{EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY};
    use bytes::Bytes;
    use datatypes::arrow::array::{ArrayRef, AsArray, BinaryArray, RecordBatch, StructArray};
    use datatypes::arrow::datatypes::{DataType, Field, Fields, Schema as ArrowSchema};
    use datatypes::extension::json::{Json2ExtensionType, JsonMetadata};
    use datatypes::json::{JSON2_MAX_STRUCTURED_DEPTH, JsonSettings};
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::ColumnSchema;
    use datatypes::types::json_type::{JsonNativeType, jsonb_to_serde_json};
    use parquet::arrow::ArrowWriter;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::basic::{LogicalType, Repetition, VariantType};
    use parquet::errors::ParquetError;
    use parquet::schema::types::Type;
    use serde_json::json;

    use super::*;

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

    fn round_trip_projection(
        field: Field,
        array: ArrayRef,
        paths: Vec<ParquetNestedPath>,
    ) -> Result<RecordBatch, Box<dyn Error + Send + Sync>> {
        let batch = RecordBatch::try_new(Arc::new(ArrowSchema::new(vec![field])), vec![array])?;
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None)?;
        writer.write(&batch)?;
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(writer.into_inner()?))?;
        let projection = ParquetReadColumns::from_deduped(vec![
            ParquetReadColumn::new(0).with_nested_paths(paths),
        ]);
        let plan =
            super::build_projection_plan(&projection, reader.parquet_schema(), reader.schema())?;
        assert_eq!(plan.projected_root_presence, [true]);
        Ok(reader
            .with_projection(plan.mask)
            .build()?
            .next()
            .ok_or("missing batch")??)
    }

    #[test]
    fn test_json2_variant_parent_round_trip() -> Result<(), Box<dyn Error + Send + Sync>> {
        // Match the runtime's 8 MiB stack for the recursive Arrow and Parquet calls
        // at the JSON2 depth limit in debug builds.
        thread::Builder::new()
            .stack_size(8 * 1024 * 1024)
            .spawn(check_json2_variant_parent)?
            .join()
            .unwrap_or_else(|panic| resume_unwind(panic))
    }

    fn check_json2_variant_parent() -> Result<(), Box<dyn Error + Send + Sync>> {
        // At the depth limit the object is encoded as one JSONB leaf in both layouts.
        let payload = json!({"leaf": 42});
        let mut value = payload.clone();
        let mut path = vec!["j".to_string()];
        for _ in 0..JSON2_MAX_STRUCTURED_DEPTH {
            value = json!({"a": value});
            path.push("a".to_string());
        }
        path.push("leaf".to_string());

        for metadata in [
            JsonMetadata::new_v1(JsonSettings::default()),
            JsonMetadata::new(JsonSettings::new_v2()),
        ] {
            let is_v2 = metadata.is_version_2();
            let encoded = metadata.json_settings().encode(value.clone())?;
            let extension = Json2ExtensionType::new(Arc::new(metadata));
            let mut column =
                ColumnSchema::new("j", ConcreteDataType::json2(JsonNativeType::object()), true);
            column.with_extension_type(&extension);
            let mut builder = column.create_mutable_vector_for_write(1);
            builder.try_push_value_ref(&encoded.as_value_ref())?;
            let array = builder.to_vector().to_arrow_array();
            assert_eq!(
                array
                    .as_struct()
                    .column_by_name(JSON2_REMAINDER_FIELD_NAME)
                    .is_some(),
                is_v2
            );
            let field =
                Field::new("j", array.data_type().clone(), true).with_extension_type(extension);

            let batch = round_trip_projection(field, array, vec![path.clone()])?;
            // The Variant contains the entire subtree, so we can skip the v2 remainder.
            let mut current = batch.column(0);
            for _ in 0..JSON2_MAX_STRUCTURED_DEPTH {
                let parent = current.as_struct();
                assert_eq!(parent.num_columns(), 1);
                assert_eq!(parent.fields()[0].extension_type_name(), None);
                current = &parent["a"];
            }
            assert_eq!(
                jsonb_to_serde_json(current.as_binary::<i32>().value(0))?,
                payload
            );
        }
        Ok(())
    }

    #[test]
    fn test_opaque_binary_round_trip() -> Result<(), Box<dyn Error + Send + Sync>> {
        let plain = Field::new("plain", DataType::Binary, true);
        let tagged = Field::new("tagged", DataType::Binary, true).with_metadata(
            [
                (EXTENSION_TYPE_NAME_KEY.into(), "test.opaque".into()),
                (EXTENSION_TYPE_METADATA_KEY.into(), "opaque".into()),
            ]
            .into(),
        );
        let bytes: ArrayRef = Arc::new(BinaryArray::from_vec(vec![b"raw"]));
        let array = Arc::new(StructArray::from(vec![
            (Arc::new(plain), bytes.clone()),
            (Arc::new(tagged.clone()), bytes),
        ])) as ArrayRef;
        let field = Field::new("j", array.data_type().clone(), true);
        let paths = vec![
            vec!["j".into(), "plain".into(), "leaf".into()],
            vec!["j".into(), "tagged".into()],
        ];
        let batch = round_trip_projection(field, array, paths)?;
        // A plain Struct has no Variant fallback. Only the directly selected field survives.
        let projected = batch.column(0).as_struct();
        assert_eq!(projected.num_columns(), 1);
        assert_eq!(projected.fields()[0].as_ref(), &tagged);
        Ok(())
    }

    #[test]
    fn test_json_path_in_remainder_only() -> Result<(), ParquetError> {
        let schema = build_test_v2_schema()?;
        let keys = |path: &[&str]| {
            path.iter()
                .map(|key| JsonPathSegment::Key((*key).to_string()))
                .collect::<Vec<_>>()
        };
        for path in [&["missing"][..], &["commit", "nope"][..]] {
            assert!(
                json_path_in_remainder_only(&schema, "j", &keys(path)),
                "{path:?}"
            );
        }
        for path in [
            &[][..],
            &["hot"][..],
            &["hot", "leaf"][..],
            &["commit"][..],
            &["commit", "operation"][..],
            &[JSON2_REMAINDER_FIELD_NAME][..],
            &["missing", JSON2_REMAINDER_FIELD_NAME][..],
        ] {
            assert!(
                !json_path_in_remainder_only(&schema, "j", &keys(path)),
                "{path:?}"
            );
        }
        assert!(json_path_in_remainder_only(
            &schema,
            "j",
            &keys(&["opaque", "leaf"]),
        ));
        let variant_schema = test_schema_with_v2_root("optional binary opaque;")?;
        assert!(!json_path_in_remainder_only(
            &variant_schema,
            "j",
            &keys(&["opaque", "leaf"]),
        ));
        assert!(!json_path_in_remainder_only(
            &schema,
            "missing",
            &keys(&["missing"])
        ));
        for path in [
            vec![
                JsonPathSegment::Key("missing".into()),
                JsonPathSegment::Array,
            ],
            vec![
                JsonPathSegment::Key("commit".into()),
                JsonPathSegment::Key("missing".into()),
                JsonPathSegment::Array,
                JsonPathSegment::Key("name".into()),
            ],
        ] {
            assert!(json_path_in_remainder_only(&schema, "j", &path), "{path:?}");
        }
        assert!(!json_path_in_remainder_only(
            &schema,
            "j",
            &[
                JsonPathSegment::Key("commit".into()),
                JsonPathSegment::Array
            ],
        ));
        assert!(!json_path_in_remainder_only(
            &schema,
            "j",
            &[JsonPathSegment::Array]
        ));
        Ok(())
    }

    #[test]
    fn test_json_path_in_remainder_only_with_json2_writer_schema() -> Result<(), ParquetError> {
        let settings = JsonSettings::default();
        let json_field = Field::new(
            "j",
            datatypes::vectors::json::json2_physical_data_type(&settings),
            true,
        )
        .with_extension_type(Json2ExtensionType::new(Arc::new(JsonMetadata::new(
            settings,
        ))));
        let arrow = ArrowSchema::new(vec![json_field]);
        let schema = parquet::arrow::ArrowSchemaConverter::new().convert(&arrow)?;
        assert!(json_path_in_remainder_only(
            &schema,
            "j",
            &[JsonPathSegment::Key("missing".into())],
        ));
        Ok(())
    }

    #[test]
    fn test_json_path_in_remainder_only_rejects_unsafe_ancestors() -> Result<(), ParquetError> {
        let parquet = test_schema_with_v2_root(
            "optional group events (LIST) { repeated group list { optional int64 element; } }\n\
             optional group old_list (LIST) { repeated int64 item; }\n\
             optional group implicit_list { repeated int64 item; }\n\
             repeated group repeated_object { optional int64 x; }\n\
             optional group variant (VARIANT) { required binary metadata; required binary value; }\n\
             optional group unannotated_variant { required binary metadata; required binary value; }\n\
             optional group mapping (MAP) { repeated group key_value { required binary key (UTF8); optional int64 value; } }\n\
             optional group duplicate { optional int64 a; }\n\
             optional group duplicate { optional int64 b; }\n\
             optional group nested_duplicate { optional int64 child; optional int64 child; }",
        )?;
        for prefix in [
            "events",
            "old_list",
            "implicit_list",
            "repeated_object",
            "variant",
            "unannotated_variant",
            "mapping",
            "duplicate",
        ] {
            assert!(!json_path_in_remainder_only(
                &parquet,
                "j",
                &[JsonPathSegment::Key(prefix.into())]
            ));
            assert!(
                !json_path_in_remainder_only(
                    &parquet,
                    "j",
                    &[
                        JsonPathSegment::Key(prefix.into()),
                        JsonPathSegment::Key("missing".into()),
                    ]
                ),
                "{prefix}"
            );
        }
        for prefix in ["events", "old_list", "implicit_list", "repeated_object"] {
            assert!(
                !json_path_in_remainder_only(
                    &parquet,
                    "j",
                    &[JsonPathSegment::Key(prefix.into()), JsonPathSegment::Array]
                ),
                "{prefix}"
            );
        }
        assert!(!json_path_in_remainder_only(
            &parquet,
            "j",
            &[
                JsonPathSegment::Key("unannotated_variant".into()),
                JsonPathSegment::Key("metadata".into()),
                JsonPathSegment::Key("missing".into()),
            ],
        ));
        assert!(!json_path_in_remainder_only(
            &parquet,
            "j",
            &[
                JsonPathSegment::Key("nested_duplicate".into()),
                JsonPathSegment::Key("child".into()),
                JsonPathSegment::Key("missing".into()),
            ],
        ));
        Ok(())
    }

    #[test]
    fn test_json_path_in_remainder_only_rejects_unsupported_layouts() -> Result<(), ParquetError> {
        let schema = |fields: &str| {
            parquet::schema::parser::parse_message_type(&format!("message schema {{ {fields} }}"))
                .map(|schema| SchemaDescriptor::new(Arc::new(schema)))
        };
        let root = |fields: &str| format!("optional group j {{ {fields} }}");
        let remainder = format!(
            "optional group {JSON2_REMAINDER_FIELD_NAME} (VARIANT) {{ required binary metadata; required binary value; }}"
        );
        let path = [JsonPathSegment::Key("missing".into())];
        for fields in [
            root("optional int64 legacy;"),
            "optional binary j;".into(),
            format!("repeated group j {{ {remainder} }}"),
            root(&format!("{remainder} {remainder}")),
            root(&format!("optional binary {JSON2_REMAINDER_FIELD_NAME};")),
            root(&format!(
                "optional group {JSON2_REMAINDER_FIELD_NAME} {{ required binary metadata; required binary value; }}"
            )),
            root(&format!(
                "optional group {JSON2_REMAINDER_FIELD_NAME} (VARIANT) {{ required binary metadata; required binary value; optional int64 typed_value; }}"
            )),
            root(&format!(
                "optional group {JSON2_REMAINDER_FIELD_NAME} (VARIANT) {{ required int64 metadata; required binary value; }}"
            )),
            root(&format!(
                "optional group {JSON2_REMAINDER_FIELD_NAME} (VARIANT) {{ required binary value; required binary metadata; }}"
            )),
            root(&format!(
                "optional group {JSON2_REMAINDER_FIELD_NAME} (VARIANT) {{ optional binary metadata; required binary value; }}"
            )),
            root(&format!(
                "required group {JSON2_REMAINDER_FIELD_NAME} (VARIANT) {{ required binary metadata; required binary value; }}"
            )),
            format!("{} {}", root(&remainder), root(&remainder)),
        ] {
            assert!(
                !json_path_in_remainder_only(&schema(&fields)?, "j", &path),
                "{fields}"
            );
        }
        Ok(())
    }

    fn test_schema_with_v2_root(fields: &str) -> Result<SchemaDescriptor, ParquetError> {
        let schema = parquet::schema::parser::parse_message_type(&format!(
            "message schema {{ optional group j {{\n\
             optional group {JSON2_REMAINDER_FIELD_NAME} (VARIANT) {{ required binary metadata; required binary value; }}\n\
             {fields} }} }}"
        ))?;
        Ok(SchemaDescriptor::new(Arc::new(schema)))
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

    #[test]
    fn test_find_leaf_index_rejects_duplicate_and_repeated_paths() {
        use parquet::schema::parser::parse_message_type;

        let schema = SchemaDescriptor::new(Arc::new(
            parse_message_type(
                r#"
                message schema {
                  required group j {
                    required int64 a;
                    required int64 a;
                    required int64 k;
                    repeated int64 r;
                    repeated group l {
                      required int64 v;
                    }
                  }
                  optional binary host (UTF8);
                }
                "#,
            )
            .unwrap(),
        ));

        assert_eq!(Some(5), find_leaf_index(&schema, &["host".into()]));
        assert_eq!(None, find_leaf_index(&schema, &[]));
        assert_eq!(
            None,
            find_leaf_index(&schema, &["j".to_string(), "a".to_string()])
        );
        assert_eq!(
            Some(2),
            find_leaf_index(&schema, &["j".to_string(), "k".to_string()])
        );
        assert_eq!(
            None,
            find_leaf_index(&schema, &["j".to_string(), "r".to_string()])
        );
        assert_eq!(
            None,
            find_leaf_index(
                &schema,
                &["j".to_string(), "l".to_string(), "v".to_string()]
            )
        );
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
        let root = Arc::new(
            Type::group_type_builder("j")
                .with_repetition(Repetition::OPTIONAL)
                .with_fields(vec![remainder, commit, hot])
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
