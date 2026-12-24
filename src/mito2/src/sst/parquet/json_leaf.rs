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

//! File-local bindings for proven JSON2 object leaf accesses.
//!
//! A query evaluates a materialized JSON2 path through `json_get`. For a flat V2 file whose
//! physical layout stores that path as one scalar leaf and whose read projection preserves
//! the path with the same value and NULL semantics, the `json_get` subtree is equivalent to
//! reading that leaf column directly. The binding rewrites such subtrees to conflict-free
//! internal column names once per file so row-group pruning and prefiltering can share the
//! ordinary column machinery.

use std::collections::HashMap;

use api::v1::SemanticType;
use arrow_schema::extension::ExtensionType;
use common_query::json_get;
use datafusion_common::Column;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_expr::Expr;
use datatypes::arrow::array::{ArrayRef, StructArray};
use datatypes::arrow::compute::cast;
use datatypes::arrow::datatypes::{DataType as ArrowDataType, Field, SchemaRef};
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::extension::json::{
    JSON2_REMAINDER_FIELD_NAME, Json2PhysicalLayout, is_json2_extension_type, json2_remainder_field,
};
use datatypes::types::json_type::JsonNativeType;
use datatypes::vectors::json::array::JsonArray;
use parquet::schema::types::SchemaDescriptor;
use parquet::variant::VariantType;
use store_api::metadata::{ColumnMetadata, RegionMetadata, RegionMetadataRef};
use store_api::storage::ColumnId;
use table::predicate::Predicate;

use crate::sst::parquet::flat_format::FlatReadFormat;
use crate::sst::parquet::read_columns::find_json_leaf_index;

const JSON_LEAF_BINDINGS_CACHE_MARKER: &str = "json-leaf-bindings:v1";

/// The physical source proving one bound JSON2 path.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum JsonBindingSource {
    /// A materialized scalar leaf, also usable for row-group pruning.
    Expanded { leaf_index: usize },
    /// A remainder-only path, usable only by the prefilter pass.
    Remainder {
        metadata_leaf_index: usize,
        value_leaf_index: usize,
        intermediate_type: Option<ArrowDataType>,
    },
}

/// One proven JSON2 path access bound to a file-local synthetic column.
#[derive(Debug, Clone)]
pub(crate) struct JsonBinding {
    /// Internal column name that replaces the equivalent `json_get` subtree.
    synthetic_name: String,
    /// Name of the JSON2 root column.
    root_column_name: String,
    /// Metadata id of the JSON2 root column.
    root_column_id: ColumnId,
    /// Exact object path segments below the root column.
    path: Vec<String>,
    /// Arrow type of the rewritten `json_get` result.
    output_type: ArrowDataType,
    /// Physical source backing the rewritten column.
    source: JsonBindingSource,
}

impl JsonBinding {
    pub(crate) fn source(&self) -> &JsonBindingSource {
        &self.source
    }

    pub(crate) fn root_column_name(&self) -> &str {
        &self.root_column_name
    }

    pub(crate) fn root_column_id(&self) -> ColumnId {
        self.root_column_id
    }

    pub(crate) fn column_type(&self) -> &ArrowDataType {
        &self.output_type
    }

    pub(crate) fn expanded_leaf_index(&self) -> Option<usize> {
        match self.source {
            JsonBindingSource::Expanded { leaf_index } => Some(leaf_index),
            JsonBindingSource::Remainder { .. } => None,
        }
    }

    /// Fetches the bound value from a prefilter batch.
    pub(crate) fn array_in_batch(&self, batch: &RecordBatch) -> Option<ArrayRef> {
        let (root_idx, _) = batch.schema().column_with_name(&self.root_column_name)?;
        match &self.source {
            JsonBindingSource::Expanded { .. } => {
                let mut array = batch.column(root_idx).clone();
                for segment in &self.path {
                    let structs = array.as_any().downcast_ref::<StructArray>()?;
                    array = structs.column_by_name(segment)?.clone();
                }
                if array.data_type() == &self.output_type {
                    return Some(array);
                }
                if is_string_type(array.data_type())
                    && normalize_json_string_type(array.data_type()) == self.output_type
                {
                    return cast(array.as_ref(), &self.output_type).ok();
                }
                None
            }
            JsonBindingSource::Remainder {
                intermediate_type, ..
            } => {
                let root = batch.column(root_idx);
                let extracted = match intermediate_type {
                    Some(intermediate_type) => {
                        let intermediate = JsonArray::from(root)
                            .project_remainder_path(&self.path, intermediate_type)
                            .ok()?;
                        JsonArray::from(&intermediate)
                            .project_to(&self.output_type)
                            .ok()?
                    }
                    None => JsonArray::from(root)
                        .project_remainder_path(&self.path, &self.output_type)
                        .ok()?,
                };
                (extracted.data_type() == &self.output_type).then_some(extracted)
            }
        }
    }

    pub(crate) fn append_leaf_indices(&self, out: &mut Vec<usize>) {
        match self.source {
            JsonBindingSource::Expanded { leaf_index } => out.push(leaf_index),
            JsonBindingSource::Remainder {
                metadata_leaf_index,
                value_leaf_index,
                ..
            } => {
                out.push(metadata_leaf_index);
                out.push(value_leaf_index);
            }
        }
    }

    fn cache_key(&self) -> String {
        format!(
            "json-leaf-binding:{}:{}:{:?}:{}:{:?}:{}",
            self.root_column_id,
            self.root_column_name,
            self.path,
            self.expanded_leaf_index().unwrap_or_default(),
            self.output_type,
            self.synthetic_name
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct JsonBindingKey {
    root_column_id: ColumnId,
    path: Vec<String>,
    output_type: ArrowDataType,
    source: JsonBindingSource,
}

/// File-local collection of proven JSON2 bindings.
#[derive(Debug, Clone, Default)]
pub(crate) struct JsonLeafBindings {
    bindings: Vec<JsonBinding>,
    by_name: HashMap<String, usize>,
    by_key: HashMap<JsonBindingKey, usize>,
    next_name: usize,
}

impl JsonLeafBindings {
    pub(crate) fn is_empty(&self) -> bool {
        self.bindings.is_empty()
    }

    pub(crate) fn by_name(&self, name: &str) -> Option<&JsonBinding> {
        self.by_name
            .get(name)
            .and_then(|index| self.bindings.get(*index))
    }

    /// Returns the schema fields appended to a pruning schema for expanded leaves.
    pub(crate) fn schema_fields(&self) -> Vec<Field> {
        self.bindings
            .iter()
            .filter(|binding| binding.expanded_leaf_index().is_some())
            .map(|binding| Field::new(&binding.synthetic_name, binding.output_type.clone(), true))
            .collect()
    }

    /// Adds binding descriptors that keep cached pruning results of bound predicates apart.
    pub(crate) fn extend_cache_key(&self, keys: &mut Vec<String>) {
        keys.push(JSON_LEAF_BINDINGS_CACHE_MARKER.to_string());
        let mut binding_keys = self
            .bindings
            .iter()
            .filter(|binding| binding.expanded_leaf_index().is_some())
            .map(JsonBinding::cache_key)
            .collect::<Vec<_>>();
        binding_keys.sort();
        keys.extend(binding_keys);
    }
}

/// A predicate whose equivalent JSON2 accesses are bound, with the bindings it uses.
pub(crate) struct BoundJsonLeafPredicate {
    pub(crate) predicate: Predicate,
    pub(crate) bindings: JsonLeafBindings,
}

/// Rewrites `predicate` into a file-local expanded-leaf bound predicate.
pub(crate) fn bind_json_leaf_predicate(
    predicate: &Predicate,
    sst_meta: &RegionMetadataRef,
    expected_meta: Option<&RegionMetadata>,
    read_format: &FlatReadFormat,
    parquet_schema: &SchemaDescriptor,
) -> Option<BoundJsonLeafPredicate> {
    if !predicate_has_json_get(predicate) || !read_format.batch_has_raw_pk_columns() {
        return None;
    }
    let mut bindings = JsonLeafBindings::default();
    let predicate = rewrite_predicate(
        predicate,
        &mut bindings,
        JsonBindingMode::Expanded,
        sst_meta,
        expected_meta,
        read_format,
        parquet_schema,
    )?;
    Some(BoundJsonLeafPredicate {
        predicate,
        bindings,
    })
}

/// Appends remainder-only bindings to `bindings` for the remaining `json_get` subtrees.
pub(crate) fn bind_json_remainder_predicate(
    predicate: &Predicate,
    bindings: &mut JsonLeafBindings,
    sst_meta: &RegionMetadataRef,
    expected_meta: Option<&RegionMetadata>,
    read_format: &FlatReadFormat,
    parquet_schema: &SchemaDescriptor,
) -> Option<Predicate> {
    if !predicate_has_json_get(predicate) || !read_format.batch_has_raw_pk_columns() {
        return None;
    }
    rewrite_predicate(
        predicate,
        bindings,
        JsonBindingMode::Remainder,
        sst_meta,
        expected_meta,
        read_format,
        parquet_schema,
    )
}

fn predicate_has_json_get(predicate: &Predicate) -> bool {
    predicate.exprs().iter().any(|expr| {
        expr.exists(|node| {
            Ok(matches!(
                node,
                Expr::ScalarFunction(function) if function.func.name() == json_get::NAME
            ))
        })
        .unwrap_or(false)
    })
}

#[allow(clippy::too_many_arguments)]
fn rewrite_predicate(
    predicate: &Predicate,
    bindings: &mut JsonLeafBindings,
    mode: JsonBindingMode,
    sst_meta: &RegionMetadataRef,
    expected_meta: Option<&RegionMetadata>,
    read_format: &FlatReadFormat,
    parquet_schema: &SchemaDescriptor,
) -> Option<Predicate> {
    let arrow_schema = read_format.arrow_schema();
    let mut builder = JsonBindingBuilder {
        sst_meta,
        expected_meta,
        read_format,
        arrow_schema,
        parquet_schema,
        bindings,
        mode,
    };
    let mut changed = false;
    let mut exprs = Vec::with_capacity(predicate.exprs().len());
    for expr in predicate.exprs() {
        let transformed = expr
            .clone()
            .transform_down(|node| {
                if let Some(bound) = builder.bind_expr(&node) {
                    changed = true;
                    Ok(Transformed::new(bound, true, TreeNodeRecursion::Jump))
                } else {
                    Ok(Transformed::no(node))
                }
            })
            .ok()?;
        changed |= transformed.transformed;
        exprs.push(transformed.data);
    }
    if !changed {
        return None;
    }
    Some(Predicate::with_dyn_filters(
        exprs,
        predicate.dyn_filters().as_ref().clone(),
    ))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum JsonBindingMode {
    Expanded,
    Remainder,
}

struct JsonGetRoot {
    root_name: String,
    path: Vec<String>,
    return_type: ArrowDataType,
    root_column_id: ColumnId,
    root_index: usize,
}

fn resolve_json_get_root(
    expr: &Expr,
    sst_meta: &RegionMetadataRef,
    expected_meta: Option<&RegionMetadata>,
    arrow_schema: &SchemaRef,
    parquet_schema: &SchemaDescriptor,
) -> Option<JsonGetRoot> {
    let Expr::ScalarFunction(function) = expr else {
        return None;
    };
    if function.func.name() != json_get::NAME {
        return None;
    }

    let (root_name, path, return_type) = parse_json_get_call(function)?;
    let column = root_column(sst_meta, expected_meta, &root_name)?;
    if column.semantic_type != SemanticType::Field || !column.column_schema.data_type.is_json2() {
        return None;
    }
    let root_column_id = column.column_id;

    let (root_index, root_field) = arrow_schema.column_with_name(&root_name)?;
    if parquet_schema
        .root_schema()
        .get_fields()
        .get(root_index)?
        .name()
        != root_name
    {
        return None;
    }
    if !is_json2_extension_type(root_field)
        || !Json2PhysicalLayout::try_from_root(root_field)
            .ok()?
            .is_version_2()
    {
        return None;
    }
    Some(JsonGetRoot {
        root_name,
        path,
        return_type,
        root_column_id,
        root_index,
    })
}

struct JsonBindingBuilder<'a> {
    sst_meta: &'a RegionMetadataRef,
    expected_meta: Option<&'a RegionMetadata>,
    read_format: &'a FlatReadFormat,
    arrow_schema: &'a SchemaRef,
    parquet_schema: &'a SchemaDescriptor,
    bindings: &'a mut JsonLeafBindings,
    mode: JsonBindingMode,
}

impl JsonBindingBuilder<'_> {
    fn bind_expr(&mut self, expr: &Expr) -> Option<Expr> {
        let call = resolve_json_get_root(
            expr,
            self.sst_meta,
            self.expected_meta,
            self.arrow_schema,
            self.parquet_schema,
        )?;
        let (output_type, source) = match self.mode {
            JsonBindingMode::Expanded => self.prove_expanded(&call)?,
            JsonBindingMode::Remainder => self.prove_remainder(&call)?,
        };
        let key = JsonBindingKey {
            root_column_id: call.root_column_id,
            path: call.path.clone(),
            output_type: output_type.clone(),
            source: source.clone(),
        };
        let index = if let Some(&index) = self.bindings.by_key.get(&key) {
            index
        } else {
            let synthetic_name = self.allocate_name();
            let index = self.bindings.bindings.len();
            self.bindings.by_name.insert(synthetic_name.clone(), index);
            self.bindings.by_key.insert(key, index);
            self.bindings.bindings.push(JsonBinding {
                synthetic_name,
                root_column_name: call.root_name,
                root_column_id: call.root_column_id,
                path: call.path,
                output_type,
                source,
            });
            index
        };
        let binding = self.bindings.bindings.get(index)?;
        Some(Expr::Column(Column::from_name(
            binding.synthetic_name.clone(),
        )))
    }

    fn allocate_name(&mut self) -> String {
        loop {
            let candidate = format!("__json_leaf_{}", self.bindings.next_name);
            self.bindings.next_name += 1;
            if self.bindings.by_name.contains_key(&candidate) {
                continue;
            }
            if self.arrow_schema.column_with_name(&candidate).is_some() {
                continue;
            }
            if self.sst_meta.column_by_name(&candidate).is_some() {
                continue;
            }
            if self
                .expected_meta
                .is_some_and(|meta| meta.column_by_name(&candidate).is_some())
            {
                continue;
            }
            if self
                .parquet_schema
                .root_schema()
                .get_fields()
                .iter()
                .any(|field| field.name() == candidate)
            {
                continue;
            }
            return candidate;
        }
    }

    fn prove_expanded(&self, call: &JsonGetRoot) -> Option<(ArrowDataType, JsonBindingSource)> {
        let (_, root_field) = self.arrow_schema.column_with_name(&call.root_name)?;
        let leaf_field = resolve_leaf_field(root_field, &call.path)?;
        let raw_leaf_type = leaf_field.data_type();
        if !JsonNativeType::try_from(raw_leaf_type)
            .ok()
            .is_some_and(|native| native.is_primitive())
        {
            return None;
        }
        let leaf_type = normalize_json_string_type(raw_leaf_type);
        if leaf_type != call.return_type {
            return None;
        }

        let target = self
            .read_format
            .json_target_types()
            .get(&call.root_column_id);
        if !leaf_matches_read_target(target, &call.path, &leaf_type) {
            return None;
        }

        let mut full_path = Vec::with_capacity(call.path.len() + 1);
        full_path.push(call.root_name.clone());
        full_path.extend(call.path.iter().cloned());
        let leaf_index = find_json_leaf_index(self.parquet_schema, &full_path)?;
        Some((leaf_type, JsonBindingSource::Expanded { leaf_index }))
    }

    fn prove_remainder(&self, call: &JsonGetRoot) -> Option<(ArrowDataType, JsonBindingSource)> {
        let output_type = call.return_type.clone();
        if !JsonNativeType::try_from(&output_type)
            .ok()
            .is_some_and(|native| native.is_primitive())
        {
            return None;
        }
        let target = self
            .read_format
            .json_target_types()
            .get(&call.root_column_id)?;
        let intermediate_type = match target {
            JsonNativeType::Variant => None,
            JsonNativeType::Object(_) => {
                let mut current = target;
                for segment in &call.path {
                    let JsonNativeType::Object(fields) = current else {
                        return None;
                    };
                    let child = fields.get(segment)?;
                    current = child;
                }
                if !current.is_primitive() {
                    return None;
                }
                Some(normalize_json_string_type(&current.as_arrow_type()))
            }
            _ => return None,
        };

        if self
            .arrow_schema
            .fields()
            .iter()
            .filter(|field| field.name() == &call.root_name)
            .count()
            != 1
        {
            return None;
        }
        let (_, root_field) = self.arrow_schema.column_with_name(&call.root_name)?;
        let ArrowDataType::Struct(root_fields) = root_field.data_type() else {
            return None;
        };
        if root_fields
            .iter()
            .filter(|field| field.name() == JSON2_REMAINDER_FIELD_NAME)
            .count()
            != 1
        {
            return None;
        }
        let remainder = json2_remainder_field(root_field).ok()??;
        if !is_variant_field(remainder) {
            return None;
        }
        prove_arrow_remainder_path(root_field, &call.path)?;
        let (metadata_leaf_index, value_leaf_index) = prove_parquet_remainder_path(
            self.parquet_schema,
            call.root_index,
            &call.root_name,
            &call.path,
        )?;

        Some((
            output_type,
            JsonBindingSource::Remainder {
                metadata_leaf_index,
                value_leaf_index,
                intermediate_type,
            },
        ))
    }
}

fn prove_arrow_remainder_path(root_field: &Field, path: &[String]) -> Option<()> {
    let mut field = root_field;
    let mut missing = false;
    for (index, segment) in path.iter().enumerate() {
        if segment == JSON2_REMAINDER_FIELD_NAME {
            return None;
        }
        if missing {
            break;
        }
        let ArrowDataType::Struct(fields) = field.data_type() else {
            return None;
        };
        let mut matches = fields.iter().filter(|child| child.name() == segment);
        match (matches.next(), matches.next()) {
            (None, _) => missing = true,
            (Some(_), Some(_)) => return None,
            (Some(child), None) => {
                if is_variant_field(child) {
                    return None;
                }
                if index + 1 == path.len() {
                    return None;
                }
                if child.extension_type_name().is_some() {
                    return None;
                }
                if !matches!(child.data_type(), ArrowDataType::Struct(_)) {
                    return None;
                }
                field = child;
            }
        }
    }
    missing.then_some(())
}

fn prove_parquet_remainder_path(
    parquet_schema: &SchemaDescriptor,
    root_index: usize,
    root_name: &str,
    path: &[String],
) -> Option<(usize, usize)> {
    let root_fields = parquet_schema.root_schema().get_fields();
    if root_fields
        .iter()
        .filter(|field| field.name() == root_name)
        .count()
        != 1
    {
        return None;
    }
    let root = root_fields.get(root_index)?;
    if root.name() != root_name || !root.is_group() {
        return None;
    }

    let mut field = root;
    let mut missing = false;
    for (index, segment) in path.iter().enumerate() {
        if segment == JSON2_REMAINDER_FIELD_NAME {
            return None;
        }
        if missing {
            break;
        }
        if !field.is_group() {
            return None;
        }
        let mut matches = field
            .get_fields()
            .iter()
            .filter(|child| child.name() == segment);
        match (matches.next(), matches.next()) {
            (None, _) => missing = true,
            (Some(_), Some(_)) => return None,
            (Some(child), None) => {
                if index + 1 == path.len() {
                    return None;
                }
                if !child.is_group() {
                    return None;
                }
                field = child;
            }
        }
    }
    if !missing {
        return None;
    }

    let mut remainders = root
        .get_fields()
        .iter()
        .filter(|child| child.name() == JSON2_REMAINDER_FIELD_NAME);
    let remainder = remainders.next()?;
    if remainders.next().is_some() || !remainder.is_group() {
        return None;
    }
    let children = remainder.get_fields();
    if children.len() != 2
        || children[0].name() != "metadata"
        || children[1].name() != "value"
        || children.iter().any(|child| {
            child.is_group()
                || !matches!(
                    child.get_physical_type(),
                    parquet::basic::Type::BYTE_ARRAY | parquet::basic::Type::FIXED_LEN_BYTE_ARRAY
                )
                || child.get_basic_info().logical_type_ref().is_some()
                || child.get_basic_info().converted_type() != parquet::basic::ConvertedType::NONE
        })
    {
        return None;
    }

    let metadata_path = [
        root_name.to_string(),
        JSON2_REMAINDER_FIELD_NAME.to_string(),
        "metadata".to_string(),
    ];
    let value_path = [
        root_name.to_string(),
        JSON2_REMAINDER_FIELD_NAME.to_string(),
        "value".to_string(),
    ];
    let metadata_leaf_index = find_json_leaf_index(parquet_schema, &metadata_path)?;
    let value_leaf_index = find_json_leaf_index(parquet_schema, &value_path)?;
    (metadata_leaf_index != value_leaf_index).then_some((metadata_leaf_index, value_leaf_index))
}

fn parse_json_get_call(
    function: &datafusion_expr::expr::ScalarFunction,
) -> Option<(String, Vec<String>, ArrowDataType)> {
    let [root_arg, path_arg, rest @ ..] = function.args.as_slice() else {
        return None;
    };
    if rest.len() > 1 {
        return None;
    }
    let Expr::Column(column) = root_arg else {
        return None;
    };
    let path_literal = path_arg.as_literal()?.try_as_str()??;
    let path = json_get::json_object_path(path_literal).ok().flatten()?;
    if path.is_empty()
        || path
            .iter()
            .any(|segment| segment == JSON2_REMAINDER_FIELD_NAME)
    {
        return None;
    }
    let return_type = match rest.first() {
        Some(type_arg) => {
            let literal = type_arg.as_literal()?;
            normalize_json_string_type(&literal.data_type())
        }
        None => ArrowDataType::Utf8View,
    };
    Some((column.name.clone(), path, return_type))
}

fn normalize_json_string_type(data_type: &ArrowDataType) -> ArrowDataType {
    match data_type {
        ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 => ArrowDataType::Utf8View,
        data_type => data_type.clone(),
    }
}

fn is_string_type(data_type: &ArrowDataType) -> bool {
    matches!(
        data_type,
        ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 | ArrowDataType::Utf8View
    )
}

fn resolve_leaf_field<'a>(root_field: &'a Field, path: &[String]) -> Option<&'a Field> {
    let mut field = root_field;
    let mut data_type = root_field.data_type();
    for segment in path {
        if segment == JSON2_REMAINDER_FIELD_NAME || is_variant_field(field) {
            return None;
        }
        let ArrowDataType::Struct(fields) = data_type else {
            return None;
        };
        let mut children = fields.iter().filter(|child| child.name() == segment);
        let child = children.next()?;
        if children.next().is_some() || is_variant_field(child) {
            return None;
        }
        field = child;
        data_type = child.data_type();
    }
    if is_variant_field(field) {
        return None;
    }
    Some(field)
}

fn is_variant_field(field: &Field) -> bool {
    field.extension_type_name() == Some(VariantType::NAME)
}

fn leaf_matches_read_target(
    target: Option<&JsonNativeType>,
    path: &[String],
    leaf_type: &ArrowDataType,
) -> bool {
    match target {
        None | Some(JsonNativeType::Variant) => true,
        Some(target @ JsonNativeType::Object(_)) => {
            let mut current = target;
            for segment in path {
                let JsonNativeType::Object(fields) = current else {
                    return false;
                };
                let Some(child) = fields.get(segment) else {
                    return false;
                };
                current = child;
            }
            current.is_primitive()
                && normalize_json_string_type(&current.as_arrow_type()) == *leaf_type
        }
        Some(_) => false,
    }
}

fn root_column<'a>(
    sst_meta: &'a RegionMetadataRef,
    expected_meta: Option<&'a RegionMetadata>,
    column_name: &str,
) -> Option<&'a ColumnMetadata> {
    match expected_meta {
        Some(meta) => {
            let column = meta.column_by_name(column_name)?;
            let sst_column = sst_meta.column_by_id(column.column_id)?;
            if sst_column.column_schema.name != column_name
                || sst_column.semantic_type != column.semantic_type
                || sst_column.column_schema.data_type != column.column_schema.data_type
            {
                return None;
            }
            Some(column)
        }
        None => sst_meta.column_by_name(column_name),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datatypes::arrow::datatypes::{DataType, Fields};
    use datatypes::extension::json::Json2ExtensionType;
    use parquet::basic::{LogicalType, Repetition, Type as PhysicalType, VariantType};
    use parquet::schema::types::Type;

    use super::*;

    fn variant_remainder_field() -> Field {
        Field::new_struct(
            JSON2_REMAINDER_FIELD_NAME,
            [
                Arc::new(Field::new("metadata", DataType::BinaryView, false)),
                Arc::new(Field::new("value", DataType::BinaryView, false)),
            ],
            true,
        )
        .with_extension_type(VariantType)
    }

    fn v2_root(fields: Vec<Field>) -> Field {
        Field::new_struct("j", fields, true).with_extension_type(Json2ExtensionType::default())
    }

    fn path(segments: &[&str]) -> Vec<String> {
        segments.iter().map(|segment| segment.to_string()).collect()
    }

    #[test]
    fn test_prove_arrow_remainder_path_rejects_ambiguous_and_explicit_targets() {
        let root = v2_root(vec![
            variant_remainder_field(),
            Field::new("hot", DataType::Int64, true),
            Field::new("dup", DataType::Int64, true),
            Field::new("dup", DataType::Int64, true),
            Field::new("dup_parent", DataType::Struct(Fields::empty()), true),
            Field::new("scalar", DataType::Int64, true),
            Field::new_struct(
                "v",
                [
                    Arc::new(Field::new("metadata", DataType::BinaryView, false)),
                    Arc::new(Field::new("value", DataType::BinaryView, false)),
                ],
                true,
            )
            .with_extension_type(VariantType),
        ]);

        assert!(prove_arrow_remainder_path(&root, &path(&["cold"])).is_some());
        assert!(prove_arrow_remainder_path(&root, &path(&["hot", "cold"])).is_none());
        assert!(prove_arrow_remainder_path(&root, &path(&["cold", "deep"])).is_some());
        assert!(prove_arrow_remainder_path(&root, &path(&["dup"])).is_none());
        assert!(prove_arrow_remainder_path(&root, &path(&["scalar"])).is_none());
        assert!(prove_arrow_remainder_path(&root, &path(&["scalar", "x"])).is_none());
        assert!(prove_arrow_remainder_path(&root, &path(&["v", "x"])).is_none());
        assert!(prove_arrow_remainder_path(&root, &path(&[JSON2_REMAINDER_FIELD_NAME])).is_none());
    }

    fn v2_parquet_schema(remainder: Option<Arc<Type>>) -> SchemaDescriptor {
        let metadata = Arc::new(
            Type::primitive_type_builder("metadata", PhysicalType::BYTE_ARRAY)
                .with_repetition(Repetition::REQUIRED)
                .build()
                .unwrap(),
        );
        let value = Arc::new(
            Type::primitive_type_builder("value", PhysicalType::BYTE_ARRAY)
                .with_repetition(Repetition::REQUIRED)
                .build()
                .unwrap(),
        );
        let remainder = remainder.unwrap_or_else(|| {
            Arc::new(
                Type::group_type_builder(JSON2_REMAINDER_FIELD_NAME)
                    .with_repetition(Repetition::OPTIONAL)
                    .with_logical_type(Some(LogicalType::Variant(VariantType {
                        specification_version: None,
                    })))
                    .with_fields(vec![metadata, value])
                    .build()
                    .unwrap(),
            )
        });
        let hot = Arc::new(
            Type::primitive_type_builder("hot", PhysicalType::INT64)
                .with_repetition(Repetition::OPTIONAL)
                .build()
                .unwrap(),
        );
        let root = Arc::new(
            Type::group_type_builder("j")
                .with_repetition(Repetition::OPTIONAL)
                .with_fields(vec![remainder, hot])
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

    #[test]
    fn test_prove_parquet_remainder_path_rejects_noncanonical_remainder() {
        let canonical = v2_parquet_schema(None);
        assert_eq!(
            Some((0, 1)),
            prove_parquet_remainder_path(&canonical, 0, "j", &path(&["cold"]))
        );
        assert!(prove_parquet_remainder_path(&canonical, 0, "j", &path(&["hot"])).is_none());

        let metadata = Arc::new(
            Type::primitive_type_builder("metadata", PhysicalType::BYTE_ARRAY)
                .with_repetition(Repetition::REQUIRED)
                .build()
                .unwrap(),
        );
        let value = Arc::new(
            Type::primitive_type_builder("value", PhysicalType::BYTE_ARRAY)
                .with_repetition(Repetition::REQUIRED)
                .build()
                .unwrap(),
        );
        let swapped = Arc::new(
            Type::group_type_builder(JSON2_REMAINDER_FIELD_NAME)
                .with_repetition(Repetition::OPTIONAL)
                .with_fields(vec![value.clone(), metadata.clone()])
                .build()
                .unwrap(),
        );
        let noncanonical = v2_parquet_schema(Some(swapped));
        assert!(prove_parquet_remainder_path(&noncanonical, 0, "j", &path(&["cold"])).is_none());

        let int64_value = Arc::new(
            Type::primitive_type_builder("value", PhysicalType::INT64)
                .with_repetition(Repetition::REQUIRED)
                .build()
                .unwrap(),
        );
        let wrong_type = Arc::new(
            Type::group_type_builder(JSON2_REMAINDER_FIELD_NAME)
                .with_repetition(Repetition::OPTIONAL)
                .with_fields(vec![metadata.clone(), int64_value])
                .build()
                .unwrap(),
        );
        let noncanonical = v2_parquet_schema(Some(wrong_type));
        assert!(prove_parquet_remainder_path(&noncanonical, 0, "j", &path(&["cold"])).is_none());

        let extra = Arc::new(
            Type::primitive_type_builder("extra", PhysicalType::BYTE_ARRAY)
                .with_repetition(Repetition::OPTIONAL)
                .build()
                .unwrap(),
        );
        let extra_child = Arc::new(
            Type::group_type_builder(JSON2_REMAINDER_FIELD_NAME)
                .with_repetition(Repetition::OPTIONAL)
                .with_fields(vec![metadata.clone(), value.clone(), extra])
                .build()
                .unwrap(),
        );
        let noncanonical = v2_parquet_schema(Some(extra_child));
        assert!(prove_parquet_remainder_path(&noncanonical, 0, "j", &path(&["cold"])).is_none());

        let duplicate = Arc::new(
            Type::group_type_builder(JSON2_REMAINDER_FIELD_NAME)
                .with_repetition(Repetition::OPTIONAL)
                .with_fields(vec![metadata.clone(), value.clone()])
                .build()
                .unwrap(),
        );
        let hot = Arc::new(
            Type::primitive_type_builder("hot", PhysicalType::INT64)
                .with_repetition(Repetition::OPTIONAL)
                .build()
                .unwrap(),
        );
        let root = Arc::new(
            Type::group_type_builder("j")
                .with_repetition(Repetition::OPTIONAL)
                .with_fields(vec![duplicate.clone(), duplicate, hot])
                .build()
                .unwrap(),
        );
        let duplicate_schema = SchemaDescriptor::new(Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![root])
                .build()
                .unwrap(),
        ));
        assert!(
            prove_parquet_remainder_path(&duplicate_schema, 0, "j", &path(&["cold"])).is_none()
        );
    }
}
