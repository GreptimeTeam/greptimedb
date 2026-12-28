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
//!
//! Remainder-only paths can be bound for prefiltering after row-group pruning.

use std::collections::HashMap;
use std::sync::Arc;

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
use datatypes::prelude::ConcreteDataType;
use datatypes::types::json_type::JsonNativeType;
use datatypes::vectors::json::array::JsonArray;
use parquet::schema::types::SchemaDescriptor;
use parquet::variant::VariantType;
use store_api::metadata::{ColumnMetadata, RegionMetadata, RegionMetadataRef};
use store_api::storage::ColumnId;
use table::predicate::Predicate;

use crate::sst::parquet::flat_format::FlatReadFormat;
use crate::sst::parquet::read_columns::find_json_leaf_index;

#[derive(Debug, Clone)]
pub(crate) enum JsonFilterBinding {
    Materialized(JsonLeafBinding),
    Remainder {
        binding: JsonLeafBinding,
        value_leaf_index: usize,
        intermediate_type: Option<ArrowDataType>,
    },
}

/// One proven JSON2 path access bound to one physical scalar leaf.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct JsonLeafBinding {
    /// Internal column name that replaces the equivalent `json_get` subtree.
    pub(crate) synthetic_name: String,
    /// Name of the JSON2 root column.
    pub(crate) root_column_name: String,
    /// Metadata id of the JSON2 root column.
    pub(crate) root_column_id: ColumnId,
    /// Exact object path segments below the root column.
    pub(crate) path: Vec<String>,
    /// Index of the unique non-repeated parquet leaf column.
    pub(crate) leaf_index: usize,
    /// Arrow type of the physical leaf, with explicit strings normalized to `Utf8View`.
    pub(crate) leaf_type: ArrowDataType,
}

impl JsonLeafBinding {
    pub(crate) fn root_column_name(&self) -> &str {
        &self.root_column_name
    }

    pub(crate) fn root_column_id(&self) -> ColumnId {
        self.root_column_id
    }

    pub(crate) fn path(&self) -> &[String] {
        &self.path
    }

    pub(crate) fn leaf_index(&self) -> usize {
        self.leaf_index
    }

    pub(crate) fn leaf_type(&self) -> &ArrowDataType {
        &self.leaf_type
    }

    /// Returns whether the bound root still matches both metadata views.
    pub(crate) fn validate_root(
        &self,
        sst_meta: &RegionMetadataRef,
        expected_meta: Option<&RegionMetadata>,
    ) -> bool {
        let Some(column) = root_column(sst_meta, expected_meta, &self.root_column_name) else {
            return false;
        };
        column.column_id == self.root_column_id
            && column.semantic_type == SemanticType::Field
            && column.column_schema.data_type.is_json2()
    }

    /// Fetches the leaf array from a batch carrying the root column as a nested struct.
    pub(crate) fn array_in_batch(&self, batch: &RecordBatch) -> Option<ArrayRef> {
        let (root_idx, _) = batch.schema().column_with_name(&self.root_column_name)?;
        let mut array = batch.column(root_idx).clone();
        for segment in &self.path {
            let structs = array.as_any().downcast_ref::<StructArray>()?;
            array = structs.column_by_name(segment)?.clone();
        }
        if array.data_type() == &self.leaf_type {
            return Some(array);
        }
        if normalize_json_string_type(array.data_type()) == self.leaf_type {
            return cast(array.as_ref(), &self.leaf_type).ok();
        }
        None
    }
}

impl JsonFilterBinding {
    fn binding(&self) -> &JsonLeafBinding {
        match self {
            Self::Materialized(binding) | Self::Remainder { binding, .. } => binding,
        }
    }

    pub(crate) fn root_column_name(&self) -> &str {
        self.binding().root_column_name()
    }

    pub(crate) fn root_column_id(&self) -> ColumnId {
        self.binding().root_column_id()
    }

    pub(crate) fn path(&self) -> &[String] {
        self.binding().path()
    }

    pub(crate) fn leaf_type(&self) -> &ArrowDataType {
        self.binding().leaf_type()
    }

    pub(crate) fn validate_root(
        &self,
        sst_meta: &RegionMetadataRef,
        expected_meta: Option<&RegionMetadata>,
    ) -> bool {
        self.binding().validate_root(sst_meta, expected_meta)
    }

    pub(crate) fn is_remainder(&self) -> bool {
        matches!(self, Self::Remainder { .. })
    }

    pub(crate) fn leaf_index(&self) -> Option<usize> {
        match self {
            Self::Materialized(binding) => Some(binding.leaf_index()),
            Self::Remainder { .. } => None,
        }
    }

    pub(crate) fn append_leaf_indices(&self, indices: &mut Vec<usize>) {
        indices.push(self.binding().leaf_index);
        if let Self::Remainder {
            value_leaf_index, ..
        } = self
        {
            indices.push(*value_leaf_index);
        }
    }

    pub(crate) fn array_in_batch(&self, batch: &RecordBatch) -> Option<ArrayRef> {
        match self {
            Self::Materialized(binding) => binding.array_in_batch(batch),
            Self::Remainder {
                binding,
                intermediate_type,
                ..
            } => {
                let (root_idx, _) = batch.schema().column_with_name(&binding.root_column_name)?;
                let root = batch.column(root_idx).clone();
                let extracted = match intermediate_type {
                    Some(intermediate_type) => {
                        let intermediate = JsonArray::from(&root)
                            .project_remainder_path(&binding.path, intermediate_type)
                            .ok()?;
                        JsonArray::from(&intermediate)
                            .project_to(&binding.leaf_type)
                            .ok()?
                    }
                    None => JsonArray::from(&root)
                        .project_remainder_path(&binding.path, &binding.leaf_type)
                        .ok()?,
                };
                (extracted.data_type() == &binding.leaf_type).then_some(extracted)
            }
        }
    }
}

/// File-local collection of proven JSON2 leaf bindings.
#[derive(Debug, Clone)]
pub(crate) struct JsonLeafBindings {
    bindings: Arc<[JsonLeafBinding]>,
    by_name: HashMap<String, JsonFilterBinding>,
}

impl JsonLeafBindings {
    pub(crate) fn by_name(&self, name: &str) -> Option<&JsonFilterBinding> {
        self.by_name.get(name)
    }

    /// Returns the schema fields appended to a pruning schema for bound leaves.
    pub(crate) fn schema_fields(&self) -> Vec<Field> {
        self.bindings
            .iter()
            .map(|binding| Field::new(&binding.synthetic_name, binding.leaf_type.clone(), true))
            .collect()
    }

    pub(crate) fn bindings(&self) -> Arc<[JsonLeafBinding]> {
        Arc::clone(&self.bindings)
    }

    pub(crate) fn extend(&mut self, other: JsonLeafBindings) {
        self.by_name.extend(other.by_name);
    }
}

/// A predicate whose equivalent JSON2 leaf accesses are bound, with the bindings it uses.
pub(crate) struct BoundJsonLeafPredicate {
    pub(crate) predicate: Predicate,
    pub(crate) bindings: JsonLeafBindings,
}

pub(crate) fn predicate_has_json_get(predicate: &Predicate) -> bool {
    predicate
        .exprs()
        .iter()
        .any(|expr| expr.exists(expr_has_json_get).unwrap_or(false))
}

pub(crate) fn bind_json_predicate(
    predicate: &Predicate,
    sst_meta: &RegionMetadataRef,
    expected_meta: Option<&RegionMetadata>,
    read_format: &FlatReadFormat,
    parquet_schema: &SchemaDescriptor,
    mode: BindingMode,
) -> Option<BoundJsonLeafPredicate> {
    if !read_format.batch_has_raw_pk_columns() {
        return None;
    }

    let mut builder = BindingBuilder {
        sst_meta,
        expected_meta,
        read_format,
        arrow_schema: read_format.arrow_schema(),
        parquet_schema,
        mode,
        bindings: Vec::new(),
        by_key: HashMap::new(),
        by_name: HashMap::new(),
        next_name: 0,
    };

    let mut exprs = Vec::with_capacity(predicate.exprs().len());
    for expr in predicate.exprs() {
        let transformed = expr
            .clone()
            .transform_down(|node| {
                if let Some(bound) = builder.bind_expr(&node) {
                    Ok(Transformed::new(bound, true, TreeNodeRecursion::Jump))
                } else {
                    Ok(Transformed::no(node))
                }
            })
            .ok()?;
        exprs.push(transformed.data);
    }
    if builder.bindings.is_empty() {
        return None;
    }

    let bindings = JsonLeafBindings {
        bindings: builder
            .bindings
            .into_iter()
            .filter_map(|binding| match binding {
                JsonFilterBinding::Materialized(binding) => Some(binding),
                JsonFilterBinding::Remainder { .. } => None,
            })
            .collect::<Vec<_>>()
            .into(),
        by_name: builder.by_name,
    };
    let predicate = Predicate::with_dyn_filters(exprs, predicate.dyn_filters().as_ref().clone());
    Some(BoundJsonLeafPredicate {
        predicate,
        bindings,
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum BindingMode {
    Materialized,
    Remainder,
}

impl BindingMode {
    fn prefix(self) -> &'static str {
        match self {
            BindingMode::Materialized => "__json_leaf_",
            BindingMode::Remainder => "__json_remainder_",
        }
    }
}

type JsonLeafKey = (ColumnId, Vec<String>, ArrowDataType);

struct BindingBuilder<'a> {
    sst_meta: &'a RegionMetadataRef,
    expected_meta: Option<&'a RegionMetadata>,
    read_format: &'a FlatReadFormat,
    arrow_schema: &'a SchemaRef,
    parquet_schema: &'a SchemaDescriptor,
    mode: BindingMode,
    bindings: Vec<JsonFilterBinding>,
    by_key: HashMap<JsonLeafKey, usize>,
    by_name: HashMap<String, JsonFilterBinding>,
    next_name: usize,
}

impl BindingBuilder<'_> {
    fn synthetic_name_in_use(&self, name: &str) -> bool {
        self.by_name.contains_key(name)
            || self.arrow_schema.column_with_name(name).is_some()
            || self.sst_meta.column_by_name(name).is_some()
            || self
                .expected_meta
                .is_some_and(|meta| meta.column_by_name(name).is_some())
            || self
                .parquet_schema
                .root_schema()
                .get_fields()
                .iter()
                .any(|field| field.name() == name)
    }

    fn bind_expr(&mut self, expr: &Expr) -> Option<Expr> {
        let Expr::ScalarFunction(function) = expr else {
            return None;
        };
        if function.func.name() != json_get::NAME {
            return None;
        }
        let call = self.resolve_call(function)?;
        let key = call.key();
        if let Some(bound) = self.bound_column(&key) {
            return Some(bound);
        }
        let (leaf_index, remainder) = match self.mode {
            BindingMode::Materialized => (self.bind_materialized(&call)?, None),
            BindingMode::Remainder => {
                let (metadata_leaf_index, value_leaf_index, intermediate_type) =
                    self.bind_remainder(&call)?;
                (
                    metadata_leaf_index,
                    Some((value_leaf_index, intermediate_type)),
                )
            }
        };
        let binding = JsonLeafBinding {
            synthetic_name: self.next_synthetic_name(),
            root_column_name: call.root_name,
            root_column_id: call.root_column_id,
            path: call.path,
            leaf_type: call.return_type,
            leaf_index,
        };
        let binding = match remainder {
            None => JsonFilterBinding::Materialized(binding),
            Some((value_leaf_index, intermediate_type)) => JsonFilterBinding::Remainder {
                binding,
                value_leaf_index,
                intermediate_type,
            },
        };
        Some(self.push_binding(key, binding))
    }

    fn resolve_call(
        &self,
        function: &datafusion_expr::expr::ScalarFunction,
    ) -> Option<JsonLeafCall> {
        let (root_name, path, return_type) = parse_json_get_call(function)?;
        let column = root_column(self.sst_meta, self.expected_meta, &root_name)?;
        if column.semantic_type != SemanticType::Field || !column.column_schema.data_type.is_json2()
        {
            return None;
        }
        Some(JsonLeafCall {
            root_name,
            path,
            return_type,
            root_column_id: column.column_id,
        })
    }

    fn bound_column(&self, key: &JsonLeafKey) -> Option<Expr> {
        let index = self.by_key.get(key)?;
        let binding = self.bindings.get(*index)?;
        Some(Expr::Column(Column::from_name(
            binding.binding().synthetic_name.clone(),
        )))
    }

    fn next_synthetic_name(&mut self) -> String {
        loop {
            let candidate = format!("{}{}", self.mode.prefix(), self.next_name);
            self.next_name += 1;
            if !self.synthetic_name_in_use(&candidate) {
                return candidate;
            }
        }
    }

    fn push_binding(&mut self, key: JsonLeafKey, binding: JsonFilterBinding) -> Expr {
        let synthetic_name = binding.binding().synthetic_name.clone();
        let index = self.bindings.len();
        self.by_name.insert(synthetic_name.clone(), binding.clone());
        self.by_key.insert(key, index);
        self.bindings.push(binding);
        Expr::Column(Column::from_name(synthetic_name))
    }

    fn bind_materialized(&self, call: &JsonLeafCall) -> Option<usize> {
        let (root_index, root_field) = self.arrow_schema.column_with_name(&call.root_name)?;
        if self
            .parquet_schema
            .root_schema()
            .get_fields()
            .get(root_index)?
            .name()
            != call.root_name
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
        find_json_leaf_index(self.parquet_schema, &full_path)
    }

    fn bind_remainder(&self, call: &JsonLeafCall) -> Option<(usize, usize, Option<ArrowDataType>)> {
        // `Float16` is primitive but has no concrete vector type.
        if !JsonNativeType::try_from(&call.return_type)
            .ok()
            .is_some_and(|native| native.is_primitive())
            || ConcreteDataType::try_from(&call.return_type).is_err()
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
                let declared = resolve_read_target_leaf(target, &call.path)?;
                Some(normalize_json_string_type(&declared.as_arrow_type()))
            }
            _ => return None,
        };

        // A duplicate root name would make the projected batch column ambiguous.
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
        let (root_index, root_field) = self.arrow_schema.column_with_name(&call.root_name)?;
        let remainder = json2_remainder_field(root_field).ok()??;
        if !is_unshredded_variant(remainder) {
            return None;
        }
        prove_remainder_only_path(root_field, &call.path)?;
        let (metadata_leaf_index, value_leaf_index) =
            prove_remainder_leaves(self.parquet_schema, root_index, &call.root_name)?;

        Some((metadata_leaf_index, value_leaf_index, intermediate_type))
    }
}

struct JsonLeafCall {
    root_name: String,
    root_column_id: ColumnId,
    path: Vec<String>,
    return_type: ArrowDataType,
}

impl JsonLeafCall {
    fn key(&self) -> JsonLeafKey {
        (
            self.root_column_id,
            self.path.clone(),
            self.return_type.clone(),
        )
    }
}

fn expr_has_json_get(expr: &Expr) -> datafusion_common::Result<bool> {
    Ok(matches!(
        expr,
        Expr::ScalarFunction(function) if function.func.name() == json_get::NAME
    ))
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
    Some(field)
}

fn is_variant_field(field: &Field) -> bool {
    field.extension_type_name() == Some(VariantType::NAME)
}

/// A shredded variant cannot be projected from the metadata/value pair alone.
fn is_unshredded_variant(field: &Field) -> bool {
    let ArrowDataType::Struct(children) = field.data_type() else {
        return false;
    };
    if children.len() != 2 {
        return false;
    }
    let (metadata, value) = (&children[0], &children[1]);
    metadata.name() == "metadata"
        && value.name() == "value"
        && is_binary_type(metadata.data_type())
        && is_binary_type(value.data_type())
}

fn is_binary_type(data_type: &ArrowDataType) -> bool {
    matches!(
        data_type,
        ArrowDataType::Binary | ArrowDataType::LargeBinary | ArrowDataType::BinaryView
    )
}

/// Reject paths overlapping an expanded leaf or an ambiguous child.
fn prove_remainder_only_path(root_field: &Field, path: &[String]) -> Option<()> {
    let mut field = root_field;
    for (index, segment) in path.iter().enumerate() {
        let ArrowDataType::Struct(fields) = field.data_type() else {
            return None;
        };
        let mut children = fields.iter().filter(|child| child.name() == segment);
        let child = match (children.next(), children.next()) {
            (None, _) => return Some(()),
            (Some(_), Some(_)) => return None,
            (Some(child), None) => child,
        };
        if index + 1 == path.len()
            || child.extension_type_name().is_some()
            || !matches!(child.data_type(), ArrowDataType::Struct(_))
        {
            return None;
        }
        field = child;
    }
    None
}

fn prove_remainder_leaves(
    parquet_schema: &SchemaDescriptor,
    root_index: usize,
    root_name: &str,
) -> Option<(usize, usize)> {
    let root = parquet_schema.root_schema().get_fields().get(root_index)?;
    if root.name() != root_name || !root.is_group() {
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
    let [metadata, value] = remainder.get_fields() else {
        return None;
    };
    if metadata.name() != "metadata" || value.name() != "value" {
        return None;
    }
    let leaf_path = |child: &str| {
        vec![
            root_name.to_string(),
            JSON2_REMAINDER_FIELD_NAME.to_string(),
            child.to_string(),
        ]
    };
    let metadata_leaf_index = find_json_leaf_index(parquet_schema, &leaf_path("metadata"))?;
    let value_leaf_index = find_json_leaf_index(parquet_schema, &leaf_path("value"))?;
    Some((metadata_leaf_index, value_leaf_index))
}

fn resolve_read_target_leaf<'a>(
    target: &'a JsonNativeType,
    path: &[String],
) -> Option<&'a JsonNativeType> {
    let mut current = target;
    for segment in path {
        let JsonNativeType::Object(fields) = current else {
            return None;
        };
        current = fields.get(segment)?;
    }
    current.is_primitive().then_some(current)
}

fn leaf_matches_read_target(
    target: Option<&JsonNativeType>,
    path: &[String],
    leaf_type: &ArrowDataType,
) -> bool {
    match target {
        None | Some(JsonNativeType::Variant) => true,
        Some(target) => resolve_read_target_leaf(target, path)
            .is_some_and(|leaf| normalize_json_string_type(&leaf.as_arrow_type()) == *leaf_type),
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
