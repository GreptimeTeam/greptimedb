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
//! Remainder-only `json_get` paths can be bound after row-group pruning. Direct
//! `@@` filters can only use materialized scalars: a cast from the remainder
//! could lose a matching array or change the JSON type.

use std::collections::HashMap;
use std::sync::Arc;

use api::v1::SemanticType;
use arrow_schema::extension::ExtensionType;
use common_function::scalars::json::JsonPathFilter;
use common_query::json_get;
use common_telemetry::debug;
use datafusion_common::Column;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_expr::{Expr, binary_expr, lit};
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
use crate::sst::parquet::read_columns::find_leaf_index;

/// Physical storage of the value a binding reads.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum JsonFilterSource {
    /// A scalar leaf column already stores the value.
    Materialized {
        /// Index of the unique non-repeated parquet leaf column.
        leaf_index: usize,
    },
    /// The value is stored only in the variant pair of the root remainder.
    Remainder {
        /// Index of the parquet leaf column that stores the remainder `metadata` field.
        metadata_leaf_index: usize,
        /// Index of the parquet leaf column that stores the remainder `value` field.
        value_leaf_index: usize,
        /// Type the remainder path is projected through before the cast to the bound type.
        intermediate_type: Option<ArrowDataType>,
    },
}

/// One proven JSON2 path access bound to the physical columns that store its value.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct JsonFilterBinding {
    /// Internal column name that replaces the equivalent `json_get` subtree.
    pub(crate) synthetic_name: String,
    /// Name of the JSON2 root column.
    pub(crate) root_column_name: String,
    /// Metadata id of the JSON2 root column.
    pub(crate) root_column_id: ColumnId,
    /// Exact object path segments below the root column.
    pub(crate) path: Vec<String>,
    /// Arrow type of the bound value, with explicit strings normalized to `Utf8View`.
    pub(crate) leaf_type: ArrowDataType,
    /// Physical storage of the bound value.
    pub(crate) source: JsonFilterSource,
}

impl JsonFilterBinding {
    pub(crate) fn root_column_name(&self) -> &str {
        &self.root_column_name
    }

    pub(crate) fn root_column_id(&self) -> ColumnId {
        self.root_column_id
    }

    pub(crate) fn path(&self) -> &[String] {
        &self.path
    }

    pub(crate) fn leaf_type(&self) -> &ArrowDataType {
        &self.leaf_type
    }

    /// Returns whether the value lives in the root remainder instead of a leaf column.
    pub(crate) fn is_remainder(&self) -> bool {
        matches!(self.source, JsonFilterSource::Remainder { .. })
    }

    /// Returns the leaf column that stores the value of the bound path.
    ///
    /// A remainder value is spread over its variant pair, so it has no leaf of its own and
    /// row-group pruning cannot use the binding.
    pub(crate) fn leaf_index(&self) -> Option<usize> {
        match self.source {
            JsonFilterSource::Materialized { leaf_index } => Some(leaf_index),
            JsonFilterSource::Remainder { .. } => None,
        }
    }

    /// Appends every parquet leaf column the binding reads.
    pub(crate) fn append_leaf_indices(&self, indices: &mut Vec<usize>) {
        match self.source {
            JsonFilterSource::Materialized { leaf_index } => indices.push(leaf_index),
            JsonFilterSource::Remainder {
                metadata_leaf_index,
                value_leaf_index,
                ..
            } => {
                indices.push(metadata_leaf_index);
                indices.push(value_leaf_index);
            }
        }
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

    /// Fetches the bound array from a batch that carries the root column.
    ///
    /// Returns `None` when the value cannot be projected, which callers treat as an unusable
    /// binding so that prefiltering stays fail-open.
    pub(crate) fn array_in_batch(&self, batch: &RecordBatch) -> Option<ArrayRef> {
        match &self.source {
            JsonFilterSource::Materialized { .. } => self.materialized_array_in_batch(batch),
            JsonFilterSource::Remainder {
                intermediate_type, ..
            } => self.remainder_array_in_batch(batch, intermediate_type.as_ref()),
        }
    }

    /// Fetches the leaf array from a batch carrying the root column as a nested struct.
    fn materialized_array_in_batch(&self, batch: &RecordBatch) -> Option<ArrayRef> {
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

    /// Fetches the value projected from the root remainder.
    fn remainder_array_in_batch(
        &self,
        batch: &RecordBatch,
        intermediate_type: Option<&ArrowDataType>,
    ) -> Option<ArrayRef> {
        let (root_idx, _) = batch.schema().column_with_name(&self.root_column_name)?;
        let root = batch.column(root_idx);
        let projected = match intermediate_type {
            Some(intermediate_type) => JsonArray::from(root)
                .project_remainder_path(&self.path, intermediate_type)
                .and_then(|intermediate| {
                    JsonArray::from(&intermediate).project_to(&self.leaf_type)
                }),
            None => JsonArray::from(root).project_remainder_path(&self.path, &self.leaf_type),
        };
        match projected {
            Ok(projected) => Some(projected),
            Err(error) => {
                debug!(
                    "Failed to project the JSON2 remainder binding of column '{}' (id {}) at path {:?} to {:?}: {}",
                    self.root_column_name, self.root_column_id, self.path, self.leaf_type, error
                );
                None
            }
        }
    }
}

/// File-local collection of proven JSON2 leaf bindings.
#[derive(Debug, Clone)]
pub(crate) struct JsonLeafBindings {
    /// Bindings backed by a materialized leaf, which alone back pruning statistics.
    bindings: Arc<[JsonFilterBinding]>,
    /// Every binding, keyed by its synthetic column name.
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

    /// Returns the bindings backed by a materialized leaf.
    pub(crate) fn bindings(&self) -> Arc<[JsonFilterBinding]> {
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

pub(crate) fn predicate_has_json_leaf(predicate: &Predicate) -> bool {
    predicate.exprs().iter().any(JsonPathFilter::is_candidate) || predicate_has_json_get(predicate)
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
        // Only a top-level filter needs to preserve the set of TRUE rows.
        // Under NOT, IS FALSE, etc. UNKNOWN and FALSE are not interchangeable.
        if mode == BindingMode::Materialized
            && let Some(filter) = builder.bind_match_filter(expr)
        {
            exprs.push(filter);
            continue;
        }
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
            .filter(|binding| !binding.is_remainder())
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
        let (root_name, path, return_type) = parse_json_get_call(function)?;
        let call = self.resolve_call(root_name, path, return_type)?;
        self.bind_call(call)
    }

    fn bind_match_filter(&mut self, expr: &Expr) -> Option<Expr> {
        let filter = JsonPathFilter::from_expr(expr)?;
        let call = self.resolve_call(filter.column, filter.path, filter.value.data_type())?;
        let target = self
            .read_format
            .json_target_types()
            .get(&call.root_column_id)?;
        if !reads_as_variant(target.source_type(), &call.path) {
            return None;
        }
        // bind_materialized proves that this file stores exactly the literal's
        // type, not just that today's schema declares it. A null leaf can only
        // be missing or JSON null, neither of which passes this comparison.
        Some(binary_expr(
            self.bind_call(call)?,
            filter.op,
            lit(filter.value),
        ))
    }

    fn bind_call(&mut self, call: JsonLeafCall) -> Option<Expr> {
        let key = call.key();
        if let Some(bound) = self.bound_column(&key) {
            return Some(bound);
        }
        let source = match self.mode {
            BindingMode::Materialized => JsonFilterSource::Materialized {
                leaf_index: self.bind_materialized(&call)?,
            },
            BindingMode::Remainder => self.bind_remainder(&call)?,
        };
        let binding = JsonFilterBinding {
            synthetic_name: self.next_synthetic_name(),
            root_column_name: call.root_name,
            root_column_id: call.root_column_id,
            path: call.path,
            leaf_type: call.return_type,
            source,
        };
        Some(self.push_binding(key, binding))
    }

    fn resolve_call(
        &self,
        root_name: String,
        path: Vec<String>,
        return_type: ArrowDataType,
    ) -> Option<JsonLeafCall> {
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
            binding.synthetic_name.clone(),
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
        let synthetic_name = binding.synthetic_name.clone();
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
            .get(&call.root_column_id)
            .map(|target| target.source_type());
        if !leaf_matches_read_target(target, &call.path, &leaf_type) {
            return None;
        }

        let mut full_path = Vec::with_capacity(call.path.len() + 1);
        full_path.push(call.root_name.clone());
        full_path.extend(call.path.iter().cloned());
        find_leaf_index(self.parquet_schema, &full_path)
    }

    fn bind_remainder(&self, call: &JsonLeafCall) -> Option<JsonFilterSource> {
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
            .get(&call.root_column_id)?
            .source_type();
        let intermediate_type = match target {
            _ if reads_as_variant(target, &call.path) => None,
            JsonNativeType::Object(_) => {
                let declared = resolve_read_target_leaf(target, &call.path)?;
                Some(normalize_json_string_type(&declared.as_arrow_type()))
            }
            _ => return None,
        };

        let (root_index, root_field) = self.arrow_schema.column_with_name(&call.root_name)?;
        // The root must expose a V2 remainder that carries the Variant extension.
        let _ = json2_remainder_field(root_field).ok()??;
        prove_remainder_only_path(root_field, &call.path)?;
        let (metadata_leaf_index, value_leaf_index) =
            prove_remainder_leaves(self.parquet_schema, root_index, &call.root_name)?;

        Some(JsonFilterSource::Remainder {
            metadata_leaf_index,
            value_leaf_index,
            intermediate_type,
        })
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

pub(super) fn resolve_leaf_field<'a>(root_field: &'a Field, path: &[String]) -> Option<&'a Field> {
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

/// Proves the root remainder stores its whole value in the `metadata`/`value` leaf pair.
///
/// A physically shredded variant keeps a typed child next to that pair, so it never matches here
/// and the two proven leaves are the only ones a remainder binding can read.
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
    let metadata_leaf_index = find_leaf_index(parquet_schema, &leaf_path("metadata"))?;
    let value_leaf_index = find_leaf_index(parquet_schema, &leaf_path("value"))?;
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

/// A binary projection preserves the entire subtree of each selected member.
/// A `json_get` on that subtree sees the same value as on the full document.
fn reads_as_variant(target: &JsonNativeType, path: &[String]) -> bool {
    match target {
        JsonNativeType::Variant => true,
        JsonNativeType::ProjectedVariant(projection) => {
            projection.probe.is_none()
                && path
                    .first()
                    .is_some_and(|key| projection.members.contains(key))
        }
        _ => false,
    }
}

fn leaf_matches_read_target(
    target: Option<&JsonNativeType>,
    path: &[String],
    leaf_type: &ArrowDataType,
) -> bool {
    target.is_none_or(|target| {
        reads_as_variant(target, path)
            || resolve_read_target_leaf(target, path)
                .is_some_and(|leaf| normalize_json_string_type(&leaf.as_arrow_type()) == *leaf_type)
    })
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
