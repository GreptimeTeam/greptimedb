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
    JSON2_REMAINDER_FIELD_NAME, Json2PhysicalLayout, is_json2_extension_type,
};
use datatypes::types::json_type::JsonNativeType;
use parquet::schema::types::SchemaDescriptor;
use parquet::variant::VariantType;
use store_api::metadata::{ColumnMetadata, RegionMetadata, RegionMetadataRef};
use store_api::storage::ColumnId;
use table::predicate::Predicate;

use crate::sst::parquet::flat_format::FlatReadFormat;
use crate::sst::parquet::read_columns::find_json_leaf_index;

const JSON_LEAF_BINDINGS_CACHE_MARKER: &str = "json-leaf-bindings:v1";

/// One proven JSON2 path access bound to one physical scalar leaf.
#[derive(Debug, Clone)]
pub(crate) struct JsonLeafBinding {
    /// Internal column name that replaces the equivalent `json_get` subtree.
    synthetic_name: String,
    /// Name of the JSON2 root column.
    root_column_name: String,
    /// Metadata id of the JSON2 root column.
    root_column_id: ColumnId,
    /// Exact object path segments below the root column.
    path: Vec<String>,
    /// Index of the unique non-repeated parquet leaf column.
    leaf_index: usize,
    /// Arrow type of the physical leaf, with explicit strings normalized to `Utf8View`.
    leaf_type: ArrowDataType,
}

impl JsonLeafBinding {
    pub(crate) fn root_column_name(&self) -> &str {
        &self.root_column_name
    }

    pub(crate) fn root_column_id(&self) -> ColumnId {
        self.root_column_id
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
        if is_string_type(array.data_type())
            && normalize_json_string_type(array.data_type()) == self.leaf_type
        {
            return cast(array.as_ref(), &self.leaf_type).ok();
        }
        None
    }

    fn cache_key(&self) -> String {
        format!(
            "json-leaf-binding:{}:{}:{:?}:{}:{:?}:{}",
            self.root_column_id,
            self.root_column_name,
            self.path,
            self.leaf_index,
            self.leaf_type,
            self.synthetic_name
        )
    }
}

/// File-local collection of proven JSON2 leaf bindings.
#[derive(Debug, Clone, Default)]
pub(crate) struct JsonLeafBindings {
    bindings: Vec<JsonLeafBinding>,
    by_name: HashMap<String, usize>,
}

impl JsonLeafBindings {
    pub(crate) fn is_empty(&self) -> bool {
        self.bindings.is_empty()
    }

    pub(crate) fn by_name(&self, name: &str) -> Option<&JsonLeafBinding> {
        self.by_name
            .get(name)
            .and_then(|index| self.bindings.get(*index))
    }

    /// Returns the schema fields appended to a pruning schema for bound leaves.
    pub(crate) fn schema_fields(&self) -> Vec<Field> {
        self.bindings
            .iter()
            .map(|binding| Field::new(&binding.synthetic_name, binding.leaf_type.clone(), true))
            .collect()
    }

    /// Adds binding descriptors that keep cached pruning results of bound predicates apart.
    pub(crate) fn extend_cache_key(&self, keys: &mut Vec<String>) {
        keys.push(JSON_LEAF_BINDINGS_CACHE_MARKER.to_string());
        let mut binding_keys = self
            .bindings
            .iter()
            .map(JsonLeafBinding::cache_key)
            .collect::<Vec<_>>();
        binding_keys.sort();
        keys.extend(binding_keys);
    }
}

/// A predicate whose equivalent JSON2 leaf accesses are bound, with the bindings it uses.
pub(crate) struct BoundJsonLeafPredicate {
    pub(crate) predicate: Predicate,
    pub(crate) bindings: JsonLeafBindings,
}

/// Rewrites `predicate` into a file-local bound predicate, or returns `None` if no subtree
/// is provably equivalent to a materialized scalar leaf.
pub(crate) fn bind_json_leaf_predicate(
    predicate: &Predicate,
    sst_meta: &RegionMetadataRef,
    expected_meta: Option<&RegionMetadata>,
    read_format: &FlatReadFormat,
    parquet_schema: &SchemaDescriptor,
) -> Option<BoundJsonLeafPredicate> {
    if !read_format.batch_has_raw_pk_columns() {
        return None;
    }
    if !predicate
        .exprs()
        .iter()
        .any(|expr| expr.exists(predicate_has_json_get).unwrap_or(false))
    {
        return None;
    }

    let arrow_schema = read_format.arrow_schema();
    let mut builder = BindingBuilder {
        sst_meta,
        expected_meta,
        read_format,
        arrow_schema,
        parquet_schema,
        bindings: Vec::new(),
        by_key: HashMap::new(),
        by_name: HashMap::new(),
        next_name: 0,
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
    if !changed || builder.bindings.is_empty() {
        return None;
    }

    let bindings = JsonLeafBindings {
        bindings: builder.bindings,
        by_name: builder.by_name,
    };
    let predicate = Predicate::with_dyn_filters(exprs, predicate.dyn_filters().as_ref().clone());
    Some(BoundJsonLeafPredicate {
        predicate,
        bindings,
    })
}

struct BindingBuilder<'a> {
    sst_meta: &'a RegionMetadataRef,
    expected_meta: Option<&'a RegionMetadata>,
    read_format: &'a FlatReadFormat,
    arrow_schema: &'a SchemaRef,
    parquet_schema: &'a SchemaDescriptor,
    bindings: Vec<JsonLeafBinding>,
    by_key: HashMap<(ColumnId, Vec<String>, ArrowDataType), usize>,
    by_name: HashMap<String, usize>,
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
        let column = root_column(self.sst_meta, self.expected_meta, &root_name)?;
        if column.semantic_type != SemanticType::Field || !column.column_schema.data_type.is_json2()
        {
            return None;
        }
        let root_column_id = column.column_id;

        let (root_index, root_field) = self.arrow_schema.column_with_name(&root_name)?;
        if self
            .parquet_schema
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

        // The proof below depends only on this identity, so a repeated access reuses its binding.
        let key = (root_column_id, path.clone(), return_type.clone());
        if let Some(index) = self.by_key.get(&key) {
            let binding = self.bindings.get(*index)?;
            return Some(Expr::Column(Column::from_name(
                binding.synthetic_name.clone(),
            )));
        }

        let leaf_field = resolve_leaf_field(root_field, &path)?;
        let raw_leaf_type = leaf_field.data_type();
        if !JsonNativeType::try_from(raw_leaf_type)
            .ok()
            .is_some_and(|native| native.is_primitive())
        {
            return None;
        }
        let leaf_type = normalize_json_string_type(raw_leaf_type);
        if leaf_type != return_type {
            return None;
        }

        let target = self.read_format.json_target_types().get(&root_column_id);
        if !leaf_matches_read_target(target, &path, &leaf_type) {
            return None;
        }

        let mut full_path = Vec::with_capacity(path.len() + 1);
        full_path.push(root_name.clone());
        full_path.extend(path.iter().cloned());
        let leaf_index = find_json_leaf_index(self.parquet_schema, &full_path)?;

        let synthetic_name = loop {
            let candidate = format!("__json_leaf_{}", self.next_name);
            self.next_name += 1;
            if !self.synthetic_name_in_use(&candidate) {
                break candidate;
            }
        };
        let index = self.bindings.len();
        self.by_name.insert(synthetic_name.clone(), index);
        self.bindings.push(JsonLeafBinding {
            synthetic_name: synthetic_name.clone(),
            root_column_name: root_name,
            root_column_id,
            path,
            leaf_index,
            leaf_type,
        });
        self.by_key.insert(key, index);
        Some(Expr::Column(Column::from_name(synthetic_name)))
    }
}

fn predicate_has_json_get(expr: &Expr) -> datafusion_common::Result<bool> {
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
