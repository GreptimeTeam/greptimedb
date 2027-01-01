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

use std::collections::BTreeMap;
use std::hash::Hash;
use std::mem;
use std::sync::Arc;

use datatypes::arrow::datatypes::{Field, FieldRef};
use datatypes::prelude::ConcreteDataType;
use datatypes::types::json_type::{JsonArrayProjection, JsonNativeType, json_array_result_type};
use serde_json::json;
use store_api::storage::{ColumnId, JsonKeyProjection};

pub(crate) type JsonTargetTypes = Arc<BTreeMap<ColumnId, JsonReadTarget>>;

/// Marks an internal merge field. Never infer key projection from user field names.
pub(crate) const JSON_KEY_PROJECTION: &str = "greptime:json_key_projection";
pub(crate) const JSON_ARRAY_RESULT: &str = "greptime:json_array_result";

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum JsonReadTarget {
    Value(JsonNativeType),
    ObjectKeys(JsonKeyProjection),
}

impl JsonReadTarget {
    /// Key discovery needs all siblings, even when predicates use a single leaf.
    pub(crate) fn source_type(&self) -> &JsonNativeType {
        match self {
            Self::Value(ty) => ty,
            Self::ObjectKeys(_) => &JsonNativeType::Variant,
        }
    }

    pub(crate) fn array_result(&self) -> Option<(&str, &str, bool)> {
        let Self::Value(JsonNativeType::ProjectedVariant(projection)) = self else {
            return None;
        };
        let JsonArrayProjection::DirectField { field, rows } = projection.array.as_deref()? else {
            return None;
        };
        Some((projection.members.first()?, field, *rows))
    }

    pub(crate) fn mark_projection(&self, field: &mut Field) {
        if let Some(result) = self.array_result() {
            field
                .metadata_mut()
                .insert(JSON_ARRAY_RESULT.into(), json!(result).to_string());
        }
        if let Self::ObjectKeys(projection) = self {
            field.metadata_mut().insert(
                JSON_KEY_PROJECTION.into(),
                json!(projection.path).to_string(),
            );
        }
    }

    pub(crate) fn output_type(&self) -> ConcreteDataType {
        if let Some((_, _, rows)) = self.array_result() {
            return json_array_result_type(rows);
        }
        let Self::ObjectKeys(projection) = self else {
            return ConcreteDataType::json2(self.source_type().clone());
        };
        projection.output_type()
    }
}

/// Logical columns to read from a region.
///
/// Read columns describe which logical root columns should be read from storage.
/// JSON2 columns can carry query-time target types that are later translated to
/// physical nested parquet paths by the parquet reader.
#[derive(Debug, Default, Clone, PartialEq, Eq, Hash)]
pub struct ReadColumns {
    pub col_ids: Vec<ColumnId>,
    json_target_types: JsonTargetTypes,
    /// Validated scan layouts keyed by the root column ID.
    pub(crate) physical_field_overrides: Arc<BTreeMap<ColumnId, FieldRef>>,
}

impl ReadColumns {
    /// Creates read columns from logical column ids.
    ///
    /// This preserves the input order and duplicate ids.
    pub fn new<I>(col_ids: I) -> Self
    where
        I: IntoIterator<Item = ColumnId>,
    {
        Self {
            col_ids: col_ids.into_iter().collect(),
            ..Default::default()
        }
    }

    /// Attaches query-time JSON2 projection types.
    pub fn with_json_target_types(
        self,
        json_target_types: BTreeMap<ColumnId, JsonNativeType>,
    ) -> Self {
        self.with_json_targets(
            json_target_types
                .into_iter()
                .map(|(id, ty)| (id, JsonReadTarget::Value(ty)))
                .collect(),
        )
    }

    pub(crate) fn with_json_targets(
        mut self,
        json_target_types: BTreeMap<ColumnId, JsonReadTarget>,
    ) -> Self {
        self.json_target_types = Arc::new(json_target_types);
        self
    }

    pub fn is_empty(&self) -> bool {
        self.col_ids.is_empty()
    }

    pub fn column_ids_iter(&self) -> impl Iterator<Item = ColumnId> + '_ {
        self.col_ids.iter().copied()
    }

    pub fn column_ids(&self) -> Vec<ColumnId> {
        self.column_ids_iter().collect()
    }

    pub(crate) fn json_target_types(&self) -> &JsonTargetTypes {
        &self.json_target_types
    }

    /// Returns the JSON2 source type required for a column.
    pub fn json_target_type(&self, column_id: ColumnId) -> Option<&JsonNativeType> {
        self.json_target_types
            .get(&column_id)
            .map(JsonReadTarget::source_type)
    }

    pub fn estimated_size(&self) -> usize {
        self.col_ids.capacity() * mem::size_of::<ColumnId>()
            + self.col_ids.len() * mem::size_of::<ColumnId>()
            + self
                .physical_field_overrides
                .values()
                .map(|field| size_of::<ColumnId>() + field.size())
                .sum::<usize>()
            + self.json_target_types.len() * (size_of::<ColumnId>() + size_of::<JsonReadTarget>())
    }
}
