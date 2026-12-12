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

use std::collections::HashMap;

use api::v1::column_def::try_as_column_def;
use api::v1::meta::Partition;
use api::v1::region::{CreateRequest, RegionColumnDef};
use api::v1::{ColumnDataType, ColumnDef, CreateTableExpr, SemanticType};
use common_catalog::consts::{MITO_ENGINE, MITO2_ENGINE};
use common_telemetry::warn;
use snafu::{OptionExt, ResultExt};
use store_api::metric_engine_consts::{
    DATA_SCHEMA_TABLE_ID_COLUMN_NAME, DATA_SCHEMA_TSID_COLUMN_NAME, LOGICAL_TABLE_METADATA_KEY,
    PRIMARY_KEY_ENCODING,
};
use store_api::region_request::RegionRequirements;
use store_api::storage::consts::ReservedColumnId;
use store_api::storage::{ColumnId, RegionId, RegionNumber};
use table::metadata::{TableId, TableInfo};

use crate::error::{self, Result, SerializeWalOptionsSnafu};
use crate::reconciliation::utils::build_column_metadata_from_table_info;
use crate::wal_provider::{RegionWalOptions, serialize_wal_options};

/// First column id of a new table. Must be positive so it can be an Iceberg field id.
///
/// Procedures persisted before this rule carry no `first_column_id`, so they default to `0`
/// and keep allocating zero-based ids on replay. A logical metric table created over a legacy
/// physical table also inherits the physical column ids, which may include `0`.
pub(crate) const FIRST_COLUMN_ID: ColumnId = 1;

/// Constructs a [CreateRequest] based on the provided [TableInfo].
///
/// Note: This function is primarily intended for creating logical tables.
///
/// Logical table templates keep the original column order and primary key indices from
/// `TableInfo` (including internal columns when present), because these are used to
/// reconstruct the logical schema on the engine side.
///
/// User column ids are `first_column_id + index`; pass `FIRST_COLUMN_ID` for new tables and the
/// persisted value when replaying a procedure. Use [build_template_from_persisted_table_info]
/// when the table info comes from stored metadata instead.
pub fn build_template_from_raw_table_info(
    table_info: &TableInfo,
    first_column_id: ColumnId,
) -> Result<CreateRequest> {
    build_template_with_column_ids(table_info, |i| first_column_id + i as ColumnId)
}

/// Builds a logical-table template from a persisted [TableInfo], keeping its recorded column ids
/// so the request matches the regions that already exist (or are being reopened). Tables too old
/// to carry ids fall back to the index-based scheme implied by their `next_column_id`.
pub fn build_template_from_persisted_table_info(table_info: &TableInfo) -> Result<CreateRequest> {
    let column_ids = table_info.name_to_ids();
    let base = if table_info.meta.next_column_id > table_info.meta.schema.num_columns() as ColumnId
    {
        FIRST_COLUMN_ID
    } else {
        0
    };
    build_template_with_column_ids(table_info, |i| {
        column_ids
            .as_ref()
            .and_then(|ids| {
                ids.get(&table_info.meta.schema.column_schemas()[i].name)
                    .copied()
            })
            .unwrap_or(base + i as ColumnId)
    })
}

fn build_template_with_column_ids(
    table_info: &TableInfo,
    column_id_of: impl Fn(usize) -> ColumnId,
) -> Result<CreateRequest> {
    let primary_key_indices = &table_info.meta.primary_key_indices;
    let column_defs = table_info
        .meta
        .schema
        .column_schemas()
        .iter()
        .enumerate()
        .map(|(i, c)| {
            let is_primary_key = primary_key_indices.contains(&i);
            let column_def = try_as_column_def(c, is_primary_key)
                .context(error::ConvertColumnDefSnafu { column: &c.name })?;
            Ok(RegionColumnDef {
                column_def: Some(column_def),
                column_id: column_id_of(i),
            })
        })
        .collect::<Result<Vec<_>>>()?;

    let options = HashMap::from(&table_info.meta.options);
    let template = CreateRequest {
        region_id: 0,
        engine: table_info.meta.engine.clone(),
        column_defs,
        primary_key: primary_key_indices
            .iter()
            .map(|i| column_id_of(*i))
            .collect(),
        path: String::new(),
        options,
        partition: None,
        requirements: None,
    };

    Ok(template)
}

/// Constructs a [CreateRequest] based on the provided [TableInfo] for physical table.
///
/// Note: This function is primarily intended for creating physical table.
///
/// Physical table templates mark primary
/// keys by tag semantic type to match the physical storage layout.
pub fn build_template_from_raw_table_info_for_physical_table(
    table_info: &TableInfo,
) -> Result<CreateRequest> {
    let name_to_ids = table_info
        .name_to_ids()
        .context(error::MissingColumnIdsSnafu)?;
    let column_metadatas = build_column_metadata_from_table_info(
        table_info.meta.schema.column_schemas(),
        &table_info.meta.primary_key_indices,
        &name_to_ids,
    )?;
    let column_defs = column_metadatas
        .iter()
        .map(|c| {
            let column_def =
                try_as_column_def(&c.column_schema, c.semantic_type == SemanticType::Tag).context(
                    error::ConvertColumnDefSnafu {
                        column: &c.column_schema.name,
                    },
                )?;
            let region_column_def = RegionColumnDef {
                column_def: Some(column_def),
                column_id: c.column_id,
            };

            Ok(region_column_def)
        })
        .collect::<Result<Vec<_>>>()?;
    // Preserve the order of primary key indices as defined in the original table info.
    let primary_key = table_info
        .meta
        .primary_key_indices
        .iter()
        .map(|idx| column_metadatas[*idx].column_id)
        .collect();

    let options = HashMap::from(&table_info.meta.options);
    let template = CreateRequest {
        region_id: 0,
        engine: table_info.meta.engine.clone(),
        column_defs,
        primary_key,
        path: String::new(),
        options,
        partition: None,
        requirements: None,
    };

    Ok(template)
}

/// Builds the region template for a `CreateTableExpr`. User column ids are `first_column_id + index`.
pub(crate) fn build_template(
    create_table_expr: &CreateTableExpr,
    first_column_id: ColumnId,
) -> Result<CreateRequest> {
    // Explicit sparse identity columns use the same IDs as metric physical regions.
    let reserved_prefix = matches!(
        create_table_expr.engine.as_str(),
        MITO_ENGINE | MITO2_ENGINE
    ) && create_table_expr
        .table_options
        .get(PRIMARY_KEY_ENCODING)
        .is_some_and(|value| value.eq_ignore_ascii_case("sparse"))
        && create_table_expr.primary_keys.starts_with(&[
            DATA_SCHEMA_TABLE_ID_COLUMN_NAME.into(),
            DATA_SCHEMA_TSID_COLUMN_NAME.into(),
        ])
        && [
            (DATA_SCHEMA_TABLE_ID_COLUMN_NAME, ColumnDataType::Uint32),
            (DATA_SCHEMA_TSID_COLUMN_NAME, ColumnDataType::Uint64),
        ]
        .into_iter()
        .all(|(name, data_type)| {
            create_table_expr.column_defs.iter().any(|column| {
                column.name == name && column.data_type == data_type as i32 && !column.is_nullable
            })
        });
    let column_defs = create_table_expr
        .column_defs
        .iter()
        .enumerate()
        .map(|(i, c)| {
            let semantic_type = if create_table_expr.time_index == c.name {
                SemanticType::Timestamp
            } else if create_table_expr.primary_keys.contains(&c.name) {
                SemanticType::Tag
            } else {
                SemanticType::Field
            };

            RegionColumnDef {
                column_def: Some(ColumnDef {
                    name: c.name.clone(),
                    data_type: c.data_type,
                    is_nullable: c.is_nullable,
                    default_constraint: c.default_constraint.clone(),
                    semantic_type: semantic_type as i32,
                    comment: String::new(),
                    datatype_extension: c.datatype_extension.clone(),
                    options: c.options.clone(),
                }),
                column_id: if reserved_prefix && c.name == DATA_SCHEMA_TABLE_ID_COLUMN_NAME {
                    ReservedColumnId::table_id()
                } else if reserved_prefix && c.name == DATA_SCHEMA_TSID_COLUMN_NAME {
                    ReservedColumnId::tsid()
                } else {
                    first_column_id + i as ColumnId
                },
            }
        })
        .collect::<Vec<_>>();

    let primary_key = create_table_expr
        .primary_keys
        .iter()
        .map(|key| {
            column_defs
                .iter()
                .find_map(|c| {
                    c.column_def.as_ref().and_then(|x| {
                        if &x.name == key {
                            Some(c.column_id)
                        } else {
                            None
                        }
                    })
                })
                .context(error::PrimaryKeyNotFoundSnafu { key })
        })
        .collect::<Result<_>>()?;

    let template = CreateRequest {
        region_id: 0,
        engine: create_table_expr.engine.clone(),
        column_defs,
        primary_key,
        path: String::new(),
        options: create_table_expr.table_options.clone(),
        partition: None,
        requirements: None,
    };

    Ok(template)
}

/// Builder for [PbCreateRegionRequest].
pub struct CreateRequestBuilder {
    template: CreateRequest,
    /// Optional. Only for metric engine.
    physical_table_id: Option<TableId>,
    requirements: RegionRequirements,
}

impl CreateRequestBuilder {
    pub fn new(template: CreateRequest, physical_table_id: Option<TableId>) -> Self {
        Self {
            template,
            physical_table_id,
            requirements: RegionRequirements::empty(),
        }
    }

    pub fn template(&self) -> &CreateRequest {
        &self.template
    }

    pub fn with_requirements(mut self, requirements: RegionRequirements) -> Self {
        self.requirements = requirements;
        self
    }

    pub fn build_one(
        &self,
        region_id: RegionId,
        storage_path: String,
        region_wal_options: &RegionWalOptions,
        partition_exprs: &HashMap<RegionNumber, String>,
    ) -> Result<CreateRequest> {
        let mut request = self.template.clone();

        request.region_id = region_id.as_u64();
        request.path = storage_path;
        request.requirements = Some(self.requirements.into());
        // Stores the encoded wal options into the request options.
        serialize_wal_options(&mut request.options, region_id, region_wal_options)
            .context(SerializeWalOptionsSnafu { region_id })?;
        request.partition = Some(prepare_partition_expr(region_id, partition_exprs));

        if let Some(physical_table_id) = self.physical_table_id {
            // Logical table has the same region numbers with physical table, and they have a one-to-one mapping.
            // For example, region 0 of logical table must resides with region 0 of physical table. So here we can
            // simply concat the physical table id and the logical region number to get the physical region id.
            let physical_region_id = RegionId::new(physical_table_id, region_id.region_number());

            request.options.insert(
                LOGICAL_TABLE_METADATA_KEY.to_string(),
                physical_region_id.as_u64().to_string(),
            );
        }

        Ok(request)
    }
}

fn prepare_partition_expr(
    region_id: RegionId,
    partition_exprs: &HashMap<RegionNumber, String>,
) -> Partition {
    let expr = partition_exprs.get(&region_id.region_number()).cloned();
    if expr.is_none() {
        warn!("region {} has no partition expr", region_id);
    }

    Partition {
        expression: expr.unwrap_or_default(),
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use store_api::storage::{RegionId, RegionNumber};

    use super::*;
    use crate::key::test_utils;

    #[test]
    fn test_create_sparse_reserved_column_ids() {
        let mut expr = CreateTableExpr {
            engine: MITO_ENGINE.into(),
            table_options: HashMap::from([(PRIMARY_KEY_ENCODING.into(), "sparse".into())]),
            primary_keys: vec![
                DATA_SCHEMA_TABLE_ID_COLUMN_NAME.into(),
                DATA_SCHEMA_TSID_COLUMN_NAME.into(),
                "job".into(),
            ],
            time_index: "ts".into(),
            column_defs: [
                ("ts", ColumnDataType::TimestampMillisecond),
                (DATA_SCHEMA_TABLE_ID_COLUMN_NAME, ColumnDataType::Uint32),
                (DATA_SCHEMA_TSID_COLUMN_NAME, ColumnDataType::Uint64),
                ("job", ColumnDataType::String),
            ]
            .into_iter()
            .map(|(name, data_type)| ColumnDef {
                name: name.into(),
                data_type: data_type as i32,
                is_nullable: false,
                ..Default::default()
            })
            .collect(),
            ..Default::default()
        };
        let template = build_template(&expr, FIRST_COLUMN_ID).unwrap();
        assert_eq!(
            template.primary_key,
            vec![ReservedColumnId::table_id(), ReservedColumnId::tsid(), 4]
        );
        assert_eq!(
            template.column_defs[1].column_id,
            ReservedColumnId::table_id()
        );
        assert_eq!(template.column_defs[2].column_id, ReservedColumnId::tsid());
        // The names alone must not change ordinary dense-table column allocation.
        expr.table_options.clear();
        assert_eq!(
            build_template(&expr, FIRST_COLUMN_ID).unwrap().primary_key,
            vec![2, 3, 4]
        );
    }

    #[test]
    fn test_build_template_column_ids_start_from_one() {
        let expr = CreateTableExpr {
            engine: MITO_ENGINE.into(),
            time_index: "ts".into(),
            primary_keys: vec!["host".into()],
            column_defs: [
                ("host", ColumnDataType::String),
                ("ts", ColumnDataType::TimestampMillisecond),
                ("cpu", ColumnDataType::Float64),
            ]
            .into_iter()
            .map(|(name, data_type)| ColumnDef {
                name: name.into(),
                data_type: data_type as i32,
                is_nullable: false,
                ..Default::default()
            })
            .collect(),
            ..Default::default()
        };

        let template = build_template(&expr, FIRST_COLUMN_ID).unwrap();
        let column_ids: Vec<ColumnId> = template.column_defs.iter().map(|c| c.column_id).collect();
        assert_eq!(column_ids, vec![1, 2, 3]);
        assert_eq!(template.primary_key, vec![1]);
    }

    #[test]
    fn test_build_one_sets_partition_expr_per_region() {
        // minimal template
        let template = CreateRequest {
            region_id: 0,
            engine: "mito".to_string(),
            column_defs: vec![],
            primary_key: vec![],
            path: String::new(),
            options: Default::default(),
            partition: None,
            requirements: None,
        };
        let builder = CreateRequestBuilder::new(template, None);

        let mut partition_exprs: HashMap<RegionNumber, String> = HashMap::new();
        let expr_a =
            r#"{"Expr":{"lhs":{"Column":"a"},"op":"Eq","rhs":{"Value":{"UInt32":1}}}}"#.to_string();
        partition_exprs.insert(0, expr_a.clone());

        let r0 = builder
            .build_one(
                RegionId::new(42, 0),
                "/p".to_string(),
                &Default::default(),
                &partition_exprs,
            )
            .unwrap();
        assert_eq!(r0.partition.as_ref().unwrap().expression, expr_a);
        assert_eq!(
            r0.requirements.map(RegionRequirements::from),
            Some(RegionRequirements::empty())
        );
    }

    #[test]
    fn test_build_one_sets_explicit_requirements() {
        let template = CreateRequest {
            region_id: 0,
            engine: "mito".to_string(),
            column_defs: vec![],
            primary_key: vec![],
            path: String::new(),
            options: Default::default(),
            partition: None,
            requirements: None,
        };
        let builder = CreateRequestBuilder::new(template, None)
            .with_requirements(RegionRequirements::object_storage());

        let request = builder
            .build_one(
                RegionId::new(42, 0),
                "/p".to_string(),
                &Default::default(),
                &Default::default(),
            )
            .unwrap();

        assert_eq!(
            request.requirements.map(RegionRequirements::from),
            Some(RegionRequirements::object_storage())
        );
    }

    fn template_column_ids(template: &CreateRequest) -> (Vec<ColumnId>, Vec<ColumnId>) {
        (
            template.column_defs.iter().map(|c| c.column_id).collect(),
            template.primary_key.clone(),
        )
    }

    #[test]
    fn test_build_template_from_persisted_table_info_keeps_recorded_ids() {
        let mut table_info = test_utils::new_test_table_info(42);
        table_info.meta.column_ids = vec![10, 20, 30];
        table_info.meta.next_column_id = 31;
        let template = build_template_from_persisted_table_info(&table_info).unwrap();
        assert_eq!(template_column_ids(&template), (vec![10, 20, 30], vec![10]));

        // Tables created after ids became 1-based.
        table_info.meta.column_ids = vec![1, 2, 3];
        table_info.meta.next_column_id = 4;
        let template = build_template_from_persisted_table_info(&table_info).unwrap();
        assert_eq!(template_column_ids(&template), (vec![1, 2, 3], vec![1]));

        // Legacy tables without recorded ids: `next_column_id == num_columns` means zero-based.
        table_info.meta.column_ids = vec![];
        table_info.meta.next_column_id = 3;
        let template = build_template_from_persisted_table_info(&table_info).unwrap();
        assert_eq!(template_column_ids(&template), (vec![0, 1, 2], vec![0]));
    }

    #[test]
    fn test_build_template_from_raw_table_info_honors_first_column_id() {
        let table_info = test_utils::new_test_table_info(42);
        let template = build_template_from_raw_table_info(&table_info, 0).unwrap();
        assert_eq!(template_column_ids(&template), (vec![0, 1, 2], vec![0]));
        let template = build_template_from_raw_table_info(&table_info, FIRST_COLUMN_ID).unwrap();
        assert_eq!(template_column_ids(&template), (vec![1, 2, 3], vec![1]));
    }

    #[test]
    fn test_build_template_for_physical_table_primary_key_matches_indices() {
        let mut table_info = test_utils::new_test_table_info(42);
        table_info.meta.primary_key_indices = vec![0, 2];
        table_info.meta.column_ids = vec![10, 20, 30];

        let template = build_template_from_raw_table_info_for_physical_table(&table_info).unwrap();
        assert_eq!(template.primary_key, vec![10, 30]);
    }
}
