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

use std::collections::{HashMap, HashSet};

use api::region::RegionResponse;
use api::v1::SemanticType;
use common_query::native_histogram::is_native_histogram_value_type;
use common_telemetry::{debug, info};
use datatypes::schema::{SkippingIndexOptions, SkippingIndexType};
use mito2::engine::MitoEngine;
use snafu::ResultExt;
use store_api::metadata::{ColumnMetadata, RegionMetadataRef};
use store_api::region_engine::RegionEngine;
use store_api::region_request::{
    AddColumn, AffectedRows, AlterKind, RegionAlterRequest, RegionRequest,
};
use store_api::storage::consts::ReservedColumnId;
use store_api::storage::{ConcreteDataType, RegionId};

use crate::engine::{IndexOptions, validate_shared_column};
use crate::error::{
    AddingFieldColumnSnafu, ColumnTypeMismatchSnafu, ForbiddenPhysicalAlterSnafu,
    MitoReadOperationSnafu, MitoWriteOperationSnafu, Result, SetSkippingIndexOptionSnafu,
};
use crate::metrics::{FORBIDDEN_OPERATION_COUNT, MITO_DDL_DURATION, PHYSICAL_COLUMN_COUNT};
use crate::utils;

/// This is a generic handler like [MetricEngine](crate::engine::MetricEngine). It
/// will handle all the data related operations across physical tables. Thus
/// every operation should be associated to a [RegionId], which is the physical
/// table id + region sequence. This handler will transform the region group by
/// itself.
pub struct DataRegion {
    mito: MitoEngine,
}

impl DataRegion {
    pub(crate) fn new(mito: MitoEngine) -> Self {
        Self { mito }
    }

    /// Adds nullable columns to the shared physical region. Zero IDs request
    /// legacy allocation. Nonzero IDs must match existing columns or be free
    /// for new columns. A batch cannot mix allocation modes for new columns.
    ///
    /// Callers must hold the column-add lock of the physical region, otherwise two
    /// concurrent requests could read the same metadata and assign one column id to
    /// different columns. Use
    /// [MetricEngineInner::add_physical_columns](crate::engine::MetricEngineInner::add_physical_columns).
    pub async fn add_columns(
        &self,
        physical_region_id: RegionId,
        columns: Vec<ColumnMetadata>,
        index_options: IndexOptions,
    ) -> Result<()> {
        // Return early if no new columns are added.
        if columns.is_empty() {
            return Ok(());
        }

        let Some((new_column_count, request)) = self
            .assemble_alter_request(physical_region_id, columns, index_options)
            .await?
        else {
            // Every requested column already exists.
            return Ok(());
        };

        let _timer = MITO_DDL_DURATION.start_timer();

        let _ = self
            .mito
            .handle_request(utils::to_data_region_id(physical_region_id), request)
            .await
            .context(MitoWriteOperationSnafu)?;

        PHYSICAL_COLUMN_COUNT.add(new_column_count as _);

        Ok(())
    }

    /// Generate wrapped [RegionAlterRequest] with given [ColumnMetadata].
    ///
    /// Columns that the physical region already has are not added again: their
    /// definitions are validated and their persisted column ids are reused.
    /// Returns `None` if every given column already exists.
    async fn assemble_alter_request(
        &self,
        physical_region_id: RegionId,
        columns: Vec<ColumnMetadata>,
        index_options: IndexOptions,
    ) -> Result<Option<(usize, RegionRequest)>> {
        let region_metadata = self.physical_metadata(physical_region_id).await?;
        let region_id = region_metadata.region_id;

        // The caller derives the columns to add from a cached schema that a cancelled or
        // concurrent alter may have left behind, so the names are checked against the
        // real metadata instead of being trusted.
        let mut seen: HashMap<String, usize> = HashMap::with_capacity(columns.len());
        let mut columns_to_add = Vec::with_capacity(columns.len());
        for column in columns {
            let name = column.column_schema.name.clone();
            if let Some(existing) = region_metadata.column_by_name(&name) {
                validate_shared_column(region_id, existing, &column)?;
                continue;
            }
            // The batch itself may repeat a column that is not installed yet: the duplicate
            // must agree with the first occurrence, and only one of them is added.
            if let Some(&index) = seen.get(&name) {
                validate_shared_column(region_id, &columns_to_add[index], &column)?;
                continue;
            }
            seen.insert(name, columns_to_add.len());
            columns_to_add.push(column);
        }

        if columns_to_add.is_empty() {
            debug!("No new columns to add to physical region {region_id:?}");
            return Ok(None);
        }
        let new_column_count = columns_to_add.len();

        // A logical ADD never allocates ID zero: a physical table already
        // has a time index. Older metasrvs leave new IDs unassigned.
        let mut assigned = HashSet::new();
        let legacy = columns_to_add[0].column_id == 0;
        for column in &columns_to_add {
            let id = column.column_id;
            snafu::ensure!(
                (id == 0) == legacy
                    && (legacy
                        || (!ReservedColumnId::is_reserved(id)
                            && region_metadata.column_by_id(id).is_none()
                            && assigned.insert(id))),
                crate::error::InvalidRequestSnafu {
                    region_id,
                    reason: format!(
                        "Conflicting physical column ID {id} for {}",
                        column.column_schema.name
                    ),
                }
            );
        }

        if legacy {
            let first = 1 + region_metadata
                .column_metadatas
                .iter()
                .map(|c| c.column_id)
                .filter(|id| !ReservedColumnId::is_reserved(*id))
                .max()
                .unwrap_or(0);
            for (offset, column) in columns_to_add.iter_mut().enumerate() {
                column.column_id = first + offset as u32;
            }
        }

        let new_columns = columns_to_add
            .into_iter()
            .map(|mut c| {
                match c.semantic_type {
                    SemanticType::Tag => {
                        if !c.column_schema.data_type.is_string() {
                            return ColumnTypeMismatchSnafu {
                                column: &c.column_schema.name,
                                expect: ConcreteDataType::string_datatype(),
                                actual: c.column_schema.data_type.clone(),
                            }
                            .fail();
                        }
                    }
                    // Field columns can only be added to the shared physical
                    // table for native histograms; ordinary metric fields are
                    // created with the logical table.
                    SemanticType::Field
                        if is_native_histogram_value_type(&c.column_schema.data_type) => {}
                    _ => {
                        return AddingFieldColumnSnafu {
                            name: &c.column_schema.name,
                        }
                        .fail();
                    }
                }

                c.column_schema.set_nullable();
                if c.semantic_type == SemanticType::Tag {
                    match index_options {
                        IndexOptions::None => {}
                        IndexOptions::Inverted => {
                            c.column_schema.set_inverted_index(true);
                        }
                        IndexOptions::Skipping {
                            granularity,
                            false_positive_rate,
                        } => {
                            c.column_schema
                                .set_skipping_options(
                                    &SkippingIndexOptions::new(
                                        granularity,
                                        false_positive_rate,
                                        SkippingIndexType::BloomFilter,
                                    )
                                    .context(SetSkippingIndexOptionSnafu)?,
                                )
                                .context(SetSkippingIndexOptionSnafu)?;
                        }
                    }
                }

                Ok(AddColumn {
                    column_metadata: c.clone(),
                    location: None,
                })
            })
            .collect::<Result<_>>()?;

        debug!("Adding (Column id assigned) columns {new_columns:?} to region {region_id:?}");
        // assemble alter request
        let alter_request = RegionRequest::Alter(RegionAlterRequest {
            kind: AlterKind::AddColumns {
                columns: new_columns,
            },
        });

        Ok(Some((new_column_count, alter_request)))
    }

    pub async fn write_data(
        &self,
        region_id: RegionId,
        request: RegionRequest,
    ) -> Result<AffectedRows> {
        let region_id = utils::to_data_region_id(region_id);
        self.mito
            .handle_request(region_id, request)
            .await
            .context(MitoWriteOperationSnafu)
            .map(|result| result.affected_rows)
    }

    /// Returns the current physical schema, including columns installed by an ALTER.
    pub async fn physical_metadata(
        &self,
        physical_region_id: RegionId,
    ) -> Result<RegionMetadataRef> {
        self.mito
            .get_metadata(utils::to_data_region_id(physical_region_id))
            .await
            .context(MitoReadOperationSnafu)
    }

    pub async fn alter_region_options(
        &self,
        region_id: RegionId,
        request: RegionAlterRequest,
    ) -> Result<RegionResponse> {
        match request.kind {
            AlterKind::SetRegionOptions { options: _ }
            | AlterKind::UnsetRegionOptions { keys: _ }
            | AlterKind::SetIndexes { options: _ }
            | AlterKind::UnsetIndexes { options: _ }
            | AlterKind::SetJsonSettings { .. }
            | AlterKind::SyncColumns { .. } => {
                let region_id = utils::to_data_region_id(region_id);
                self.mito
                    .handle_request(region_id, RegionRequest::Alter(request))
                    .await
                    .context(MitoWriteOperationSnafu)
            }
            _ => {
                info!(
                    "Metric region received alter request {request:?} on physical region {region_id:?}"
                );
                FORBIDDEN_OPERATION_COUNT.inc();

                ForbiddenPhysicalAlterSnafu.fail()
            }
        }
    }
}

#[cfg(test)]
mod test {
    use common_error::ext::ErrorExt;
    use common_error::status_code::StatusCode;
    use common_query::prelude::{greptime_timestamp, greptime_value};
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::ColumnSchema;

    use super::*;
    use crate::test_util::TestEnv;

    fn tag_column(name: &str) -> ColumnMetadata {
        ColumnMetadata {
            column_id: 0,
            semantic_type: SemanticType::Tag,
            column_schema: ColumnSchema::new(name, ConcreteDataType::string_datatype(), false),
        }
    }

    #[tokio::test]
    async fn test_assigned_physical_column_ids() {
        let env = TestEnv::new().await;
        env.init_metric_region().await;
        let region = env.default_physical_region_id();
        let data = env.data_region();
        let tag = |name, column_id| ColumnMetadata {
            column_id,
            ..tag_column(name)
        };
        for _ in 0..2 {
            data.add_columns(
                region,
                vec![tag("az", 18), tag("rack", 12)],
                IndexOptions::Inverted,
            )
            .await
            .unwrap();
        }
        let before = data.physical_metadata(region).await.unwrap();
        assert_eq!(before.column_by_name("rack").unwrap().column_id, 12);
        assert_eq!(before.column_by_name("az").unwrap().column_id, 18);
        for batch in [
            vec![tag("az", 13)],
            vec![tag("zone", 18)],
            vec![tag("zone", 19), tag("node", 19)],
            vec![tag("zone", ReservedColumnId::tsid())],
        ] {
            let err = data
                .add_columns(region, batch, IndexOptions::Inverted)
                .await
                .unwrap_err();
            assert_eq!(err.status_code(), StatusCode::InvalidArguments);
        }
        let after = data.physical_metadata(region).await.unwrap();
        assert_eq!(before.column_metadatas, after.column_metadatas);
    }

    #[tokio::test]
    async fn test_add_columns() {
        let env = TestEnv::new().await;
        env.init_metric_region().await;

        let current_version = env
            .mito()
            .get_metadata(utils::to_data_region_id(env.default_physical_region_id()))
            .await
            .unwrap()
            .schema_version;
        // TestEnv will create a logical region which changes the version to 1.
        assert_eq!(current_version, 1);

        let new_columns = vec![
            ColumnMetadata {
                column_id: 0,
                semantic_type: SemanticType::Tag,
                column_schema: ColumnSchema::new(
                    "tag2",
                    ConcreteDataType::string_datatype(),
                    false,
                ),
            },
            ColumnMetadata {
                column_id: 0,
                semantic_type: SemanticType::Tag,
                column_schema: ColumnSchema::new(
                    "tag3",
                    ConcreteDataType::string_datatype(),
                    false,
                ),
            },
        ];
        env.data_region()
            .add_columns(
                env.default_physical_region_id(),
                new_columns,
                IndexOptions::Inverted,
            )
            .await
            .unwrap();

        let new_metadata = env
            .mito()
            .get_metadata(utils::to_data_region_id(env.default_physical_region_id()))
            .await
            .unwrap();
        let column_names = new_metadata
            .column_metadatas
            .iter()
            .map(|c| &c.column_schema.name)
            .collect::<Vec<_>>();
        let expected = vec![
            greptime_timestamp(),
            greptime_value(),
            "__table_id",
            "__tsid",
            "job",
            "tag2",
            "tag3",
        ];
        assert_eq!(column_names, expected);
    }

    // Only string is allowed for tag column
    #[tokio::test]
    async fn test_add_invalid_column() {
        let env = TestEnv::new().await;
        env.init_metric_region().await;

        let new_columns = vec![ColumnMetadata {
            column_id: 0,
            semantic_type: SemanticType::Tag,
            column_schema: ColumnSchema::new("tag2", ConcreteDataType::int64_datatype(), false),
        }];
        let error = env
            .data_region()
            .add_columns(
                env.default_physical_region_id(),
                new_columns,
                IndexOptions::Inverted,
            )
            .await
            .unwrap_err();
        assert_eq!(error.status_code(), StatusCode::SchemaTypeMismatch);
        assert_eq!(
            error.output_msg(),
            format!(
                "Column 'tag2' type mismatch: expected {:?}, got {:?}",
                ConcreteDataType::string_datatype(),
                ConcreteDataType::int64_datatype(),
            ),
        );
    }

    // A duplicate column inside one batch must agree with the first occurrence instead of
    // being dropped silently.
    #[tokio::test]
    async fn test_add_columns_rejects_conflicting_duplicates() {
        let env = TestEnv::new().await;
        env.init_metric_region().await;
        let physical_region_id = env.default_physical_region_id();
        let data_region_id = utils::to_data_region_id(physical_region_id);

        let conflicting = ColumnMetadata {
            column_id: 0,
            semantic_type: SemanticType::Field,
            column_schema: ColumnSchema::new("dup", ConcreteDataType::float64_datatype(), false),
        };
        let result = env
            .data_region()
            .add_columns(
                physical_region_id,
                vec![tag_column("dup"), conflicting],
                IndexOptions::Inverted,
            )
            .await;

        assert!(result.is_err());
        assert!(
            env.mito()
                .get_metadata(data_region_id)
                .await
                .unwrap()
                .column_by_name("dup")
                .is_none()
        );
    }

    // A retry passes the column it added before, because the caller derives the columns to
    // add from a cache that a cancelled request may not have refreshed. The column keeps the
    // id it was installed with.
    #[tokio::test]
    async fn test_add_columns_reuses_the_existing_column_id() {
        let env = TestEnv::new().await;
        env.init_metric_region().await;
        let physical_region_id = env.default_physical_region_id();
        let data_region_id = utils::to_data_region_id(physical_region_id);

        env.data_region()
            .add_columns(
                physical_region_id,
                vec![tag_column("tag2")],
                IndexOptions::Inverted,
            )
            .await
            .unwrap();
        let tag2_id = env
            .mito()
            .get_metadata(data_region_id)
            .await
            .unwrap()
            .column_by_name("tag2")
            .unwrap()
            .column_id;

        env.data_region()
            .add_columns(
                physical_region_id,
                vec![tag_column("tag2"), tag_column("tag3")],
                IndexOptions::Inverted,
            )
            .await
            .unwrap();

        let metadata = env.mito().get_metadata(data_region_id).await.unwrap();
        assert_eq!(metadata.column_by_name("tag2").unwrap().column_id, tag2_id);
        assert_eq!(
            metadata.column_by_name("tag3").unwrap().column_id,
            tag2_id + 1
        );
    }

    // Adding only columns that already exist must not submit an ALTER at all.
    #[tokio::test]
    async fn test_add_columns_skips_the_alter_when_all_columns_exist() {
        let env = TestEnv::new().await;
        env.init_metric_region().await;
        let physical_region_id = env.default_physical_region_id();
        let data_region_id = utils::to_data_region_id(physical_region_id);

        env.data_region()
            .add_columns(
                physical_region_id,
                vec![tag_column("tag2")],
                IndexOptions::Inverted,
            )
            .await
            .unwrap();
        let metadata = env.mito().get_metadata(data_region_id).await.unwrap();
        let version = metadata.schema_version;

        env.data_region()
            .add_columns(
                physical_region_id,
                vec![tag_column("tag2")],
                IndexOptions::Inverted,
            )
            .await
            .unwrap();

        let metadata = env.mito().get_metadata(data_region_id).await.unwrap();
        assert_eq!(metadata.schema_version, version);
        assert_eq!(
            metadata
                .column_metadatas
                .iter()
                .filter(|column| column.column_schema.name == "tag2")
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn test_metric_sync_columns_rejects_field_id_rebind() {
        let env = TestEnv::new().await;
        env.init_metric_region().await;
        let physical_region_id = env.default_physical_region_id();
        let data_region_id = utils::to_data_region_id(physical_region_id);

        let before = env.mito().get_metadata(data_region_id).await.unwrap();
        let field = before
            .column_metadatas
            .iter()
            .find(|c| c.semantic_type == SemanticType::Field)
            .unwrap();
        let field_id = field.column_id;
        let field_name = field.column_schema.name.clone();

        let mut rebound = before.column_metadatas.clone();
        rebound
            .iter_mut()
            .find(|c| c.column_id == field_id)
            .unwrap()
            .column_schema
            .name = "rebound_field".to_string();

        let err = env
            .data_region()
            .alter_region_options(
                physical_region_id,
                RegionAlterRequest {
                    kind: AlterKind::SyncColumns {
                        column_metadatas: rebound,
                        primary_key: vec![],
                    },
                },
            )
            .await
            .unwrap_err();
        assert_eq!(err.status_code(), StatusCode::InvalidArguments);
        let msg = format!("{err:?}");
        assert!(msg.contains(&field_id.to_string()), "{msg}");
        assert!(msg.contains(&field_name), "{msg}");
        assert!(msg.contains("rebound_field"), "{msg}");

        let after = env.mito().get_metadata(data_region_id).await.unwrap();
        assert_eq!(after.schema_version, before.schema_version);
        assert_eq!(after.column_metadatas, before.column_metadatas);
    }
}
