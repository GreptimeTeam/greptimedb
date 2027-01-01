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

mod extract_new_columns;

use std::collections::HashMap;

use api::v1::SemanticType;
use common_query::native_histogram::is_native_histogram_value_type;
use common_telemetry::info;
use common_time::{FOREVER, Timestamp};
use datatypes::data_type::ConcreteDataType;
use datatypes::schema::{COMPRESSION_KEY, ColumnSchema, SkippingIndexOptions};
use datatypes::value::Value;
use mito2::engine::MITO_ENGINE_NAME;
use snafu::{OptionExt, ResultExt, ensure};
use store_api::metadata::ColumnMetadata;
use store_api::metric_engine_consts::{
    ALTER_PHYSICAL_EXTENSION_KEY, DATA_REGION_SUBDIR, DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
    DATA_SCHEMA_TSID_COLUMN_NAME, LOGICAL_TABLE_METADATA_KEY, METADATA_REGION_SUBDIR,
    METADATA_SCHEMA_KEY_COLUMN_INDEX, METADATA_SCHEMA_KEY_COLUMN_NAME,
    METADATA_SCHEMA_TIMESTAMP_COLUMN_INDEX, METADATA_SCHEMA_TIMESTAMP_COLUMN_NAME,
    METADATA_SCHEMA_VALUE_COLUMN_INDEX, METADATA_SCHEMA_VALUE_COLUMN_NAME,
    is_metric_engine_internal_column,
};
use store_api::mito_engine_options::{TTL_KEY, WAL_OPTIONS_KEY};
use store_api::region_engine::RegionEngine;
use store_api::region_request::{AffectedRows, PathType, RegionCreateRequest, RegionRequest};
use store_api::storage::RegionId;
use store_api::storage::consts::ReservedColumnId;

use crate::engine::MetricEngineInner;
use crate::engine::create::extract_new_columns::extract_new_columns;
use crate::engine::options::{PhysicalRegionOptions, set_data_region_options};
use crate::engine::region_metadata;
use crate::error::{
    ColumnTypeMismatchSnafu, ConflictRegionOptionSnafu, CreateMitoRegionSnafu,
    InternalColumnOccupiedSnafu, InvalidMetadataSnafu, MissingRegionOptionSnafu,
    MultipleFieldColumnSnafu, NoFieldColumnSnafu, ParseRegionIdSnafu, PhysicalRegionNotFoundSnafu,
    Result, UnexpectedRequestSnafu,
};
use crate::utils::{
    self, append_manifest_info, encode_manifest_info_to_extensions, to_data_region_id,
    to_metadata_region_id,
};

const DEFAULT_TABLE_ID_SKIPPING_INDEX_GRANULARITY: u32 = 1024;
const DEFAULT_TABLE_ID_SKIPPING_INDEX_FALSE_POSITIVE_RATE: f64 = 0.01;

impl MetricEngineInner {
    pub async fn create_regions(
        &self,
        mut requests: Vec<(RegionId, RegionCreateRequest)>,
        extension_return_value: &mut HashMap<String, Vec<u8>>,
    ) -> Result<AffectedRows> {
        if requests.is_empty() {
            return Ok(0);
        }

        for (_, request) in requests.iter() {
            Self::verify_region_create_request(request)?;
        }

        let first_request = &requests.first().unwrap().1;
        if first_request.is_physical_table() {
            ensure!(
                requests.len() == 1,
                UnexpectedRequestSnafu {
                    reason: "Physical table must be created with single request".to_string(),
                }
            );
            let (region_id, request) = requests.pop().unwrap();
            self.create_physical_region(region_id, request, extension_return_value)
                .await?;

            return Ok(0);
        } else if first_request
            .options
            .contains_key(LOGICAL_TABLE_METADATA_KEY)
        {
            if requests.len() == 1 {
                let request = &requests.first().unwrap().1;
                let physical_region_id = parse_physical_region_id(request)?;
                let mut manifest_infos = Vec::with_capacity(1);
                self.create_logical_regions(physical_region_id, requests, extension_return_value)
                    .await?;
                append_manifest_info(&self.mito, physical_region_id, &mut manifest_infos);
                encode_manifest_info_to_extensions(&manifest_infos, extension_return_value)?;
                self.metadata_region
                    .wait_durable([physical_region_id])
                    .await?;
            } else {
                let grouped_requests =
                    group_create_logical_region_requests_by_physical_region_id(requests)?;
                let physical_region_ids = grouped_requests.keys().copied().collect::<Vec<_>>();
                let mut manifest_infos = Vec::with_capacity(grouped_requests.len());
                for (physical_region_id, requests) in grouped_requests {
                    self.create_logical_regions(
                        physical_region_id,
                        requests,
                        extension_return_value,
                    )
                    .await?;
                    append_manifest_info(&self.mito, physical_region_id, &mut manifest_infos);
                }
                encode_manifest_info_to_extensions(&manifest_infos, extension_return_value)?;
                self.metadata_region
                    .wait_durable(physical_region_ids)
                    .await?;
            }
        } else {
            return MissingRegionOptionSnafu {}.fail();
        }

        Ok(0)
    }

    /// Initialize a physical metric region at given region id.
    async fn create_physical_region(
        &self,
        region_id: RegionId,
        request: RegionCreateRequest,
        extension_return_value: &mut HashMap<String, Vec<u8>>,
    ) -> Result<()> {
        let physical_region_options = PhysicalRegionOptions::try_from(&request.options)?;
        let (data_region_id, metadata_region_id) = Self::transform_region_id(region_id);
        let create_metadata_region_request = self.create_request_for_metadata_region(&request);
        let create_data_region_request = self.create_request_for_data_region(&request)?;
        let physical_columns = create_data_region_request
            .column_metadatas
            .iter()
            .map(|metadata| (metadata.column_schema.name.clone(), metadata.clone()))
            .collect::<HashMap<_, _>>();
        let time_index_unit = create_data_region_request
            .column_metadatas
            .iter()
            .find_map(|metadata| {
                if metadata.semantic_type == SemanticType::Timestamp {
                    metadata
                        .column_schema
                        .data_type
                        .as_timestamp()
                        .map(|data_type| data_type.unit())
                } else {
                    None
                }
            })
            .context(UnexpectedRequestSnafu {
                reason: "No time index column found",
            })?;

        let _lifecycle_guard = self.lock_physical_region_lifecycle(data_region_id).await;

        // create metadata region
        self.mito
            .handle_request(
                metadata_region_id,
                RegionRequest::Create(create_metadata_region_request),
            )
            .await
            .with_context(|_| CreateMitoRegionSnafu {
                region_type: METADATA_REGION_SUBDIR,
            })?;

        // create data region
        let data_result = async {
            let response = self
                .mito
                .handle_request(
                    data_region_id,
                    RegionRequest::Create(create_data_region_request),
                )
                .await
                .with_context(|_| CreateMitoRegionSnafu {
                    region_type: DATA_REGION_SUBDIR,
                })?;
            let primary_key_encoding = self.mito.get_primary_key_encoding(data_region_id).context(
                PhysicalRegionNotFoundSnafu {
                    region_id: data_region_id,
                },
            )?;
            Ok((response, primary_key_encoding))
        }
        .await;

        let (response, primary_key_encoding) = match data_result {
            Ok(result) => result,
            Err(err) => {
                if !self
                    .state
                    .read()
                    .unwrap()
                    .exist_physical_region(data_region_id)
                {
                    if self.mito.is_region_exists(data_region_id) {
                        self.close_mito_subregion(region_id, data_region_id).await;
                    }
                    if self.mito.is_region_exists(metadata_region_id) {
                        self.close_mito_subregion(region_id, metadata_region_id)
                            .await;
                    }
                }
                return Err(err);
            }
        };
        extension_return_value.extend(response.extensions);

        info!(
            "Created physical metric region {region_id}, primary key encoding={primary_key_encoding}, physical_region_options={physical_region_options:?}"
        );

        // remember this table
        self.state.write().unwrap().add_physical_region(
            data_region_id,
            physical_columns,
            primary_key_encoding,
            physical_region_options,
            time_index_unit,
        );

        Ok(())
    }

    /// Create multiple logical regions on the same physical region.
    async fn create_logical_regions(
        &self,
        physical_region_id: RegionId,
        requests: Vec<(RegionId, RegionCreateRequest)>,
        extension_return_value: &mut HashMap<String, Vec<u8>>,
    ) -> Result<()> {
        let data_region_id = utils::to_data_region_id(physical_region_id);

        let unit = self
            .state
            .read()
            .unwrap()
            .physical_region_time_index_unit(physical_region_id)
            .context(PhysicalRegionNotFoundSnafu {
                region_id: data_region_id,
            })?;
        // Checks the time index unit of each request.
        for (_, request) in &requests {
            // Safety: verify_region_create_request() ensures that the request is valid.
            let time_index_column = request
                .column_metadatas
                .iter()
                .find(|col| col.semantic_type == SemanticType::Timestamp)
                .unwrap();
            let request_unit = time_index_column
                .column_schema
                .data_type
                .as_timestamp()
                .unwrap()
                .unit();
            ensure!(
                request_unit == unit,
                UnexpectedRequestSnafu {
                    reason: format!(
                        "Metric has differenttime unit ({:?}) than the physical region ({:?})",
                        request_unit, unit
                    ),
                }
            );
        }

        // Filters out the requests that the logical region already exists
        let requests = {
            let state = self.state.read().unwrap();
            let mut skipped = Vec::with_capacity(requests.len());
            let mut kept_requests = Vec::with_capacity(requests.len());

            for (region_id, mut request) in requests {
                // Legacy CREATE carries logical ordinals. Normalize these to the
                // same unassigned ID used by legacy logical ALTER.
                if !request
                    .options
                    .contains_key(store_api::metric_engine_consts::METRIC_ASSIGNED_COLUMN_IDS_KEY)
                {
                    for column in &mut request.column_metadatas {
                        column.column_id = 0;
                    }
                }
                if state.is_logical_region_exist(region_id) {
                    skipped.push(region_id);
                } else {
                    kept_requests.push((region_id, request));
                }
            }

            // log skipped regions
            if !skipped.is_empty() {
                info!(
                    "Skipped creating logical regions {skipped:?} because they already exist",
                    skipped = skipped
                );
            }
            kept_requests
        };

        // Finds new columns to add to physical region
        let mut new_column_indices = HashMap::new();
        let mut new_columns = Vec::new();

        let index_option = {
            let state = &self.state.read().unwrap();
            let region_state = state
                .physical_region_states()
                .get(&data_region_id)
                .with_context(|| PhysicalRegionNotFoundSnafu {
                    region_id: data_region_id,
                })?;
            let physical_columns = region_state.physical_columns();

            extract_new_columns(
                &requests,
                physical_columns,
                &mut new_column_indices,
                &mut new_columns,
            )?;
            region_state.options().index
        };

        // TODO(weny): we dont need to pass a mutable new_columns here.
        self.add_physical_columns(physical_region_id, new_columns, index_option)
            .await?;

        let physical_metadata = self
            .data_region
            .physical_metadata(physical_region_id)
            .await?;
        let logical_regions = requests
            .iter()
            .map(|(region_id, _)| *region_id)
            .collect::<Vec<_>>();
        // The physical region now has every requested column, either because this call
        // added it or because it was already there with the same definition.
        let mut logical_region_columns = Vec::with_capacity(requests.len());
        for (region_id, request) in &requests {
            let mut column_metadata = HashMap::with_capacity(request.column_metadatas.len());
            for metadata in &request.column_metadatas {
                let name = metadata.column_schema.name.as_str();
                let column = region_metadata::physical_column(&physical_metadata, name)?;
                column_metadata.insert(name, column);
            }
            logical_region_columns.push((*region_id, column_metadata));
        }
        // Intern the definitions this call writes before writing them: the metadata region will
        // hold exactly these columns for the new logical regions, see the state update below.
        let mut created_logical_columns = Vec::with_capacity(logical_region_columns.len());
        for (region_id, columns) in &logical_region_columns {
            let columns = self.intern_logical_columns_to_write(
                physical_region_id,
                columns.values().map(|column| (*column).clone()),
            )?;
            created_logical_columns.push((*region_id, columns));
        }

        self.cache_new_physical_columns(&physical_metadata, new_column_indices.keys().copied())?;

        let encoded_physical_columns =
            self.encode_physical_columns(physical_region_id, &physical_metadata)?;
        extension_return_value.insert(
            ALTER_PHYSICAL_EXTENSION_KEY.to_string(),
            encoded_physical_columns.as_slice().to_vec(),
        );

        // Writes logical regions metadata to metadata region
        self.metadata_region
            .add_logical_regions(physical_region_id, true, logical_region_columns.into_iter())
            .await?;

        {
            let mut state = self.state.write().unwrap();
            state.add_logical_regions(physical_region_id, logical_regions.clone());
            // The write just stored these columns for logical regions this engine did not know,
            // and a retry of a failed attempt writes the same definitions for the same region ids,
            // so the metadata region holds exactly the columns published here. The logical region
            // locks are registered only after this update, so no ALTER or DROP can write other
            // columns for them first, and a load that finds the regions published here serves
            // these columns. Publishing them keeps the first write after CREATE from loading every
            // other logical region of the metadata region into its cache.
            for (logical_region_id, columns) in created_logical_columns {
                state.set_logical_columns(logical_region_id, columns);
            }
        }
        for logical_region_id in logical_regions {
            self.metadata_region
                .open_logical_region(logical_region_id)
                .await;
        }

        Ok(())
    }

    /// Check if
    /// - internal columns are not occupied
    /// - required table option is present ([PHYSICAL_TABLE_METADATA_KEY] or
    ///   [LOGICAL_TABLE_METADATA_KEY])
    fn verify_region_create_request(request: &RegionCreateRequest) -> Result<()> {
        request.validate().context(InvalidMetadataSnafu)?;

        let name_to_index = request
            .column_metadatas
            .iter()
            .enumerate()
            .map(|(idx, metadata)| (metadata.column_schema.name.clone(), idx))
            .collect::<HashMap<String, usize>>();

        let table_id_col_def = request.column_metadatas.iter().any(is_metric_name_col);
        let tsid_col_def = request.column_metadatas.iter().any(is_tsid_col);

        // check if internal columns are not occupied or defined in the request
        ensure!(
            !name_to_index.contains_key(DATA_SCHEMA_TABLE_ID_COLUMN_NAME) || table_id_col_def,
            InternalColumnOccupiedSnafu {
                column: DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
            }
        );
        ensure!(
            !name_to_index.contains_key(DATA_SCHEMA_TSID_COLUMN_NAME) || tsid_col_def,
            InternalColumnOccupiedSnafu {
                column: DATA_SCHEMA_TSID_COLUMN_NAME,
            }
        );

        // check if required table option is present
        ensure!(
            request.is_physical_table() || request.options.contains_key(LOGICAL_TABLE_METADATA_KEY),
            MissingRegionOptionSnafu {}
        );
        ensure!(
            !(request.is_physical_table()
                && request.options.contains_key(LOGICAL_TABLE_METADATA_KEY)),
            ConflictRegionOptionSnafu {}
        );

        if request.options.contains_key(LOGICAL_TABLE_METADATA_KEY) {
            for column in &request.column_metadatas {
                ensure!(
                    !column.column_schema.metadata().contains_key(COMPRESSION_KEY),
                    UnexpectedRequestSnafu {
                        reason: "COMPRESSION is not supported on logical tables; configure it on the physical table".to_string(),
                    }
                );
            }
        }

        // check if field columns are either a normal metric value or a native histogram.
        let mut field_cols = Vec::new();
        for col in &request.column_metadatas {
            // Verified in above steps.
            if is_metric_engine_internal_column(&col.column_schema.name) {
                continue;
            }
            match col.semantic_type {
                SemanticType::Tag => ensure!(
                    col.column_schema.data_type == ConcreteDataType::string_datatype(),
                    ColumnTypeMismatchSnafu {
                        column: &col.column_schema.name,
                        expect: ConcreteDataType::string_datatype(),
                        actual: col.column_schema.data_type.clone(),
                    }
                ),
                SemanticType::Field => {
                    field_cols.push(col);
                }
                SemanticType::Timestamp => {}
            }
        }
        if field_cols.is_empty() {
            return NoFieldColumnSnafu.fail();
        }
        if request.is_physical_table()
            && let [first, second] = field_cols.as_slice()
            && ((first.column_schema.data_type == ConcreteDataType::float64_datatype()
                && is_native_histogram_value_type(&second.column_schema.data_type))
                || (is_native_histogram_value_type(&first.column_schema.data_type)
                    && second.column_schema.data_type == ConcreteDataType::float64_datatype()))
        {
            return Ok(());
        }
        ensure!(
            field_cols.len() == 1,
            MultipleFieldColumnSnafu {
                previous: field_cols[0].column_schema.name.clone(),
                current: field_cols[1].column_schema.name.clone(),
            }
        );
        let field_col = field_cols[0];
        ensure!(
            field_col.column_schema.data_type == ConcreteDataType::float64_datatype()
                || is_native_histogram_value_type(&field_col.column_schema.data_type),
            ColumnTypeMismatchSnafu {
                column: &field_col.column_schema.name,
                expect: ConcreteDataType::float64_datatype(),
                actual: field_col.column_schema.data_type.clone(),
            }
        );
        Ok(())
    }

    /// Build data region id and metadata region id from the given region id.
    ///
    /// Return value: (data_region_id, metadata_region_id)
    fn transform_region_id(region_id: RegionId) -> (RegionId, RegionId) {
        (
            to_data_region_id(region_id),
            to_metadata_region_id(region_id),
        )
    }

    /// Build [RegionCreateRequest] for metadata region
    ///
    /// This method will append [METADATA_REGION_SUBDIR] to the given `region_dir`.
    pub fn create_request_for_metadata_region(
        &self,
        request: &RegionCreateRequest,
    ) -> RegionCreateRequest {
        // ts TIME INDEX DEFAULT 0
        let timestamp_column_metadata = ColumnMetadata {
            column_id: METADATA_SCHEMA_TIMESTAMP_COLUMN_INDEX as _,
            semantic_type: SemanticType::Timestamp,
            column_schema: ColumnSchema::new(
                METADATA_SCHEMA_TIMESTAMP_COLUMN_NAME,
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_default_constraint(Some(datatypes::schema::ColumnDefaultConstraint::Value(
                Value::Timestamp(Timestamp::new_millisecond(0)),
            )))
            .unwrap(),
        };
        // key STRING PRIMARY KEY
        let key_column_metadata = ColumnMetadata {
            column_id: METADATA_SCHEMA_KEY_COLUMN_INDEX as _,
            semantic_type: SemanticType::Tag,
            column_schema: ColumnSchema::new(
                METADATA_SCHEMA_KEY_COLUMN_NAME,
                ConcreteDataType::string_datatype(),
                false,
            ),
        };
        // val STRING
        let value_column_metadata = ColumnMetadata {
            column_id: METADATA_SCHEMA_VALUE_COLUMN_INDEX as _,
            semantic_type: SemanticType::Field,
            column_schema: ColumnSchema::new(
                METADATA_SCHEMA_VALUE_COLUMN_NAME,
                ConcreteDataType::string_datatype(),
                true,
            ),
        };

        let options = region_options_for_metadata_region(&request.options);
        RegionCreateRequest {
            engine: MITO_ENGINE_NAME.to_string(),
            column_metadatas: vec![
                timestamp_column_metadata,
                key_column_metadata,
                value_column_metadata,
            ],
            primary_key: vec![METADATA_SCHEMA_KEY_COLUMN_INDEX as _],
            options,
            table_dir: request.table_dir.clone(),
            path_type: PathType::Metadata,
            partition_expr_json: Some("".to_string()),
            requirements: request.requirements,
        }
    }

    /// Convert [RegionCreateRequest] for data region.
    ///
    /// All tag columns in the original request will be converted to value columns.
    /// Those columns real semantic type is stored in metadata region.
    ///
    /// This will also add internal columns to the request.
    pub fn create_request_for_data_region(
        &self,
        request: &RegionCreateRequest,
    ) -> Result<RegionCreateRequest> {
        let mut data_region_request = request.clone();
        let mut primary_key = vec![ReservedColumnId::table_id(), ReservedColumnId::tsid()];

        data_region_request.table_dir = request.table_dir.clone();
        data_region_request.path_type = PathType::Data;

        let table_id_col_def = request.column_metadatas.iter().any(is_metric_name_col);
        let tsid_col_def = request.column_metadatas.iter().any(is_tsid_col);

        // change nullability for tag columns
        data_region_request
            .column_metadatas
            .iter_mut()
            .for_each(|metadata| {
                if metadata.semantic_type == SemanticType::Tag
                    && !is_metric_name_col(metadata)
                    && !is_tsid_col(metadata)
                {
                    metadata.column_schema.set_nullable();
                    primary_key.push(metadata.column_id);
                }
            });

        #[cfg(feature = "enterprise")]
        let first_internal = data_region_request.column_metadatas.len();

        // add internal columns if not defined in the request
        if !table_id_col_def {
            data_region_request.column_metadatas.push(table_id_col());
        }
        if !tsid_col_def {
            data_region_request.column_metadatas.push(tsid_col());
        }
        // Repartition and restore can supply the original columns. Preserve their
        // index settings, including an explicit UNSET, rather than reapplying defaults.
        #[cfg(feature = "enterprise")]
        if data_region_request
            .options
            .remove(store_api::metric_engine_consts::METRIC_INTERNAL_KLL_KEY)
            .is_some()
            && self.supports_kll
        {
            for column in &mut data_region_request.column_metadatas[first_internal..] {
                column
                    .column_schema
                    .set_kll_options(&datatypes::schema::KllOptions::default())
                    .context(crate::error::SetKllIndexOptionSnafu)?;
            }
        }
        data_region_request.primary_key = primary_key;

        // set data region options
        set_data_region_options(&mut data_region_request.options);

        Ok(data_region_request)
    }
}

fn table_id_col() -> ColumnMetadata {
    ColumnMetadata {
        column_id: ReservedColumnId::table_id(),
        semantic_type: SemanticType::Tag,
        column_schema: ColumnSchema::new(
            DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
            ConcreteDataType::uint32_datatype(),
            false,
        )
        .with_skipping_options(SkippingIndexOptions::new_unchecked(
            DEFAULT_TABLE_ID_SKIPPING_INDEX_GRANULARITY,
            DEFAULT_TABLE_ID_SKIPPING_INDEX_FALSE_POSITIVE_RATE,
            datatypes::schema::SkippingIndexType::BloomFilter,
        ))
        .unwrap(),
    }
}

fn tsid_col() -> ColumnMetadata {
    ColumnMetadata {
        column_id: ReservedColumnId::tsid(),
        semantic_type: SemanticType::Tag,
        column_schema: ColumnSchema::new(
            DATA_SCHEMA_TSID_COLUMN_NAME,
            ConcreteDataType::uint64_datatype(),
            false,
        )
        .with_inverted_index(false),
    }
}

/// Returns true if the column is the metric name column.
pub(crate) fn is_metric_name_col(column: &ColumnMetadata) -> bool {
    column.column_id == ReservedColumnId::table_id()
        && column.semantic_type == SemanticType::Tag
        && column.column_schema.data_type == ConcreteDataType::uint32_datatype()
        && column.column_schema.name == DATA_SCHEMA_TABLE_ID_COLUMN_NAME
        && !column.column_schema.is_nullable()
}

/// Returns true if the column is the tsid column.
pub(crate) fn is_tsid_col(column: &ColumnMetadata) -> bool {
    column.column_id == ReservedColumnId::tsid()
        && column.semantic_type == SemanticType::Tag
        && column.column_schema.data_type == ConcreteDataType::uint64_datatype()
        && column.column_schema.name == DATA_SCHEMA_TSID_COLUMN_NAME
        && !column.column_schema.is_nullable()
}

/// Groups the create logical region requests by physical region id.
fn group_create_logical_region_requests_by_physical_region_id(
    requests: Vec<(RegionId, RegionCreateRequest)>,
) -> Result<HashMap<RegionId, Vec<(RegionId, RegionCreateRequest)>>> {
    let mut result = HashMap::with_capacity(requests.len());
    for (region_id, request) in requests {
        let physical_region_id = parse_physical_region_id(&request)?;
        result
            .entry(physical_region_id)
            .or_insert_with(Vec::new)
            .push((region_id, request));
    }

    Ok(result)
}

/// Parses the physical region id from the request.
fn parse_physical_region_id(request: &RegionCreateRequest) -> Result<RegionId> {
    let physical_region_id_raw = request
        .options
        .get(LOGICAL_TABLE_METADATA_KEY)
        .ok_or(MissingRegionOptionSnafu {}.build())?;

    let physical_region_id: RegionId = physical_region_id_raw
        .parse::<u64>()
        .with_context(|_| ParseRegionIdSnafu {
            raw: physical_region_id_raw,
        })?
        .into();

    Ok(physical_region_id)
}

/// Creates the region options for metadata region in metric engine.
pub(crate) fn region_options_for_metadata_region(
    original: &HashMap<String, String>,
) -> HashMap<String, String> {
    let mut metadata_region_options = HashMap::new();
    metadata_region_options.insert(TTL_KEY.to_string(), FOREVER.to_string());

    if let Some(wal_options) = original.get(WAL_OPTIONS_KEY) {
        metadata_region_options.insert(WAL_OPTIONS_KEY.to_string(), wal_options.clone());
    }

    metadata_region_options
}

#[cfg(test)]
mod test {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use api::v1::Rows;
    use common_error::ext::{BoxedError, ErrorExt};
    use common_meta::ddl::test_util::assert_column_name_and_id;
    use common_meta::ddl::utils::{parse_column_metadatas, parse_manifest_infos_from_extensions};
    use common_query::native_histogram::native_histogram_value_type;
    use common_query::prelude::{greptime_native_histogram, greptime_timestamp, greptime_value};
    use mito2::sst::location::region_dir_from_table_dir;
    use mito2::test_util::TestEnv as MitoTestEnv;
    use object_store::layers::mock::{
        Buffer, Error as MockError, ErrorKind, Lister, Metadata, MockLayerBuilder,
        Result as MockResult, Writer, oio,
    };
    use store_api::metric_engine_consts::{METRIC_ENGINE_NAME, PHYSICAL_TABLE_METADATA_KEY};
    use store_api::region_request::{
        BatchRegionDdlRequest, RegionCleanUpRequest, RegionCloseRequest, RegionPutRequest,
        RegionRequirements,
    };
    use tokio::sync::Notify;

    use super::*;
    use crate::config::EngineConfig;
    use crate::engine::MetricEngine;
    use crate::error::Error;
    use crate::test_util::{
        TestEnv, alter_logical_region_request, build_rows, create_logical_region_request,
        open_default_physical_region_request, row_schema_with_tags,
    };

    #[test]
    fn test_internal_column_metadata() {
        let table_id_col = table_id_col();
        let tsid_col = tsid_col();
        assert!(is_metric_name_col(&table_id_col));
        assert!(is_tsid_col(&tsid_col));
    }

    #[test]
    fn test_verify_region_create_request() {
        // internal column is occupied
        let request = RegionCreateRequest {
            column_metadatas: vec![
                ColumnMetadata {
                    column_id: 0,
                    semantic_type: SemanticType::Timestamp,
                    column_schema: ColumnSchema::new(
                        METADATA_SCHEMA_TIMESTAMP_COLUMN_NAME,
                        ConcreteDataType::timestamp_millisecond_datatype(),
                        false,
                    ),
                },
                ColumnMetadata {
                    column_id: 1,
                    semantic_type: SemanticType::Tag,
                    column_schema: ColumnSchema::new(
                        DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
                        ConcreteDataType::uint32_datatype(),
                        false,
                    ),
                },
            ],
            table_dir: "test_dir".to_string(),
            path_type: PathType::Bare,
            engine: METRIC_ENGINE_NAME.to_string(),
            primary_key: vec![],
            options: HashMap::new(),
            partition_expr_json: Some("".to_string()),
            requirements: RegionRequirements::object_storage(),
        };
        let result = MetricEngineInner::verify_region_create_request(&request);
        assert!(result.is_err());
        assert_eq!(
            result.unwrap_err().to_string(),
            "Internal column __table_id is reserved".to_string()
        );

        // allow reserved internal columns when defined properly
        let request = RegionCreateRequest {
            column_metadatas: vec![
                ColumnMetadata {
                    column_id: 0,
                    semantic_type: SemanticType::Timestamp,
                    column_schema: ColumnSchema::new(
                        METADATA_SCHEMA_TIMESTAMP_COLUMN_NAME,
                        ConcreteDataType::timestamp_millisecond_datatype(),
                        false,
                    ),
                },
                ColumnMetadata {
                    column_id: 1,
                    semantic_type: SemanticType::Tag,
                    column_schema: ColumnSchema::new(
                        "column1".to_string(),
                        ConcreteDataType::string_datatype(),
                        false,
                    ),
                },
                ColumnMetadata {
                    column_id: 2,
                    semantic_type: SemanticType::Field,
                    column_schema: ColumnSchema::new(
                        "column2".to_string(),
                        ConcreteDataType::float64_datatype(),
                        false,
                    ),
                },
                table_id_col(),
                tsid_col(),
            ],
            table_dir: "test_dir".to_string(),
            path_type: PathType::Bare,
            engine: METRIC_ENGINE_NAME.to_string(),
            primary_key: vec![],
            options: [(PHYSICAL_TABLE_METADATA_KEY.to_string(), String::new())]
                .into_iter()
                .collect(),
            partition_expr_json: Some("".to_string()),
            requirements: Default::default(),
        };
        MetricEngineInner::verify_region_create_request(&request).unwrap();

        // valid request
        let request = RegionCreateRequest {
            column_metadatas: vec![
                ColumnMetadata {
                    column_id: 0,
                    semantic_type: SemanticType::Timestamp,
                    column_schema: ColumnSchema::new(
                        METADATA_SCHEMA_TIMESTAMP_COLUMN_NAME,
                        ConcreteDataType::timestamp_millisecond_datatype(),
                        false,
                    ),
                },
                ColumnMetadata {
                    column_id: 1,
                    semantic_type: SemanticType::Tag,
                    column_schema: ColumnSchema::new(
                        "column1".to_string(),
                        ConcreteDataType::string_datatype(),
                        false,
                    ),
                },
                ColumnMetadata {
                    column_id: 2,
                    semantic_type: SemanticType::Field,
                    column_schema: ColumnSchema::new(
                        "column2".to_string(),
                        ConcreteDataType::float64_datatype(),
                        false,
                    ),
                },
            ],
            table_dir: "test_dir".to_string(),
            path_type: PathType::Bare,
            engine: METRIC_ENGINE_NAME.to_string(),
            primary_key: vec![],
            options: [(PHYSICAL_TABLE_METADATA_KEY.to_string(), String::new())]
                .into_iter()
                .collect(),
            partition_expr_json: Some("".to_string()),
            requirements: Default::default(),
        };
        MetricEngineInner::verify_region_create_request(&request).unwrap();
    }

    #[test]
    fn test_verify_region_create_request_options() {
        let mut request = RegionCreateRequest {
            column_metadatas: vec![
                ColumnMetadata {
                    column_id: 0,
                    semantic_type: SemanticType::Timestamp,
                    column_schema: ColumnSchema::new(
                        METADATA_SCHEMA_TIMESTAMP_COLUMN_NAME,
                        ConcreteDataType::timestamp_millisecond_datatype(),
                        false,
                    ),
                },
                ColumnMetadata {
                    column_id: 1,
                    semantic_type: SemanticType::Field,
                    column_schema: ColumnSchema::new(
                        "val".to_string(),
                        ConcreteDataType::float64_datatype(),
                        false,
                    ),
                },
            ],
            table_dir: "test_dir".to_string(),
            path_type: PathType::Bare,
            engine: METRIC_ENGINE_NAME.to_string(),
            primary_key: vec![],
            options: HashMap::new(),
            partition_expr_json: Some("".to_string()),
            requirements: Default::default(),
        };
        MetricEngineInner::verify_region_create_request(&request).unwrap_err();

        let mut options = HashMap::new();
        options.insert(PHYSICAL_TABLE_METADATA_KEY.to_string(), "value".to_string());
        request.options.clone_from(&options);
        MetricEngineInner::verify_region_create_request(&request).unwrap();

        options.insert(LOGICAL_TABLE_METADATA_KEY.to_string(), "value".to_string());
        request.options.clone_from(&options);
        MetricEngineInner::verify_region_create_request(&request).unwrap_err();

        options.remove(PHYSICAL_TABLE_METADATA_KEY).unwrap();
        request.options = options;
        MetricEngineInner::verify_region_create_request(&request).unwrap();
    }

    #[test]
    fn test_verify_region_create_request_native_histogram_fields() {
        let native_histogram_columns = vec![
            ColumnMetadata {
                column_id: 0,
                semantic_type: SemanticType::Timestamp,
                column_schema: ColumnSchema::new(
                    greptime_timestamp(),
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
            },
            ColumnMetadata {
                column_id: 1,
                semantic_type: SemanticType::Tag,
                column_schema: ColumnSchema::new("job", ConcreteDataType::string_datatype(), true),
            },
            ColumnMetadata {
                column_id: 2,
                semantic_type: SemanticType::Field,
                column_schema: ColumnSchema::new(
                    greptime_native_histogram(),
                    native_histogram_value_type().clone(),
                    true,
                ),
            },
        ];
        let request = RegionCreateRequest {
            column_metadatas: native_histogram_columns,
            table_dir: "test_dir".to_string(),
            path_type: PathType::Bare,
            engine: METRIC_ENGINE_NAME.to_string(),
            primary_key: vec![],
            options: [(
                LOGICAL_TABLE_METADATA_KEY.to_string(),
                "physical".to_string(),
            )]
            .into_iter()
            .collect(),
            partition_expr_json: Some("".to_string()),
            requirements: Default::default(),
        };
        MetricEngineInner::verify_region_create_request(&request).unwrap();

        let mut request = RegionCreateRequest {
            column_metadatas: vec![
                ColumnMetadata {
                    column_id: 0,
                    semantic_type: SemanticType::Timestamp,
                    column_schema: ColumnSchema::new(
                        greptime_timestamp(),
                        ConcreteDataType::timestamp_millisecond_datatype(),
                        false,
                    ),
                },
                ColumnMetadata {
                    column_id: 1,
                    semantic_type: SemanticType::Field,
                    column_schema: ColumnSchema::new(
                        "value_a",
                        ConcreteDataType::float64_datatype(),
                        true,
                    ),
                },
                ColumnMetadata {
                    column_id: 2,
                    semantic_type: SemanticType::Field,
                    column_schema: ColumnSchema::new(
                        "value_b",
                        ConcreteDataType::float64_datatype(),
                        true,
                    ),
                },
            ],
            table_dir: "test_dir".to_string(),
            path_type: PathType::Bare,
            engine: METRIC_ENGINE_NAME.to_string(),
            primary_key: vec![],
            options: [(
                LOGICAL_TABLE_METADATA_KEY.to_string(),
                "physical".to_string(),
            )]
            .into_iter()
            .collect(),
            partition_expr_json: Some("".to_string()),
            requirements: Default::default(),
        };
        assert!(MetricEngineInner::verify_region_create_request(&request).is_err());

        // Physical table rejects duplicate Float64 fields, accepts one Float64 + one
        // native histogram in either order, and rejects duplicate native histograms.
        let physical_options: HashMap<_, _> =
            [(PHYSICAL_TABLE_METADATA_KEY.to_string(), "true".to_string())].into();
        let logical_options = request.options.clone();
        request.options = physical_options.clone();
        assert!(MetricEngineInner::verify_region_create_request(&request).is_err());

        request.column_metadatas[2].column_schema = ColumnSchema::new(
            greptime_native_histogram(),
            native_histogram_value_type().clone(),
            true,
        );
        MetricEngineInner::verify_region_create_request(&request).unwrap();
        request.column_metadatas.swap(1, 2);
        MetricEngineInner::verify_region_create_request(&request).unwrap();

        // Logical tables still reject mixing both field kinds.
        request.options = logical_options;
        assert!(MetricEngineInner::verify_region_create_request(&request).is_err());

        // Physical tables reject two native histogram fields.
        request.options = physical_options;
        request.column_metadatas[2].column_schema =
            ColumnSchema::new("hist_b", native_histogram_value_type().clone(), true);
        assert!(MetricEngineInner::verify_region_create_request(&request).is_err());
    }

    #[tokio::test]
    async fn test_create_request_for_physical_regions() {
        // original request
        let options: HashMap<_, _> = [
            ("ttl".to_string(), "60m".to_string()),
            ("skip_wal".to_string(), "true".to_string()),
        ]
        .into_iter()
        .collect();
        let request = RegionCreateRequest {
            engine: METRIC_ENGINE_NAME.to_string(),
            column_metadatas: vec![
                ColumnMetadata {
                    column_id: 0,
                    semantic_type: SemanticType::Timestamp,
                    column_schema: ColumnSchema::new(
                        "timestamp",
                        ConcreteDataType::timestamp_millisecond_datatype(),
                        false,
                    ),
                },
                ColumnMetadata {
                    column_id: 1,
                    semantic_type: SemanticType::Tag,
                    column_schema: ColumnSchema::new(
                        "tag",
                        ConcreteDataType::string_datatype(),
                        false,
                    ),
                },
            ],
            primary_key: vec![0],
            options,
            table_dir: "/test_dir".to_string(),
            path_type: PathType::Bare,
            partition_expr_json: Some("".to_string()),
            requirements: RegionRequirements::object_storage(),
        };

        // set up
        let env = TestEnv::new().await;
        let mut engine = MetricEngine::try_new(env.mito(), EngineConfig::default()).unwrap();
        let engine_inner = Arc::get_mut(&mut engine.inner).unwrap();

        // check create data region request
        let data_region_request = engine_inner
            .create_request_for_data_region(&request)
            .unwrap();
        assert_eq!(data_region_request.table_dir, "/test_dir".to_string());
        assert_eq!(data_region_request.path_type, PathType::Data);
        assert_eq!(data_region_request.column_metadatas.len(), 4);
        assert_eq!(
            data_region_request.primary_key,
            vec![ReservedColumnId::table_id(), ReservedColumnId::tsid(), 1]
        );
        assert!(data_region_request.options.contains_key("ttl"));
        assert_eq!(
            data_region_request.requirements,
            RegionRequirements::object_storage()
        );

        #[cfg(feature = "enterprise")]
        {
            use datatypes::schema::KllOptions;
            use store_api::metric_engine_consts::METRIC_INTERNAL_KLL_KEY;

            for col in &data_region_request.column_metadatas[2..] {
                assert_eq!(None, col.column_schema.kll_options().unwrap());
            }
            let mut request = request.clone();
            request
                .options
                .insert(METRIC_INTERNAL_KLL_KEY.into(), String::new());
            // The enterprise feature alone does not install a sketch writer.
            let data = engine_inner
                .create_request_for_data_region(&request)
                .unwrap();
            assert!(!data.options.contains_key(METRIC_INTERNAL_KLL_KEY));
            for col in &data.column_metadatas[2..] {
                assert_eq!(None, col.column_schema.kll_options().unwrap());
            }

            engine_inner.supports_kll = true;
            let data = engine_inner
                .create_request_for_data_region(&request)
                .unwrap();
            assert!(!data.options.contains_key(METRIC_INTERNAL_KLL_KEY));
            for col in &data.column_metadatas[..2] {
                assert_eq!(None, col.column_schema.kll_options().unwrap());
            }
            for col in &data.column_metadatas[2..] {
                assert_eq!(
                    Some(KllOptions::default()),
                    col.column_schema.kll_options().unwrap()
                );
            }

            let mut supplied = tsid_col();
            supplied
                .column_schema
                .set_kll_options(&KllOptions { capacity: 128 })
                .unwrap();
            request.column_metadatas.extend([table_id_col(), supplied]);
            let data = engine_inner
                .create_request_for_data_region(&request)
                .unwrap();
            assert_eq!(
                None,
                data.column_metadatas[2]
                    .column_schema
                    .kll_options()
                    .unwrap()
            );
            assert_eq!(
                Some(KllOptions { capacity: 128 }),
                data.column_metadatas[3]
                    .column_schema
                    .kll_options()
                    .unwrap()
            );
        }

        // check create metadata region request
        let metadata_region_request = engine_inner.create_request_for_metadata_region(&request);
        assert_eq!(metadata_region_request.table_dir, "/test_dir".to_string());
        assert_eq!(metadata_region_request.path_type, PathType::Metadata);
        assert_eq!(
            metadata_region_request.options.get("ttl").unwrap(),
            "forever"
        );
        assert!(!metadata_region_request.options.contains_key("skip_wal"));
        assert_eq!(
            metadata_region_request.requirements,
            RegionRequirements::object_storage()
        );
    }

    #[tokio::test]
    async fn test_create_request_for_physical_regions_with_internal_columns() {
        let options: HashMap<_, _> = [
            ("ttl".to_string(), "60m".to_string()),
            ("skip_wal".to_string(), "true".to_string()),
        ]
        .into_iter()
        .collect();
        let request = RegionCreateRequest {
            engine: METRIC_ENGINE_NAME.to_string(),
            column_metadatas: vec![
                ColumnMetadata {
                    column_id: 0,
                    semantic_type: SemanticType::Timestamp,
                    column_schema: ColumnSchema::new(
                        "timestamp",
                        ConcreteDataType::timestamp_millisecond_datatype(),
                        false,
                    ),
                },
                ColumnMetadata {
                    column_id: 1,
                    semantic_type: SemanticType::Tag,
                    column_schema: ColumnSchema::new(
                        "tag",
                        ConcreteDataType::string_datatype(),
                        false,
                    ),
                },
                ColumnMetadata {
                    column_id: 2,
                    semantic_type: SemanticType::Field,
                    column_schema: ColumnSchema::new(
                        "value",
                        ConcreteDataType::float64_datatype(),
                        false,
                    ),
                },
                table_id_col(),
                tsid_col(),
            ],
            primary_key: vec![0],
            options,
            table_dir: "/test_dir".to_string(),
            path_type: PathType::Bare,
            partition_expr_json: Some("".to_string()),
            requirements: Default::default(),
        };

        let env = TestEnv::new().await;
        let engine = MetricEngine::try_new(env.mito(), EngineConfig::default()).unwrap();
        let engine_inner = engine.inner;

        let data_region_request = engine_inner
            .create_request_for_data_region(&request)
            .unwrap();
        assert_eq!(data_region_request.column_metadatas.len(), 5);
        assert_eq!(
            data_region_request.primary_key,
            vec![ReservedColumnId::table_id(), ReservedColumnId::tsid(), 1]
        );

        let table_id_count = data_region_request
            .column_metadatas
            .iter()
            .filter(|metadata| metadata.column_schema.name == DATA_SCHEMA_TABLE_ID_COLUMN_NAME)
            .count();
        let tsid_count = data_region_request
            .column_metadatas
            .iter()
            .filter(|metadata| metadata.column_schema.name == DATA_SCHEMA_TSID_COLUMN_NAME)
            .count();
        assert_eq!(table_id_count, 1);
        assert_eq!(tsid_count, 1);

        let tag_metadata = data_region_request
            .column_metadatas
            .iter()
            .find(|metadata| metadata.column_schema.name == "tag")
            .unwrap();
        assert!(tag_metadata.column_schema.is_nullable());

        let table_id_metadata = data_region_request
            .column_metadatas
            .iter()
            .find(|metadata| metadata.column_schema.name == DATA_SCHEMA_TABLE_ID_COLUMN_NAME)
            .unwrap();
        assert!(is_metric_name_col(table_id_metadata));

        let tsid_metadata = data_region_request
            .column_metadatas
            .iter()
            .find(|metadata| metadata.column_schema.name == DATA_SCHEMA_TSID_COLUMN_NAME)
            .unwrap();
        assert!(is_tsid_col(tsid_metadata));
    }

    #[tokio::test]
    async fn test_create_logical_regions() {
        let env = TestEnv::new().await;
        let engine = env.metric();
        let physical_region_id1 = RegionId::new(1024, 0);
        let physical_region_id2 = RegionId::new(1024, 1);
        let logical_region_id1 = RegionId::new(1025, 0);
        let logical_region_id2 = RegionId::new(1025, 1);
        env.create_physical_region(physical_region_id1, "/test_dir1", vec![])
            .await;
        env.create_physical_region(physical_region_id2, "/test_dir2", vec![])
            .await;

        let region_create_request1 =
            create_logical_region_request(&["job"], physical_region_id1, "logical1");
        let region_create_request2 =
            create_logical_region_request(&["job"], physical_region_id2, "logical2");

        let response = engine
            .handle_batch_ddl_requests(BatchRegionDdlRequest::Create(vec![
                (logical_region_id1, region_create_request1),
                (logical_region_id2, region_create_request2),
            ]))
            .await
            .unwrap();

        let manifest_infos = parse_manifest_infos_from_extensions(&response.extensions).unwrap();
        assert_eq!(manifest_infos.len(), 2);
        let region_ids = manifest_infos.into_iter().map(|i| i.0).collect::<Vec<_>>();
        assert!(region_ids.contains(&physical_region_id1));
        assert!(region_ids.contains(&physical_region_id2));

        let column_metadatas =
            parse_column_metadatas(&response.extensions, ALTER_PHYSICAL_EXTENSION_KEY).unwrap();
        assert_column_name_and_id(
            &column_metadatas,
            &[
                (greptime_timestamp(), 0),
                (greptime_value(), 1),
                ("__table_id", ReservedColumnId::table_id()),
                ("__tsid", ReservedColumnId::tsid()),
                ("job", 2),
            ],
        );
    }

    #[derive(Default)]
    struct FaultGate {
        armed: AtomicBool,
        fail: AtomicBool,
        entered: Notify,
        release: Notify,
    }

    impl FaultGate {
        fn arm_fail(&self) {
            self.fail.store(true, Ordering::SeqCst);
            self.armed.store(true, Ordering::SeqCst);
        }

        fn arm_pause(&self) {
            self.fail.store(false, Ordering::SeqCst);
            self.armed.store(true, Ordering::SeqCst);
        }

        fn take(&self) -> Option<bool> {
            self.armed
                .swap(false, Ordering::SeqCst)
                .then(|| self.fail.load(Ordering::SeqCst))
        }

        async fn wait_entered(&self) {
            tokio::time::timeout(Duration::from_secs(10), self.entered.notified())
                .await
                .expect("expected request to reach fault gate");
        }

        fn release(&self) {
            self.release.notify_one();
        }
    }

    struct GatedWriter {
        inner: Writer,
        gate: Option<Arc<FaultGate>>,
        fail: bool,
    }

    impl oio::Write for GatedWriter {
        async fn write(&mut self, bs: Buffer) -> MockResult<()> {
            if let Some(gate) = self.gate.take() {
                gate.entered.notify_one();
                gate.release.notified().await;
            }
            if self.fail {
                Err(MockError::new(
                    ErrorKind::Unexpected,
                    "injected data-region create failure",
                ))
            } else {
                self.inner.write(bs).await
            }
        }

        async fn close(&mut self) -> MockResult<Metadata> {
            if self.fail {
                Err(MockError::new(
                    ErrorKind::Unexpected,
                    "injected data-region create failure",
                ))
            } else {
                self.inner.close().await
            }
        }

        async fn abort(&mut self) -> MockResult<()> {
            if self.fail {
                Ok(())
            } else {
                self.inner.abort().await
            }
        }
    }

    struct GatedLister {
        inner: Lister,
        gate: Option<Arc<FaultGate>>,
    }

    impl oio::List for GatedLister {
        async fn next(&mut self) -> MockResult<Option<oio::Entry>> {
            if let Some(gate) = self.gate.take() {
                gate.entered.notify_one();
                gate.release.notified().await;
            }
            self.inner.next().await
        }
    }

    fn physical_region_options() -> HashMap<String, String> {
        [(PHYSICAL_TABLE_METADATA_KEY.to_string(), String::new())]
            .into_iter()
            .collect()
    }

    fn physical_create_request(table_dir: &str, tags: &[&str]) -> RegionCreateRequest {
        let mut req = create_logical_region_request(tags, RegionId::new(0, 0), table_dir);
        req.options = physical_region_options();
        req
    }

    fn assert_data_create_error(err: BoxedError) {
        let engine_err = err
            .as_any()
            .downcast_ref::<Error>()
            .unwrap_or_else(|| panic!("expected metric engine error, got: {err:?}"));
        assert!(
            matches!(
                engine_err,
                Error::CreateMitoRegion { region_type, .. } if *region_type == DATA_REGION_SUBDIR
            ),
            "expected CreateMitoRegion(data), got: {engine_err:?}"
        );
    }

    fn build_data_fault_layer(
        write_gate: Arc<FaultGate>,
        list_gate: Arc<FaultGate>,
    ) -> object_store::layers::mock::MockLayer {
        MockLayerBuilder::default()
            .writer_factory(Arc::new(move |path, _args, inner: Writer| {
                if path.contains("/data/")
                    && let Some(fail) = write_gate.take()
                {
                    Box::new(GatedWriter {
                        inner,
                        gate: Some(write_gate.clone()),
                        fail,
                    })
                } else {
                    inner
                }
            }))
            .lister_factory(Arc::new(move |path, _args, inner: Lister| {
                if path.contains("/data/") && list_gate.take().is_some() {
                    Box::new(GatedLister {
                        inner,
                        gate: Some(list_gate.clone()),
                    })
                } else {
                    inner
                }
            }))
            .build()
            .unwrap()
    }

    fn assert_physical_region_open(
        engine: &MetricEngine,
        physical_region_id: RegionId,
        open: bool,
    ) {
        let mito = engine.mito();
        let data_id = to_data_region_id(physical_region_id);
        let meta_id = to_metadata_region_id(physical_region_id);
        assert_eq!(mito.is_region_exists(meta_id), open);
        assert_eq!(mito.is_region_exists(data_id), open);
        assert_eq!(
            engine
                .inner
                .state
                .read()
                .unwrap()
                .exist_physical_region(data_id),
            open
        );
    }

    #[tokio::test]
    async fn test_failed_physical_create_closes_metadata_region_for_offline_cleanup() {
        let write_gate = Arc::new(FaultGate::default());
        let list_gate = Arc::new(FaultGate::default());
        let mito_env = MitoTestEnv::with_prefix("partial-create-cleanup")
            .await
            .with_mock_layer(build_data_fault_layer(write_gate.clone(), list_gate));
        let env = TestEnv::with_mito_env(mito_env).await;
        let engine = env.metric();
        let physical_id = RegionId::new(1024, 0);
        let table_dir = TestEnv::default_table_dir();
        let metadata_dir = region_dir_from_table_dir(
            &table_dir,
            to_metadata_region_id(physical_id),
            PathType::Metadata,
        );
        let object_store = env.get_object_store().unwrap();

        // Failing data-region create after metadata-region create succeeds must close the
        // metadata region handle and serialize a racing offline cleanup until rollback finishes.
        write_gate.arm_fail();
        let create = tokio::spawn({
            let engine = engine.clone();
            let req = physical_create_request(&table_dir, &[]);
            async move {
                engine
                    .handle_request(physical_id, RegionRequest::Create(req))
                    .await
            }
        });
        write_gate.wait_entered().await;
        assert!(
            engine
                .mito()
                .is_region_exists(to_metadata_region_id(physical_id))
        );
        assert!(object_store.exists(&metadata_dir).await.unwrap());

        let cleanup_req = RegionCleanUpRequest {
            engine: METRIC_ENGINE_NAME.to_string(),
            table_dir: table_dir.clone(),
            path_type: PathType::Bare,
            options: physical_region_options(),
        };
        let mut concurrent_cleanup = tokio::spawn({
            let engine = engine.clone();
            let req = cleanup_req.clone();
            async move {
                engine
                    .handle_request(physical_id, RegionRequest::CleanUp(req))
                    .await
            }
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut concurrent_cleanup)
                .await
                .is_err(),
            "concurrent offline cleanup must wait for in-flight create rollback"
        );

        write_gate.release();
        assert_data_create_error(create.await.unwrap().unwrap_err());
        // Without the lifecycle lock, concurrent cleanup hits RegionBusy on the open metadata region.
        concurrent_cleanup.await.unwrap().unwrap();
        assert_physical_region_open(&engine, physical_id, false);
        assert!(!object_store.exists(&metadata_dir).await.unwrap());

        // Partial create leaves metadata persisted on disk; a subsequent failed batch open
        // (metadata opens, data missing) must also close metadata so close + cleanup succeeds.
        write_gate.arm_fail();
        write_gate.release();
        let err = engine
            .handle_request(
                physical_id,
                RegionRequest::Create(physical_create_request(&table_dir, &[])),
            )
            .await
            .unwrap_err();
        assert_data_create_error(err);
        assert!(object_store.exists(&metadata_dir).await.unwrap());
        assert_physical_region_open(&engine, physical_id, false);

        let batch_open = engine
            .handle_batch_open_requests(
                1,
                vec![(physical_id, open_default_physical_region_request())],
            )
            .await
            .unwrap();
        assert_eq!(batch_open.len(), 1);
        assert!(batch_open[0].1.is_err());
        assert_physical_region_open(&engine, physical_id, false);

        engine
            .handle_request(
                physical_id,
                RegionRequest::Close(RegionCloseRequest::default()),
            )
            .await
            .unwrap();
        engine
            .handle_request(physical_id, RegionRequest::CleanUp(cleanup_req))
            .await
            .unwrap();
        assert!(!object_store.exists(&metadata_dir).await.unwrap());
    }

    #[tokio::test]
    async fn test_failed_physical_create_preserves_existing_open_region() {
        let env = TestEnv::new().await;
        let engine = env.metric();
        let physical_id = RegionId::new(1024, 0);
        let table_dir = TestEnv::default_table_dir();
        env.create_physical_region(physical_id, &table_dir, vec![])
            .await;

        let bad_req = physical_create_request(&table_dir, &["mismatch_tag"]);
        let err = engine
            .handle_request(physical_id, RegionRequest::Create(bad_req))
            .await
            .unwrap_err();
        assert_data_create_error(err);
        assert_physical_region_open(&engine, physical_id, true);

        let logical_req = create_logical_region_request(&["host"], physical_id, "logical1");
        engine
            .handle_request(RegionId::new(1025, 0), RegionRequest::Create(logical_req))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_concurrent_failed_physical_create_preserves_create_and_open() {
        let write_gate = Arc::new(FaultGate::default());
        let list_gate = Arc::new(FaultGate::default());
        let mito_env = MitoTestEnv::with_prefix("concurrent-create-open")
            .await
            .with_mock_layer(build_data_fault_layer(
                write_gate.clone(),
                list_gate.clone(),
            ));
        let env = TestEnv::with_mito_env(mito_env).await;
        let engine = env.metric();
        let physical_id = RegionId::new(1024, 0);
        let table_dir = TestEnv::default_table_dir();

        // Failing create paused after opening metadata region racing a concurrent create.
        write_gate.arm_fail();
        let create_a = tokio::spawn({
            let engine = engine.clone();
            let req = physical_create_request(&table_dir, &[]);
            async move {
                engine
                    .handle_request(physical_id, RegionRequest::Create(req))
                    .await
            }
        });
        write_gate.wait_entered().await;
        assert!(
            engine
                .mito()
                .is_region_exists(to_metadata_region_id(physical_id))
        );

        let mut create_b = tokio::spawn({
            let engine = engine.clone();
            let req = physical_create_request(&table_dir, &[]);
            async move {
                engine
                    .handle_request(physical_id, RegionRequest::Create(req))
                    .await
            }
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut create_b)
                .await
                .is_err(),
            "concurrent create must wait for in-flight create lifecycle lock"
        );
        write_gate.release();
        assert_data_create_error(create_a.await.unwrap().unwrap_err());
        create_b.await.unwrap().unwrap();
        assert_physical_region_open(&engine, physical_id, true);

        // Closes the region, then races a failing schema-mismatched create against open.
        engine
            .handle_request(
                physical_id,
                RegionRequest::Close(RegionCloseRequest::default()),
            )
            .await
            .unwrap();
        assert_physical_region_open(&engine, physical_id, false);

        list_gate.arm_pause();
        let failing_create = tokio::spawn({
            let engine = engine.clone();
            let req = physical_create_request(&table_dir, &["mismatch_tag"]);
            async move {
                engine
                    .handle_request(physical_id, RegionRequest::Create(req))
                    .await
            }
        });
        list_gate.wait_entered().await;
        assert!(
            engine
                .mito()
                .is_region_exists(to_metadata_region_id(physical_id))
        );

        let mut concurrent_open = tokio::spawn({
            let engine = engine.clone();
            let req = open_default_physical_region_request();
            async move {
                engine
                    .handle_request(physical_id, RegionRequest::Open(req))
                    .await
            }
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut concurrent_open)
                .await
                .is_err(),
            "concurrent open must wait for in-flight create lifecycle lock"
        );
        list_gate.release();
        assert_data_create_error(failing_create.await.unwrap().unwrap_err());
        concurrent_open.await.unwrap().unwrap();
        assert_physical_region_open(&engine, physical_id, true);
        assert!(engine.inner.physical_region_lifecycle_locks.is_empty());
    }

    #[tokio::test]
    async fn test_create_physical_region_without_timestamp_never_opens_metadata_region() {
        let env = TestEnv::new().await;
        let engine = env.metric();
        let table_dir = TestEnv::default_table_dir();
        let object_store = env.get_object_store().unwrap();

        // Public `handle_request` path: `RegionCreateRequest::validate` only checks for
        // `SemanticType::Timestamp`, so a non-timestamp `data_type` reaches
        // `create_physical_region`'s time-index extraction.
        let physical_id_non_ts = RegionId::new(1024, 0);
        let mut non_ts_req = physical_create_request(&table_dir, &[]);
        for col in &mut non_ts_req.column_metadatas {
            if col.semantic_type == SemanticType::Timestamp {
                col.column_schema.data_type = ConcreteDataType::int64_datatype();
            }
        }
        let err = engine
            .handle_request(physical_id_non_ts, RegionRequest::Create(non_ts_req))
            .await
            .unwrap_err();
        let engine_err = err
            .as_any()
            .downcast_ref::<Error>()
            .unwrap_or_else(|| panic!("expected metric engine error, got: {err:?}"));
        assert!(
            matches!(
                engine_err,
                Error::UnexpectedRequest { reason, .. } if reason == "No time index column found"
            ),
            "expected missing time index error, got: {engine_err:?}"
        );
        assert_physical_region_open(&engine, physical_id_non_ts, false);
        let non_ts_metadata_dir = region_dir_from_table_dir(
            &table_dir,
            to_metadata_region_id(physical_id_non_ts),
            PathType::Metadata,
        );
        assert!(!object_store.exists(&non_ts_metadata_dir).await.unwrap());
        assert!(engine.inner.physical_region_lifecycle_locks.is_empty());
    }

    #[tokio::test]
    async fn test_concurrent_close_waits_for_in_flight_physical_create() {
        let write_gate = Arc::new(FaultGate::default());
        let list_gate = Arc::new(FaultGate::default());
        let mito_env = MitoTestEnv::with_prefix("concurrent-create-close")
            .await
            .with_mock_layer(build_data_fault_layer(write_gate.clone(), list_gate));
        let env = TestEnv::with_mito_env(mito_env).await;
        let engine = env.metric();
        let physical_id = RegionId::new(1024, 0);
        let table_dir = TestEnv::default_table_dir();

        // Pauses a succeeding physical create after the metadata region is open and before
        // the physical region is registered in state.
        write_gate.arm_pause();
        let create = tokio::spawn({
            let engine = engine.clone();
            let req = physical_create_request(&table_dir, &[]);
            async move {
                engine
                    .handle_request(physical_id, RegionRequest::Create(req))
                    .await
            }
        });
        write_gate.wait_entered().await;
        assert!(
            engine
                .mito()
                .is_region_exists(to_metadata_region_id(physical_id))
        );
        assert!(
            !engine
                .inner
                .state
                .read()
                .unwrap()
                .exist_physical_region(to_data_region_id(physical_id))
        );

        let mut concurrent_close = tokio::spawn({
            let engine = engine.clone();
            async move {
                engine
                    .handle_request(
                        physical_id,
                        RegionRequest::Close(RegionCloseRequest::default()),
                    )
                    .await
            }
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut concurrent_close)
                .await
                .is_err(),
            "concurrent close must wait for in-flight physical create"
        );

        write_gate.release();
        create.await.unwrap().unwrap();
        concurrent_close.await.unwrap().unwrap();
        assert_physical_region_open(&engine, physical_id, false);
        assert!(engine.inner.physical_region_lifecycle_locks.is_empty());
    }

    /// A CREATE publishes the columns it resolved and wrote, so the first write after it reads
    /// them from the engine state instead of loading the whole metadata region into its cache.
    #[tokio::test]
    async fn test_create_logical_region_publishes_resolved_columns() {
        let env = TestEnv::new().await;
        let engine = env.metric();
        let inner = engine.inner.clone();
        let physical_region_id = RegionId::new(1024, 0);
        let logical_region_id = RegionId::new(1025, 0);
        env.create_physical_region(physical_region_id, "/test_dir1", vec![])
            .await;

        let create = || {
            RegionRequest::Create(create_logical_region_request(
                &["job"],
                physical_region_id,
                "logical1",
            ))
        };
        engine
            .handle_request(logical_region_id, create())
            .await
            .unwrap();

        let published = inner
            .state
            .read()
            .unwrap()
            .logical_columns()
            .get(&logical_region_id)
            .expect("the create must publish the logical columns")
            .clone();
        assert!(
            !inner.metadata_region.is_cached(physical_region_id).await,
            "the create must not fill the metadata cache"
        );

        let put = RegionPutRequest {
            skip_wal: false,
            rows: Rows {
                schema: row_schema_with_tags(&["job"]),
                rows: build_rows(1, 5),
            },
            hint: None,
            partition_expr_version: None,
        };
        engine
            .handle_request(logical_region_id, RegionRequest::Put(put))
            .await
            .unwrap();
        assert!(
            !inner.metadata_region.is_cached(physical_region_id).await,
            "the first write after the create must not load the metadata region"
        );

        // The published columns are the definitions the metadata region holds.
        let mut stored = inner
            .metadata_region
            .logical_columns(physical_region_id, logical_region_id)
            .await
            .unwrap();
        stored.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let published = published
            .iter()
            .map(|column| {
                let column: &ColumnMetadata = column;
                (column.column_schema.name.clone(), column.clone())
            })
            .collect::<Vec<_>>();
        assert_eq!(published, stored);

        // A retried create skips the logical region and leaves the published columns alone.
        engine
            .handle_request(logical_region_id, create())
            .await
            .unwrap();
        let columns = inner
            .load_logical_columns(physical_region_id, logical_region_id)
            .await
            .unwrap();
        assert_eq!(columns.len(), published.len());

        // An ALTER still drops the published columns, so the next read observes the new column.
        engine
            .handle_request(
                logical_region_id,
                RegionRequest::Alter(alter_logical_region_request(&["tag1"])),
            )
            .await
            .unwrap();
        assert!(
            inner
                .state
                .read()
                .unwrap()
                .logical_columns()
                .get(&logical_region_id)
                .is_none()
        );
        let columns = inner
            .load_logical_columns(physical_region_id, logical_region_id)
            .await
            .unwrap();
        assert!(columns.iter().any(|c| c.column_schema.name == "tag1"));
    }
}
