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

pub(crate) mod metric_column_ids;
pub(crate) mod raw_table_info;
pub(crate) mod region_metadata_lister;
pub(crate) mod table_id;
pub(crate) mod table_info;

use std::collections::HashMap;
use std::fmt::Debug;

use api::region::RegionResponse;
use api::v1::region::sync_request::ManifestInfo;
use api::v1::region::{
    MetricManifestInfo, MitoManifestInfo, RegionRequest, RegionRequestHeader, SyncRequest,
    region_request,
};
use common_catalog::consts::{METRIC_ENGINE, MITO_ENGINE};
use common_error::ext::{BoxedError, ErrorExt};
use common_procedure::error::Error as ProcedureError;
use common_telemetry::tracing_context::TracingContext;
use common_telemetry::{error, info, warn};
use futures::future::join_all;
use snafu::{OptionExt, ResultExt, ensure};
use store_api::metadata::ColumnMetadata;
use store_api::metric_engine_consts::{LOGICAL_TABLE_METADATA_KEY, MANIFEST_INFO_EXTENSION_KEY};
use store_api::region_engine::RegionManifestInfo;
use store_api::storage::RegionId;
use table::metadata::TableId;
#[cfg(feature = "enterprise")]
use table::metadata::TableInfo;
use table::table_reference::TableReference;

use crate::ddl::{DdlContext, DetectingRegion};
use crate::error::{
    self, DecodeJsonSnafu, Error, MetadataCorruptionSnafu, OperateDatanodeSnafu, Result,
    TableNotFoundSnafu, UnsupportedSnafu,
};
use crate::key::datanode_table::DatanodeTableValue;
use crate::key::schema_name::SchemaNameKey;
use crate::key::table_name::TableNameKey;
use crate::key::table_route::TableRouteValue;
use crate::key::{TableMetadataManager, TableMetadataManagerRef};
use crate::peer::Peer;
use crate::reconciliation::utils::column_metadatas_eq_ignoring_comment;
use crate::rpc::ddl::CreateTableTask;
use crate::rpc::router::{RegionRoute, find_follower_regions, find_followers};
use crate::wal_provider::RegionWalOptions;

/// Adds [Peer] context if the error is unretryable.
pub fn add_peer_context_if_needed(datanode: Peer) -> impl FnOnce(Error) -> Error {
    move |err| {
        error!(err; "Failed to operate datanode, peer: {}", datanode);
        if !err.retry_hint().is_retryable() {
            return Err::<(), BoxedError>(BoxedError::new(err))
                .context(OperateDatanodeSnafu { peer: datanode })
                .unwrap_err();
        }
        err
    }
}

#[cfg(feature = "enterprise")]
pub(crate) fn is_metric_engine_logical_table(
    table_info: &TableInfo,
    table_route_value: &TableRouteValue,
) -> bool {
    table_info.meta.engine == METRIC_ENGINE
        && matches!(table_route_value, TableRouteValue::Logical(_))
}

/// Maps the error to the corresponding procedure error.
///
/// This function determines whether the error should be retried and if poison cleanup is needed,
/// then maps it to the appropriate procedure error variant.
pub fn map_to_procedure_error(e: Error) -> ProcedureError {
    match (e.retry_hint().is_retryable(), e.need_clean_poisons()) {
        (true, true) => ProcedureError::retry_later_and_clean_poisons(e),
        (true, false) => ProcedureError::retry_later(e),
        (false, true) => ProcedureError::external_and_clean_poisons(e),
        (false, false) => ProcedureError::external(e),
    }
}

#[inline]
pub fn region_storage_path(catalog: &str, schema: &str) -> String {
    format!("{}/{}", catalog, schema)
}

/// Extracts catalog and schema from the path that created by [region_storage_path].
pub fn get_catalog_and_schema(path: &str) -> Option<(String, String)> {
    let mut split = path.split('/');
    Some((split.next()?.to_string(), split.next()?.to_string()))
}

/// Rechecks the target schema under the procedure's schema lock before creating metadata.
pub(crate) async fn ensure_schema_exists(
    table_metadata_manager: &TableMetadataManager,
    catalog: &str,
    schema: &str,
) -> Result<()> {
    ensure!(
        table_metadata_manager
            .schema_manager()
            .exists(SchemaNameKey::new(catalog, schema))
            .await?,
        error::SchemaNotFoundSnafu {
            table_schema: schema,
        }
    );
    Ok(())
}

pub async fn check_and_get_physical_table_id(
    table_metadata_manager: &TableMetadataManagerRef,
    tasks: &[CreateTableTask],
) -> Result<TableId> {
    let mut physical_table_name = None;
    for task in tasks {
        ensure!(
            task.create_table.engine == METRIC_ENGINE,
            UnsupportedSnafu {
                operation: format!("create table with engine {}", task.create_table.engine)
            }
        );
        let current_physical_table_name = task
            .create_table
            .table_options
            .get(LOGICAL_TABLE_METADATA_KEY)
            .context(UnsupportedSnafu {
                operation: format!(
                    "create table without table options {}",
                    LOGICAL_TABLE_METADATA_KEY,
                ),
            })?;
        let current_physical_table_name = TableNameKey::new(
            &task.create_table.catalog_name,
            &task.create_table.schema_name,
            current_physical_table_name,
        );

        physical_table_name = match physical_table_name {
            Some(name) => {
                ensure!(
                    name == current_physical_table_name,
                    UnsupportedSnafu {
                        operation: format!(
                            "create table with different physical table name {} and {}",
                            name, current_physical_table_name
                        )
                    }
                );
                Some(name)
            }
            None => Some(current_physical_table_name),
        };
    }
    // Safety: `physical_table_name` is `Some` here
    let physical_table_name = physical_table_name.unwrap();
    table_metadata_manager
        .table_name_manager()
        .get(physical_table_name)
        .await?
        .with_context(|| TableNotFoundSnafu {
            table_name: TableReference::from(physical_table_name).to_string(),
        })
        .map(|table| table.table_id())
}

pub async fn get_physical_table_id(
    table_metadata_manager: &TableMetadataManagerRef,
    logical_table_name: TableNameKey<'_>,
) -> Result<TableId> {
    let logical_table_id = table_metadata_manager
        .table_name_manager()
        .get(logical_table_name)
        .await?
        .with_context(|| TableNotFoundSnafu {
            table_name: TableReference::from(logical_table_name).to_string(),
        })
        .map(|table| table.table_id())?;

    table_metadata_manager
        .table_route_manager()
        .get_physical_table_id(logical_table_id)
        .await
}

/// Converts a list of [`RegionRoute`] to a list of [`DetectingRegion`].
pub fn convert_region_routes_to_detecting_regions(
    region_routes: &[RegionRoute],
) -> Vec<DetectingRegion> {
    region_routes
        .iter()
        .flat_map(|route| {
            route
                .leader_peer
                .as_ref()
                .map(|peer| (peer.id, route.region.id))
        })
        .collect::<Vec<_>>()
}

/// Gets the wal options for a table.
pub async fn get_region_wal_options(
    table_metadata_manager: &TableMetadataManager,
    table_route_value: &TableRouteValue,
    physical_table_id: TableId,
) -> Result<RegionWalOptions> {
    let region_wal_options =
        if let TableRouteValue::Physical(table_route_value) = &table_route_value {
            let datanode_table_values = table_metadata_manager
                .datanode_table_manager()
                .regions(physical_table_id, table_route_value)
                .await?;
            extract_region_wal_options(&datanode_table_values)?
        } else {
            HashMap::new()
        };
    Ok(region_wal_options)
}

/// Gets the WAL options of a table that is about to be dropped. They are in the tombstones if the
/// rollback of an earlier drop failed before it restored any datanode entry. An entry has the options
/// of every region, so any entry that is left is enough.
pub(crate) async fn get_region_wal_options_for_drop(
    table_metadata_manager: &TableMetadataManager,
    table_route_value: &TableRouteValue,
    physical_table_id: TableId,
) -> Result<RegionWalOptions> {
    let TableRouteValue::Physical(table_route) = table_route_value else {
        return Ok(RegionWalOptions::new());
    };
    let datanode_table_values = table_metadata_manager
        .datanode_table_manager()
        .regions(physical_table_id, table_route)
        .await?;
    if datanode_table_values.is_empty() {
        table_metadata_manager
            .dropped_region_wal_options(physical_table_id, table_route_value)
            .await
    } else {
        extract_region_wal_options(&datanode_table_values)
    }
}

/// Extracts region wal options from [DatanodeTableValue]s.
pub fn extract_region_wal_options(
    datanode_table_values: &Vec<DatanodeTableValue>,
) -> Result<RegionWalOptions> {
    let mut region_wal_options = RegionWalOptions::new();
    for value in datanode_table_values {
        region_wal_options.extend(value.region_info.region_wal_options.clone());
    }
    Ok(region_wal_options)
}

/// The result of multiple operations.
///
/// - Ok: all operations are successful.
/// - PartialRetryable: if any operation is retryable and without non retryable error, the result is retryable.
/// - PartialNonRetryable: if any operation is non retryable, the result is non retryable.
/// - AllRetryable: all operations are retryable.
/// - AllNonRetryable: all operations are not retryable.
pub enum MultipleResults<T> {
    Ok(Vec<T>),
    PartialRetryable(Error),
    PartialNonRetryable(Error),
    AllRetryable(Error),
    AllNonRetryable(Error),
}

/// Handles the results of alter region requests.
///
/// For partial success, we need to check if the errors are retryable.
/// If all the errors are retryable, we return a retryable error.
/// Otherwise, we return the first error.
pub fn handle_multiple_results<T: Debug>(results: Vec<Result<T>>) -> MultipleResults<T> {
    if results.is_empty() {
        return MultipleResults::Ok(Vec::new());
    }
    let num_results = results.len();
    let mut retryable_results = Vec::new();
    let mut non_retryable_results = Vec::new();
    let mut ok_results = Vec::new();

    for result in results {
        match result {
            Ok(value) => ok_results.push(value),
            Err(err) => {
                if err.retry_hint().is_retryable() {
                    retryable_results.push(err);
                } else {
                    non_retryable_results.push(err);
                }
            }
        }
    }

    common_telemetry::debug!(
        "retryable_results: {}, non_retryable_results: {}, ok_results: {}",
        retryable_results.len(),
        non_retryable_results.len(),
        ok_results.len()
    );

    if retryable_results.len() == num_results {
        return MultipleResults::AllRetryable(retryable_results.into_iter().next().unwrap());
    } else if non_retryable_results.len() == num_results {
        warn!("all non retryable results: {}", non_retryable_results.len());
        for err in &non_retryable_results {
            error!(err; "non retryable error");
        }
        return MultipleResults::AllNonRetryable(non_retryable_results.into_iter().next().unwrap());
    } else if ok_results.len() == num_results {
        return MultipleResults::Ok(ok_results);
    } else if !retryable_results.is_empty()
        && !ok_results.is_empty()
        && non_retryable_results.is_empty()
    {
        return MultipleResults::PartialRetryable(retryable_results.into_iter().next().unwrap());
    }

    warn!(
        "partial non retryable results: {}, retryable results: {}, ok results: {}",
        non_retryable_results.len(),
        retryable_results.len(),
        ok_results.len()
    );
    for err in &non_retryable_results {
        error!(err; "non retryable error");
    }
    // non_retryable_results.len() > 0
    MultipleResults::PartialNonRetryable(non_retryable_results.into_iter().next().unwrap())
}

/// Parses manifest infos from extensions.
pub fn parse_manifest_infos_from_extensions(
    extensions: &HashMap<String, Vec<u8>>,
) -> Result<Vec<(RegionId, RegionManifestInfo)>> {
    let data_manifest_version =
        extensions
            .get(MANIFEST_INFO_EXTENSION_KEY)
            .context(error::UnexpectedSnafu {
                err_msg: "manifest info extension not found",
            })?;
    let data_manifest_version =
        RegionManifestInfo::decode_list(data_manifest_version).context(error::SerdeJsonSnafu {})?;
    Ok(data_manifest_version)
}

/// Parses column metadatas from extensions.
pub fn parse_column_metadatas(
    extensions: &HashMap<String, Vec<u8>>,
    key: &str,
) -> Result<Vec<ColumnMetadata>> {
    let value = extensions.get(key).context(error::UnexpectedSnafu {
        err_msg: format!("column metadata extension not found: {}", key),
    })?;
    let column_metadatas = ColumnMetadata::decode_list(value).context(error::SerdeJsonSnafu {})?;
    Ok(column_metadatas)
}

/// Sync follower regions on datanodes.
pub async fn sync_follower_regions(
    context: &DdlContext,
    table_id: TableId,
    results: &[RegionResponse],
    region_routes: &[RegionRoute],
    engine: &str,
) -> Result<()> {
    if engine != MITO_ENGINE && engine != METRIC_ENGINE {
        info!(
            "Skip submitting sync region requests for table_id: {}, engine: {}",
            table_id, engine
        );
        return Ok(());
    }

    let results = results
        .iter()
        .map(|response| parse_manifest_infos_from_extensions(&response.extensions))
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .flatten()
        .collect::<HashMap<_, _>>();

    let is_mito_engine = engine == MITO_ENGINE;

    let followers = find_followers(region_routes);
    if followers.is_empty() {
        return Ok(());
    }
    let mut sync_region_tasks = Vec::with_capacity(followers.len());
    for datanode in followers {
        let requester = context.node_manager.datanode(&datanode).await;
        let regions = find_follower_regions(region_routes, &datanode);
        for region in regions {
            let region_id = RegionId::new(table_id, region);
            let manifest_info = if is_mito_engine {
                let region_manifest_info =
                    results.get(&region_id).context(error::UnexpectedSnafu {
                        err_msg: format!("No manifest info found for region {}", region_id),
                    })?;
                ensure!(
                    region_manifest_info.is_mito(),
                    error::UnexpectedSnafu {
                        err_msg: format!("Region {} is not a mito region", region_id)
                    }
                );
                ManifestInfo::MitoManifestInfo(MitoManifestInfo {
                    data_manifest_version: region_manifest_info.data_manifest_version(),
                })
            } else {
                let region_manifest_info =
                    results.get(&region_id).context(error::UnexpectedSnafu {
                        err_msg: format!("No manifest info found for region {}", region_id),
                    })?;
                ensure!(
                    region_manifest_info.is_metric(),
                    error::UnexpectedSnafu {
                        err_msg: format!("Region {} is not a metric region", region_id)
                    }
                );
                ManifestInfo::MetricManifestInfo(MetricManifestInfo {
                    data_manifest_version: region_manifest_info.data_manifest_version(),
                    metadata_manifest_version: region_manifest_info
                        .metadata_manifest_version()
                        .unwrap_or_default(),
                })
            };
            let request = RegionRequest {
                header: Some(RegionRequestHeader {
                    tracing_context: TracingContext::from_current_span().to_w3c(),
                    ..Default::default()
                }),
                body: Some(region_request::Body::Sync(SyncRequest {
                    region_id: region_id.as_u64(),
                    manifest_info: Some(manifest_info),
                })),
            };

            let datanode = datanode.clone();
            let requester = requester.clone();
            sync_region_tasks.push(async move {
                requester
                    .handle(request)
                    .await
                    .map_err(add_peer_context_if_needed(datanode))
            });
        }
    }

    // Failure to sync region is not critical.
    // We try our best to sync the regions.
    if let Err(err) = join_all(sync_region_tasks)
        .await
        .into_iter()
        .collect::<Result<Vec<_>>>()
    {
        error!(err; "Failed to sync follower regions on datanodes, table_id: {}", table_id);
    }
    info!("Sync follower regions on datanodes, table_id: {}", table_id);

    Ok(())
}

/// Extracts column metadatas from extensions.
pub fn extract_column_metadatas(
    results: &mut [RegionResponse],
    key: &str,
) -> Result<Option<Vec<ColumnMetadata>>> {
    let mut schemas = results
        .iter_mut()
        .map(|r| r.extensions.remove(key))
        .collect::<Vec<_>>();

    if schemas.is_empty() {
        warn!("extract_column_metadatas: no extension key `{key}` found in results");
        return Ok(None);
    }

    // Verify all the physical schemas are the same
    // Safety: previous check ensures this vec is not empty
    let first_column_metadatas = schemas
        .swap_remove(0)
        .map(|first_bytes| ColumnMetadata::decode_list(&first_bytes).context(DecodeJsonSnafu))
        .transpose()?;

    for s in schemas {
        // check decoded column metadata instead of bytes because it contains extension map.
        let column_metadata = s
            .map(|bytes| ColumnMetadata::decode_list(&bytes).context(DecodeJsonSnafu))
            .transpose()?;
        let is_same = match (&column_metadata, &first_column_metadatas) {
            (Some(current), Some(first)) => column_metadatas_eq_ignoring_comment(current, first),
            (current, first) => current == first,
        };
        ensure!(
            is_same,
            MetadataCorruptionSnafu {
                err_msg: format!(
                    "The table column metadata schemas from datanodes are not the same. First: {:?}, Current: {:?}",
                    first_column_metadatas, column_metadata,
                ),
            }
        );
    }
    Ok(first_column_metadatas)
}

#[cfg(test)]
mod tests {
    use api::v1::SemanticType;
    use common_error::mock::MockError;
    use common_error::status_code::StatusCode;
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{COMMENT_KEY, ColumnSchema};

    use super::*;

    fn host_column(data_type: ConcreteDataType, metadata: &[(&str, &str)]) -> ColumnMetadata {
        let mut column_schema = ColumnSchema::new("host", data_type, true);
        for (key, value) in metadata {
            column_schema
                .mut_metadata()
                .insert(key.to_string(), value.to_string());
        }
        ColumnMetadata {
            column_schema,
            semantic_type: SemanticType::Field,
            column_id: 1,
        }
    }

    fn extract_from_two_regions(
        first: ColumnMetadata,
        second: ColumnMetadata,
    ) -> Result<Option<Vec<ColumnMetadata>>> {
        let mut results = [first, second].map(|column| {
            let mut response = RegionResponse::new(0);
            response.extensions.insert(
                "columns".to_string(),
                ColumnMetadata::encode_list(&[column]).unwrap(),
            );
            response
        });
        extract_column_metadatas(&mut results, "columns")
    }

    #[test]
    fn test_extract_column_metadatas_ignores_comments() {
        let string = ConcreteDataType::string_datatype;
        for other in [
            host_column(string(), &[(COMMENT_KEY, "new")]),
            host_column(string(), &[]),
        ] {
            let first = host_column(string(), &[(COMMENT_KEY, "old")]);
            let columns = extract_from_two_regions(first.clone(), other).unwrap();
            assert_eq!(columns, Some(vec![first]));
        }
    }

    #[test]
    fn test_extract_column_metadatas_rejects_other_differences() {
        let string = ConcreteDataType::string_datatype;
        for other in [
            host_column(ConcreteDataType::int32_datatype(), &[(COMMENT_KEY, "new")]),
            host_column(
                string(),
                &[(COMMENT_KEY, "new"), ("greptime:inverted_index", "true")],
            ),
        ] {
            let first = host_column(string(), &[(COMMENT_KEY, "old")]);
            let err = extract_from_two_regions(first, other).unwrap_err();
            assert!(matches!(err, Error::MetadataCorruption { .. }), "{err:?}");
        }
    }

    fn external_error(retryable: bool) -> Error {
        let source = MockError::new(StatusCode::Internal);
        let source = if retryable {
            BoxedError::new(Error::retry_later(source))
        } else {
            BoxedError::new(source)
        };
        Err::<(), _>(source)
            .context(error::ExternalSnafu)
            .unwrap_err()
    }

    #[test]
    fn test_map_to_procedure_error() {
        for retryable in [false, true] {
            for clean_poisons in [false, true] {
                let err = if retryable {
                    Error::RetryLater {
                        source: BoxedError::new(external_error(false)),
                        clean_poisons,
                    }
                } else {
                    Err::<(), _>(BoxedError::new(external_error(true)))
                        .context(error::AbortProcedureSnafu { clean_poisons })
                        .unwrap_err()
                };
                let err = map_to_procedure_error(err);
                assert_eq!(err.is_retry_later(), retryable);
                assert_eq!(err.need_clean_poisons(), clean_poisons);
            }
            let err = map_to_procedure_error(external_error(retryable));
            assert_eq!(err.is_retry_later(), retryable);
            assert!(!err.need_clean_poisons());
        }
    }

    #[test]
    fn test_handle_multiple_results_retry_hint() {
        assert!(matches!(
            handle_multiple_results(vec![Ok(()), Err(external_error(true))]),
            MultipleResults::PartialRetryable(_)
        ));
        assert!(matches!(
            handle_multiple_results::<()>(vec![
                Err(external_error(true)),
                Err(external_error(true))
            ]),
            MultipleResults::AllRetryable(_)
        ));
        assert!(matches!(
            handle_multiple_results(vec![
                Ok(()),
                Err(external_error(true)),
                Err(external_error(false))
            ]),
            MultipleResults::PartialNonRetryable(_)
        ));
        assert!(matches!(
            handle_multiple_results::<()>(vec![Err(external_error(false))]),
            MultipleResults::AllNonRetryable(_)
        ));
    }

    #[test]
    fn test_get_catalog_and_schema() {
        let test_catalog = "my_catalog";
        let test_schema = "my_schema";
        let path = region_storage_path(test_catalog, test_schema);
        let (catalog, schema) = get_catalog_and_schema(&path).unwrap();
        assert_eq!(catalog, test_catalog);
        assert_eq!(schema, test_schema);
    }
}
