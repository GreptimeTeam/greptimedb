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

use std::collections::BTreeSet;
use std::time::Duration;

use api::v1::meta::reconcile_request::Target;
use api::v1::meta::{
    DdlTaskRequest as PbDdlTaskRequest, DdlTaskResponse as PbDdlTaskResponse, GcRegionsRequest,
    GcRegionsResponse, GcStats, GcTableRequest, GcTableResponse, MigrateRegionRequest,
    MigrateRegionResponse, ProcedureActor, ProcedureDetailRequest, ProcedureDetailResponse,
    ProcedureEventContext as PbProcedureEventContext, ProcedureStateResponse,
    QueryProcedureRequest, ReconcileCatalog, ReconcileDatabase, ReconcileRequest,
    ReconcileResponse, ReconcileTable, ResolveStrategy, Role, procedure_service_server,
};
use common_event_recorder::{PersistentEventContext, ProcedureEventInput};
use common_meta::key::TableMetadataManagerRef;
use common_meta::key::table_name::TableNameKey;
use common_meta::peer::Peer;
use common_meta::procedure_executor::ExecutorContext;
use common_meta::rpc::ddl::{
    CREATE_DATABASE_CREATOR_EXTENSION_KEY, CREATE_DATABASE_CREATOR_METADATA_KEY,
    CreatorGrantIntent, DdlTask, QueryContext, SubmitDdlTaskRequest,
};
use common_meta::rpc::procedure::{
    self, GcRegionsRequest as MetaGcRegionsRequest, GcResponse,
    GcTableRequest as MetaGcTableRequest,
};
use common_procedure::ProcedureContext;
use snafu::{OptionExt, ResultExt};
use store_api::storage::RegionId;
use table::table_reference::TableReference;
use tonic::metadata::MetadataMap;
use tonic::{Request, Status};

use crate::error::{TableMetadataManagerSnafu, TableNotFoundSnafu};
use crate::metasrv::Metasrv;
use crate::procedure::region_migration::manager::{
    RegionMigrationProcedureTask, RegionMigrationTriggerReason,
};
use crate::service::GrpcResult;
use crate::{check_leader, error, gc};

struct ProcedureSubmission {
    actor: Option<String>,
    event_context: Option<PbProcedureEventContext>,
}

impl From<(Option<ProcedureActor>, Option<PbProcedureEventContext>)> for ProcedureSubmission {
    fn from(
        (actor, event_context): (Option<ProcedureActor>, Option<PbProcedureEventContext>),
    ) -> Self {
        Self {
            actor: actor.map(|actor| actor.username),
            event_context,
        }
    }
}

impl From<ProcedureSubmission> for ProcedureContext {
    fn from(context: ProcedureSubmission) -> Self {
        Self {
            actor: context.actor,
            event_context: context.event_context.map(PersistentEventContext::from),
        }
    }
}

#[async_trait::async_trait]
impl procedure_service_server::ProcedureService for Metasrv {
    async fn query(
        &self,
        request: Request<QueryProcedureRequest>,
    ) -> GrpcResult<ProcedureStateResponse> {
        check_leader!(
            self,
            request,
            ProcedureStateResponse,
            "`query procedure state`"
        );

        let QueryProcedureRequest { header, pid, .. } = request.into_inner();
        let _header = header.context(error::MissingRequestHeaderSnafu)?;
        let pid = pid.context(error::MissingRequiredParameterSnafu { param: "pid" })?;
        let pid = procedure::pb_pid_to_pid(&pid).context(error::ConvertProtoDataSnafu)?;

        let state = self
            .procedure_manager()
            .procedure_state(pid)
            .await
            .context(error::QueryProcedureSnafu)?
            .context(error::ProcedureNotFoundSnafu {
                pid: pid.to_string(),
            })?;

        Ok(Response::new(procedure::procedure_state_to_pb_response(
            &state,
        )))
    }

    async fn ddl(&self, request: Request<PbDdlTaskRequest>) -> GrpcResult<PbDdlTaskResponse> {
        check_leader!(self, request, PbDdlTaskResponse, "`ddl`");

        let (metadata, _, request) = request.into_parts();
        let PbDdlTaskRequest {
            header,
            query_context,
            task,
            wait,
            timeout_secs,
            event_context,
            actor,
        } = request;

        let header = header.context(error::MissingRequestHeaderSnafu)?;
        let ProcedureSubmission {
            actor,
            event_context,
        } = ProcedureSubmission::from((actor, event_context));
        let mut query_context = query_context
            .context(error::MissingRequiredParameterSnafu {
                param: "query_context",
            })?
            .into();
        let mut task: DdlTask = task
            .context(error::MissingRequiredParameterSnafu { param: "task" })?
            .try_into()
            .context(error::ConvertProtoDataSnafu)?;
        restore_create_database_creator(&metadata, header.role, &mut task, &mut query_context)?;
        let executor_context = ExecutorContext {
            tracing_context: Some(header.tracing_context),
            query_context: Some(query_context),
            actor,
            event_input: event_context.map(ProcedureEventInput::from),
        };
        let resp = self
            .ddl_manager()
            .submit_ddl_task(
                executor_context,
                SubmitDdlTaskRequest {
                    wait,
                    timeout: Duration::from_secs(timeout_secs.into()),
                    task,
                },
            )
            .await
            .context(error::SubmitDdlTaskSnafu)?
            .into();

        Ok(Response::new(resp))
    }

    async fn migrate(
        &self,
        request: Request<MigrateRegionRequest>,
    ) -> GrpcResult<MigrateRegionResponse> {
        check_leader!(self, request, MigrateRegionResponse, "`migrate`");

        let MigrateRegionRequest {
            header,
            region_id,
            from_peer,
            to_peer,
            timeout_secs,
            event_context,
            actor,
        } = request.into_inner();

        let _header = header.context(error::MissingRequestHeaderSnafu)?;
        let procedure_context =
            ProcedureContext::from(ProcedureSubmission::from((actor, event_context)));
        let from_peer = self
            .lookup_datanode_peer(from_peer)
            .await?
            .unwrap_or_else(|| Peer::empty(from_peer));
        let to_peer = self
            .lookup_datanode_peer(to_peer)
            .await?
            .context(error::PeerUnavailableSnafu { peer_id: to_peer })?;

        let pid = self
            .region_migration_manager()
            .submit_procedure(
                procedure_context,
                RegionMigrationProcedureTask {
                    region_id: region_id.into(),
                    from_peer,
                    to_peer,
                    timeout: Duration::from_secs(timeout_secs.into()),
                    trigger_reason: RegionMigrationTriggerReason::Manual,
                },
            )
            .await?
            .map(procedure::pid_to_pb_pid);

        let resp = MigrateRegionResponse {
            pid,
            ..Default::default()
        };

        Ok(Response::new(resp))
    }

    async fn reconcile(&self, request: Request<ReconcileRequest>) -> GrpcResult<ReconcileResponse> {
        check_leader!(self, request, ReconcileResponse, "`reconcile`");

        let ReconcileRequest { header, target } = request.into_inner();
        let _header = header.context(error::MissingRequestHeaderSnafu)?;
        let target = target.context(error::MissingRequiredParameterSnafu { param: "target" })?;
        let parse_resolve_strategy = |resolve_strategy: i32| {
            ResolveStrategy::try_from(resolve_strategy)
                .ok()
                .context(error::UnexpectedSnafu {
                    violated: format!("Invalid resolve strategy: {}", resolve_strategy),
                })
        };
        let procedure_id = match target {
            Target::ReconcileTable(table) => {
                let ReconcileTable {
                    catalog_name,
                    schema_name,
                    table_name,
                    resolve_strategy,
                } = table;
                let resolve_strategy = parse_resolve_strategy(resolve_strategy)?;
                let table_ref = TableReference::full(&catalog_name, &schema_name, &table_name);
                self.reconciliation_manager()
                    .reconcile_table(table_ref, resolve_strategy.into())
                    .await
                    .context(error::SubmitReconcileProcedureSnafu)?
            }
            Target::ReconcileDatabase(database) => {
                let ReconcileDatabase {
                    catalog_name,
                    database_name,
                    resolve_strategy,
                    parallelism,
                } = database;
                let resolve_strategy = parse_resolve_strategy(resolve_strategy)?;
                self.reconciliation_manager()
                    .reconcile_database(
                        catalog_name,
                        database_name,
                        resolve_strategy.into(),
                        parallelism as usize,
                    )
                    .await
                    .context(error::SubmitReconcileProcedureSnafu)?
            }
            Target::ReconcileCatalog(catalog) => {
                let ReconcileCatalog {
                    catalog_name,
                    resolve_strategy,
                    parallelism,
                } = catalog;
                let resolve_strategy = parse_resolve_strategy(resolve_strategy)?;
                self.reconciliation_manager()
                    .reconcile_catalog(catalog_name, resolve_strategy.into(), parallelism as usize)
                    .await
                    .context(error::SubmitReconcileProcedureSnafu)?
            }
        };
        Ok(Response::new(ReconcileResponse {
            pid: Some(procedure::pid_to_pb_pid(procedure_id)),
            ..Default::default()
        }))
    }

    async fn details(
        &self,
        request: Request<ProcedureDetailRequest>,
    ) -> GrpcResult<ProcedureDetailResponse> {
        check_leader!(
            self,
            request,
            ProcedureDetailResponse,
            "`procedure details`"
        );

        let ProcedureDetailRequest { header } = request.into_inner();
        let _header = header.context(error::MissingRequestHeaderSnafu)?;
        let metas = self
            .procedure_manager()
            .list_procedures()
            .await
            .context(error::QueryProcedureSnafu)?;
        Ok(Response::new(procedure::procedure_details_to_pb_response(
            metas,
        )))
    }

    async fn gc_regions(
        &self,
        request: Request<GcRegionsRequest>,
    ) -> GrpcResult<GcRegionsResponse> {
        check_leader!(self, request, GcRegionsResponse, "`gc_regions`");

        let GcRegionsRequest {
            header,
            region_ids,
            full_file_listing,
            timeout_secs,
            event_context,
            actor,
        } = request.into_inner();

        let _header = header.context(error::MissingRequestHeaderSnafu)?;
        let procedure_context =
            ProcedureContext::from(ProcedureSubmission::from((actor, event_context)));

        let response = self
            .handle_gc_regions(
                procedure_context,
                MetaGcRegionsRequest {
                    region_ids,
                    full_file_listing,
                    timeout: Self::normalize_gc_timeout(Duration::from_secs(timeout_secs as u64)),
                },
            )
            .await?;

        Ok(Response::new(gc_response_to_regions_pb(response)))
    }

    async fn gc_table(&self, request: Request<GcTableRequest>) -> GrpcResult<GcTableResponse> {
        check_leader!(self, request, GcTableResponse, "`gc_table`");

        let GcTableRequest {
            header,
            catalog_name,
            schema_name,
            table_name,
            full_file_listing,
            timeout_secs,
            event_context,
            actor,
        } = request.into_inner();

        let _header = header.context(error::MissingRequestHeaderSnafu)?;
        let procedure_context =
            ProcedureContext::from(ProcedureSubmission::from((actor, event_context)));

        let response = self
            .handle_gc_table(
                procedure_context,
                MetaGcTableRequest {
                    catalog_name,
                    schema_name,
                    table_name,
                    full_file_listing,
                    timeout: Self::normalize_gc_timeout(Duration::from_secs(timeout_secs as u64)),
                },
            )
            .await?;

        Ok(Response::new(gc_response_to_table_pb(response)))
    }
}

/// Restores the authenticated creator omitted from the protobuf create-database task.
///
/// The frontend sends the serialized [`CreatorGrantIntent`] in both a reserved query-context
/// extension and internal gRPC metadata. This function removes the extension, requires both
/// copies to match on a frontend create-database request, and writes the decoded intent into the
/// task. Missing both preserves legacy and admin behavior; missing or mismatched copies fail
/// closed.
fn restore_create_database_creator(
    metadata: &MetadataMap,
    role: i32,
    task: &mut DdlTask,
    query_context: &mut QueryContext,
) -> Result<(), Status> {
    let forwarded = query_context
        .extensions
        .remove(CREATE_DATABASE_CREATOR_EXTENSION_KEY);
    let internal = metadata
        .get_bin(CREATE_DATABASE_CREATOR_METADATA_KEY)
        .map(|value| {
            value
                .to_bytes()
                .map_err(|_| Status::invalid_argument("Invalid internal creator metadata"))
        })
        .transpose()?;

    let (forwarded, internal) = match (forwarded, internal) {
        (None, None) => return Ok(()),
        (Some(forwarded), Some(internal)) => (forwarded, internal),
        _ => {
            return Err(Status::invalid_argument(
                "Untrusted create-database creator context",
            ));
        }
    };

    let DdlTask::CreateDatabase(task) = task else {
        return Err(Status::invalid_argument(
            "Untrusted create-database creator context",
        ));
    };
    if Role::try_from(role) != Ok(Role::Frontend) || forwarded.as_bytes() != internal.as_ref() {
        return Err(Status::invalid_argument(
            "Untrusted create-database creator context",
        ));
    }

    task.creator = Some(
        serde_json::from_str::<CreatorGrantIntent>(&forwarded)
            .map_err(|_| Status::invalid_argument("Invalid internal creator metadata"))?,
    );
    Ok(())
}

impl Metasrv {
    fn normalize_gc_timeout(timeout: Duration) -> Option<Duration> {
        if timeout.is_zero() {
            None
        } else {
            Some(timeout)
        }
    }

    async fn handle_gc_regions(
        &self,
        procedure_context: ProcedureContext,
        request: MetaGcRegionsRequest,
    ) -> error::Result<GcResponse> {
        let region_ids: Vec<RegionId> = request
            .region_ids
            .into_iter()
            .map(RegionId::from_u64)
            .collect();
        self.trigger_gc_for_regions(
            procedure_context,
            region_ids,
            request.full_file_listing,
            request.timeout,
        )
        .await
    }

    async fn handle_gc_table(
        &self,
        procedure_context: ProcedureContext,
        request: MetaGcTableRequest,
    ) -> error::Result<GcResponse> {
        let table_name_key = TableNameKey::new(
            &request.catalog_name,
            &request.schema_name,
            &request.table_name,
        );

        let table_metadata_manager: &TableMetadataManagerRef = self.table_metadata_manager();
        let table_id = table_metadata_manager
            .table_name_manager()
            .get(table_name_key)
            .await
            .context(TableMetadataManagerSnafu)?
            .context(TableNotFoundSnafu {
                name: request.table_name.clone(),
            })?
            .table_id();

        let (_phy_table_id, route) = table_metadata_manager
            .table_route_manager()
            .get_physical_table_route(table_id)
            .await
            .context(TableMetadataManagerSnafu)?;

        let region_ids: Vec<RegionId> = route.region_routes.iter().map(|r| r.region.id).collect();
        self.trigger_gc_for_regions(
            procedure_context,
            region_ids,
            request.full_file_listing,
            request.timeout,
        )
        .await
    }

    /// Triggers manual GC for specified regions and returns the GC response.
    async fn trigger_gc_for_regions(
        &self,
        procedure_context: ProcedureContext,
        region_ids: Vec<RegionId>,
        full_file_listing: bool,
        timeout: Option<Duration>,
    ) -> error::Result<GcResponse> {
        let table_ids: BTreeSet<_> = region_ids.iter().map(|region| region.table_id()).collect();
        for table_id in table_ids {
            let (physical_table_id, _) = self
                .table_metadata_manager()
                .table_route_manager()
                .get_physical_table_route(table_id)
                .await
                .context(TableMetadataManagerSnafu)?;
            gc::ensure_physical_table_id(table_id, physical_table_id)?;
        }

        let gc_ticker = self.gc_ticker().context(error::UnexpectedSnafu {
            violated: "GC ticker not available".to_string(),
        })?;

        let (tx, rx) = tokio::sync::oneshot::channel();
        gc_ticker
            .sender
            .send(gc::Event::Manually {
                sender: tx,
                region_ids: Some(region_ids),
                full_file_listing: Some(full_file_listing),
                timeout,
                procedure_context,
            })
            .await
            .map_err(|_| {
                error::UnexpectedSnafu {
                    violated: "Failed to send GC event".to_string(),
                }
                .build()
            })?;

        let job_report = rx.await.map_err(|_| {
            error::UnexpectedSnafu {
                violated: "GC job channel closed unexpectedly".to_string(),
            }
            .build()
        })??;

        let report = gc_job_report_to_gc_report(job_report);

        Ok(gc_report_to_response(&report))
    }
}

fn gc_job_report_to_gc_report(job_report: crate::gc::GcJobReport) -> store_api::storage::GcReport {
    job_report.merge_to_report()
}

fn gc_report_to_response(report: &store_api::storage::GcReport) -> GcResponse {
    let deleted_files = report.deleted_files.values().map(|v| v.len() as u64).sum();
    let deleted_indexes = report
        .deleted_indexes
        .values()
        .map(|v| v.len() as u64)
        .sum();
    GcResponse {
        processed_regions: report.processed_regions.len() as u64,
        need_retry_regions: report
            .need_retry_regions
            .iter()
            .map(|id| id.as_u64())
            .collect(),
        deleted_files,
        deleted_indexes,
    }
}

fn gc_response_to_regions_pb(resp: GcResponse) -> GcRegionsResponse {
    GcRegionsResponse {
        stats: Some(GcStats {
            processed_regions: resp.processed_regions,
            need_retry_regions: resp.need_retry_regions,
            deleted_files: resp.deleted_files,
            deleted_indexes: resp.deleted_indexes,
        }),
        ..Default::default()
    }
}

fn gc_response_to_table_pb(resp: GcResponse) -> GcTableResponse {
    GcTableResponse {
        stats: Some(GcStats {
            processed_regions: resp.processed_regions,
            need_retry_regions: resp.need_retry_regions,
            deleted_files: resp.deleted_files,
            deleted_indexes: resp.deleted_indexes,
        }),
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use api::v1::meta::procedure_service_server::ProcedureService;
    use api::v1::meta::{GcRegionsRequest, ProcedureId, QueryProcedureRequest, Role};
    use common_error::GREPTIME_DB_HEADER_ERROR_CODE;
    use common_meta::key::TableMetadataManager;
    use common_meta::key::table_route::TableRouteValue;
    use common_meta::kv_backend::KvBackendRef;
    use common_meta::kv_backend::memory::MemoryKvBackend;
    use common_meta::peer::Peer;
    use common_meta::rpc::ddl::{
        CREATE_DATABASE_CREATOR_EXTENSION_KEY, CREATE_DATABASE_CREATOR_METADATA_KEY,
        CreatorGrantIntent, DdlTask, QueryContext,
    };
    use common_meta::rpc::router::{Region, RegionRoute};
    use store_api::storage::RegionId;
    use tonic::metadata::{MetadataMap, MetadataValue};
    use tonic::{Code, Request};

    use super::{Metasrv, restore_create_database_creator};
    use crate::metasrv::builder::MetasrvBuilder;

    #[tokio::test]
    async fn test_query_procedure_errors() {
        let metasrv = MetasrvBuilder::new().build().await.unwrap();
        for (pid, expected, code) in [
            ("bad", Code::InvalidArgument, "1004"),
            (
                "00000000-0000-0000-0000-000000000001",
                Code::NotFound,
                "1013",
            ),
        ] {
            let err = metasrv
                .query(Request::new(QueryProcedureRequest {
                    header: Some(Default::default()),
                    pid: Some(ProcedureId { key: pid.into() }),
                }))
                .await
                .unwrap_err();
            assert_eq!(expected, err.code());
            let metadata_code = err.metadata().get(GREPTIME_DB_HEADER_ERROR_CODE).unwrap();
            assert_eq!(code, metadata_code.to_str().unwrap());
        }
    }

    fn create_database_task() -> DdlTask {
        DdlTask::new_create_database(
            "greptime".to_string(),
            "metrics".to_string(),
            false,
            Default::default(),
            None,
        )
    }

    fn creator_context(creator: Option<&str>) -> QueryContext {
        let mut context = QueryContext::default();
        if let Some(creator) = creator {
            context.extensions.insert(
                CREATE_DATABASE_CREATOR_EXTENSION_KEY.to_string(),
                creator.to_string(),
            );
        }
        context
    }

    fn creator_metadata(creator: Option<&str>) -> MetadataMap {
        let mut metadata = MetadataMap::new();
        if let Some(creator) = creator {
            metadata.insert_bin(
                CREATE_DATABASE_CREATOR_METADATA_KEY,
                MetadataValue::from_bytes(creator.as_bytes()),
            );
        }
        metadata
    }

    #[test]
    fn test_normalize_gc_timeout() {
        assert_eq!(Metasrv::normalize_gc_timeout(Duration::ZERO), None);
        assert_eq!(
            Metasrv::normalize_gc_timeout(Duration::from_secs(10)),
            Some(Duration::from_secs(10))
        );
    }

    #[test]
    fn test_restore_create_database_creator_requires_matching_internal_metadata() {
        let mut task = create_database_task();
        let mut legacy = QueryContext::default();
        restore_create_database_creator(
            &MetadataMap::new(),
            Role::Frontend as i32,
            &mut task,
            &mut legacy,
        )
        .unwrap();

        let creator = CreatorGrantIntent {
            username: "alice".to_string(),
            created_at_ns: 42,
        };
        let encoded = serde_json::to_string(&creator).unwrap();
        let other = serde_json::to_string(&CreatorGrantIntent {
            username: "mallory".to_string(),
            created_at_ns: 99,
        })
        .unwrap();

        for (name, body, metadata, role, create_database) in [
            (
                "body only",
                Some(encoded.as_str()),
                None,
                Role::Frontend,
                true,
            ),
            (
                "metadata only",
                None,
                Some(encoded.as_str()),
                Role::Frontend,
                true,
            ),
            (
                "mismatch",
                Some(other.as_str()),
                Some(encoded.as_str()),
                Role::Frontend,
                true,
            ),
            ("malformed", Some("{"), Some("{"), Role::Frontend, true),
            (
                "wrong role",
                Some(encoded.as_str()),
                Some(encoded.as_str()),
                Role::Datanode,
                true,
            ),
            (
                "wrong task",
                Some(encoded.as_str()),
                Some(encoded.as_str()),
                Role::Frontend,
                false,
            ),
        ] {
            let mut task = if create_database {
                create_database_task()
            } else {
                DdlTask::new_drop_database("greptime".to_string(), "metrics".to_string(), false)
            };
            let mut context = creator_context(body);
            assert!(
                restore_create_database_creator(
                    &creator_metadata(metadata),
                    role as i32,
                    &mut task,
                    &mut context,
                )
                .is_err(),
                "{name} must fail closed"
            );
        }

        let mut task = create_database_task();
        let mut trusted = creator_context(Some(&encoded));
        restore_create_database_creator(
            &creator_metadata(Some(&encoded)),
            Role::Frontend as i32,
            &mut task,
            &mut trusted,
        )
        .unwrap();
        let DdlTask::CreateDatabase(task) = task else {
            unreachable!();
        };
        assert_eq!(task.creator, Some(creator));
        assert!(trusted.extensions.is_empty());
    }

    #[tokio::test]
    async fn test_gc_regions_rejects_logical_table_region_before_submit() {
        let kv_backend: KvBackendRef = Arc::new(MemoryKvBackend::new());
        let metasrv = MetasrvBuilder::new()
            .kv_backend(kv_backend.clone())
            .build()
            .await
            .unwrap();

        let physical_table_id = 1024;
        let logical_table_id = 2048;
        let physical_region = RegionId::new(physical_table_id, 1);
        let logical_region = RegionId::new(logical_table_id, 1);
        let table_metadata_manager = TableMetadataManager::new(kv_backend.clone());
        let routes = [
            (
                physical_table_id,
                TableRouteValue::physical(vec![RegionRoute {
                    region: Region {
                        id: physical_region,
                        ..Default::default()
                    },
                    leader_peer: Some(Peer::new(1, "")),
                    ..Default::default()
                }]),
            ),
            (
                logical_table_id,
                TableRouteValue::logical(physical_table_id),
            ),
        ];
        for (table_id, route) in &routes {
            let (txn, _) = table_metadata_manager
                .table_route_manager()
                .table_route_storage()
                .build_create_txn(*table_id, route)
                .unwrap();
            assert!(kv_backend.txn(txn).await.unwrap().succeeded);
        }

        let err = metasrv
            .gc_regions(Request::new(GcRegionsRequest {
                header: Some(Default::default()),
                region_ids: vec![physical_region.as_u64(), logical_region.as_u64()],
                full_file_listing: false,
                timeout_secs: 1,
                event_context: None,
                actor: None,
            }))
            .await
            .unwrap_err();
        assert_eq!(Code::InvalidArgument, err.code());
        assert!(err.message().contains("logical table"), "{err}");
    }
}
