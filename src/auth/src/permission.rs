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

use std::fmt::Debug;
use std::sync::Arc;

use api::v1::RowInsertRequests;
use api::v1::greptime_request::Request;
use api::v1::query_request::Query;
use common_telemetry::debug;
use sql::statements::statement::Statement;

use crate::error::{PermissionDeniedSnafu, Result};
use crate::user_info::DefaultUserInfo;
use crate::{PermissionCheckerRef, UserInfo, UserInfoRef};

/// A user-visible table target for permission checks.
///
/// Use [`PermissionTableTargets::resolved`] to validate that all components are
/// non-empty before passing targets to a permission checker.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PermissionTableTarget {
    pub catalog: String,
    pub schema: String,
    pub table: String,
    /// Set from catalog metadata, never from a client-supplied table name.
    /// Physical metric tables contain data belonging to multiple logical tables.
    pub is_physical_metric_table: bool,
}

impl PermissionTableTarget {
    /// Creates a table target candidate.
    pub fn new(
        catalog: impl Into<String>,
        schema: impl Into<String>,
        table: impl Into<String>,
    ) -> Self {
        Self {
            catalog: catalog.into(),
            schema: schema.into(),
            table: table.into(),
            is_physical_metric_table: false,
        }
    }

    /// Sets whether catalog metadata identifies this target as a physical metric table.
    pub fn with_physical_metric_table(mut self, is_physical_metric_table: bool) -> Self {
        self.is_physical_metric_table = is_physical_metric_table;
        self
    }
}

/// The result of resolving every table target in a permission request.
///
/// `Resolved(vec![])` means the request contains no table targets. The operation
/// privilege must still be checked, but there are no table ACLs to evaluate.
/// [`PermissionTableTargets::Unresolved`] means the targets could not be
/// determined safely.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PermissionTableTargets {
    /// Every target was resolved, including the valid empty-target case.
    Resolved(Vec<PermissionTableTarget>),
    /// One or more targets could not be determined safely.
    Unresolved,
}

impl PermissionTableTargets {
    /// Marks targets as resolved only when every component is non-empty.
    pub fn resolved(targets: Vec<PermissionTableTarget>) -> Self {
        if targets.iter().any(|target| {
            target.catalog.is_empty() || target.schema.is_empty() || target.table.is_empty()
        }) {
            Self::Unresolved
        } else {
            Self::Resolved(targets)
        }
    }

    /// Resolves logical table targets from normalized row insert requests.
    pub fn from_row_insert_requests(
        catalog: &str,
        schema: &str,
        requests: &RowInsertRequests,
    ) -> Self {
        Self::resolved(
            requests
                .inserts
                .iter()
                .map(|request| PermissionTableTarget::new(catalog, schema, &request.table_name))
                .collect(),
        )
    }
}

/// The access mode of a named permission action.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccessMode {
    Read,
    Write,
}

/// A named permission action.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PermissionAction {
    name: &'static str,
    access_mode: AccessMode,
}

impl PermissionAction {
    /// Creates a read action with a stable name.
    pub const fn read(name: &'static str) -> Self {
        Self {
            name,
            access_mode: AccessMode::Read,
        }
    }

    /// Creates a write action with a stable name.
    pub const fn write(name: &'static str) -> Self {
        Self {
            name,
            access_mode: AccessMode::Write,
        }
    }

    /// Returns the stable action name.
    pub const fn name(self) -> &'static str {
        self.name
    }

    /// Returns the action's access mode.
    pub const fn access_mode(self) -> AccessMode {
        self.access_mode
    }
}

/// Cluster administration, authorized independently of database access.
pub const METASRV_ADMIN: PermissionAction = PermissionAction::write("metasrv.admin");

pub const COPY_TO: PermissionAction = PermissionAction::read("copy.to");
pub const PROMQL_QUERY: PermissionAction = PermissionAction::read("promql.query");
pub const LOG_QUERY: PermissionAction = PermissionAction::read("log.query");
pub const OPENTSDB_WRITE: PermissionAction = PermissionAction::write("opentsdb.write");
pub const INFLUXDB_WRITE: PermissionAction = PermissionAction::write("influxdb.write");
pub const PROM_STORE_WRITE: PermissionAction = PermissionAction::write("prom_store.write");
pub const PROM_STORE_READ: PermissionAction = PermissionAction::read("prom_store.read");
pub const OTLP_WRITE: PermissionAction = PermissionAction::write("otlp.write");
pub const LOG_WRITE: PermissionAction = PermissionAction::write("log.write");
pub const JAEGER_QUERY: PermissionAction = PermissionAction::read("jaeger.query");
pub const PIPELINE_QUERY: PermissionAction = PermissionAction::read("pipeline.query");
pub const PIPELINE_INSERT: PermissionAction = PermissionAction::write("pipeline.insert");
pub const PIPELINE_DELETE: PermissionAction = PermissionAction::write("pipeline.delete");
pub const DASHBOARD_QUERY: PermissionAction = PermissionAction::read("dashboard.query");
pub const DASHBOARD_SAVE: PermissionAction = PermissionAction::write("dashboard.save");
pub const DASHBOARD_DELETE: PermissionAction = PermissionAction::write("dashboard.delete");
/// Reading a telemetry table through the entity-graph derivation
/// (`greptime_private.semantic_entities` / `semantic_relationships`); checked
/// once per candidate source table with that table as the target.
pub const SEMANTIC_GRAPH_QUERY: PermissionAction = PermissionAction::read("semantic_graph.query");

/// All permission actions built into GreptimeDB.
///
/// Downstream crates may define additional actions with [`PermissionAction::read`] and
/// [`PermissionAction::write`].
pub const ALL_ACTIONS: &[PermissionAction] = &[
    METASRV_ADMIN,
    COPY_TO,
    PROMQL_QUERY,
    LOG_QUERY,
    OPENTSDB_WRITE,
    INFLUXDB_WRITE,
    PROM_STORE_WRITE,
    PROM_STORE_READ,
    OTLP_WRITE,
    LOG_WRITE,
    JAEGER_QUERY,
    PIPELINE_QUERY,
    PIPELINE_INSERT,
    PIPELINE_DELETE,
    DASHBOARD_QUERY,
    DASHBOARD_SAVE,
    DASHBOARD_DELETE,
    SEMANTIC_GRAPH_QUERY,
];

#[derive(Debug, Clone)]
pub enum PermissionReq<'a> {
    GrpcRequest(&'a Request),
    SqlStatement(&'a Statement),
    Action(PermissionAction),
    /// Accesses a catalog-scoped pipeline management endpoint.
    ///
    /// For read actions, `name` is `None` for untargeted checks such as inline `_dryrun`,
    /// which succeed when the caller may read any pipeline in `catalog`.
    Pipeline {
        catalog: &'a str,
        action: PermissionAction,
        name: Option<&'a str>,
    },
    /// Accesses a catalog-scoped dashboard management endpoint.
    ///
    /// For read actions, `name` is `None` for the initial list-endpoint gate before per-item
    /// filtering, which succeeds when the caller may read any dashboard in `catalog`.
    Dashboard {
        catalog: &'a str,
        action: PermissionAction,
        name: Option<&'a str>,
    },
    /// Enumerates a schema's metadata without accessing any table data.
    SchemaRead {
        catalog: &'a str,
        schema: &'a str,
    },
    /// Reads one table's or view's catalog metadata (its row in
    /// `information_schema.tables` / `columns` / `views`) without reading its
    /// data. Checked per row while those tables are scanned.
    TableMetadataRead {
        catalog: &'a str,
        schema: &'a str,
        table: &'a str,
        /// Physical metric tables back several logical tables; checkers that
        /// distinguish them read this flag.
        is_physical_metric_table: bool,
    },
    /// Like [`PermissionReq::TableMetadataRead`], for an object that lives in a
    /// system schema (`information_schema`, `greptime_private`, `pg_catalog`).
    /// Checkers decide it with the system-table policy (the rule that governs
    /// `SELECT ... FROM <schema>.<table>`), not with ordinary table ACLs.
    SystemTableMetadataRead {
        catalog: &'a str,
        schema: &'a str,
        table: &'a str,
    },
    /// Reads the definition or statistics of a catalog-scoped flow.
    FlowRead {
        catalog: &'a str,
        name: &'a str,
    },
    /// Reads the definition or active alerts of a catalog-scoped trigger.
    TriggerRead {
        catalog: &'a str,
        name: &'a str,
    },
    BulkInsert {
        catalog: &'a str,
        schema: &'a str,
        table: &'a str,
    },
}

impl<'a> PermissionReq<'a> {
    /// Returns true if the permission request is for read operations.
    pub fn is_readonly(&self) -> bool {
        match self {
            PermissionReq::GrpcRequest(Request::Query(query_request)) => {
                !matches!(query_request.query, Some(Query::InsertIntoPlan(_)))
            }
            PermissionReq::SqlStatement(stmt) => stmt.is_readonly(),
            PermissionReq::Action(action)
            | PermissionReq::Pipeline { action, .. }
            | PermissionReq::Dashboard { action, .. } => action.access_mode() == AccessMode::Read,
            PermissionReq::SchemaRead { .. }
            | PermissionReq::TableMetadataRead { .. }
            | PermissionReq::SystemTableMetadataRead { .. }
            | PermissionReq::FlowRead { .. }
            | PermissionReq::TriggerRead { .. } => true,

            PermissionReq::GrpcRequest(_) | PermissionReq::BulkInsert { .. } => false,
        }
    }

    /// Returns true if the permission request is for write operations.
    pub fn is_write(&self) -> bool {
        !self.is_readonly()
    }
}

#[derive(Debug)]
pub enum PermissionResp {
    Allow,
    Reject,
}

/// Result of prechecking table targets before resolving catalog
/// `is_physical_metric_table` metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TableTargetPrecheck {
    /// Authorization is already granted without resolving catalog metadata.
    Allow,
    /// Authorization is already rejected without resolving catalog metadata.
    Reject,
    /// Catalog `is_physical_metric_table` metadata must be resolved for the
    /// listed indices in [`PermissionTableTargets::Resolved`] (or an empty
    /// vec when the checker defers [`PermissionTableTargets::Unresolved`]
    /// to [`PermissionChecker::check_permission_with_table_targets`]),
    /// followed by [`PermissionChecker::check_permission_with_table_targets`].
    NeedsPhysicalResolution(Vec<usize>),
}

pub trait PermissionChecker: Send + Sync {
    fn check_permission(
        &self,
        user_info: UserInfoRef,
        req: PermissionReq,
    ) -> Result<PermissionResp>;

    fn check_permission_with_context(
        &self,
        user_info: UserInfoRef,
        req: PermissionReq,
        _current_schema: Option<&str>,
    ) -> Result<PermissionResp> {
        self.check_permission(user_info, req)
    }

    /// Returns whether authorization depends on resolved table targets.
    ///
    /// The conservative default keeps target resolution enabled. Implementations
    /// may return `false` only when their authorization result is independent of
    /// the `targets` passed to [`Self::check_permission_with_table_targets`].
    fn uses_table_targets(&self) -> bool {
        true
    }

    /// Extracts user-visible gRPC targets before the frontend classifies them
    /// using catalog metadata. Unrecognized requests must fail closed.
    fn grpc_table_targets(
        &self,
        _request: &Request,
        _catalog: &str,
        _schema: &str,
    ) -> PermissionTableTargets {
        PermissionTableTargets::Unresolved
    }

    /// Returns a permission decision or the indices of targets that need catalog resolution.
    ///
    /// A checker may return [`TableTargetPrecheck::Allow`] only after authorizing
    /// both the operation and access to every target. `Allow` skips
    /// [`Self::check_permission_with_table_targets`] for this request. Returning
    /// `NeedsPhysicalResolution(vec![])` runs that check without catalog lookups.
    ///
    /// A `false` [`PermissionTableTarget::is_physical_metric_table`] flag may
    /// mean the target has not been looked up yet. If its physical status could
    /// change the decision, include its index in [`TableTargetPrecheck::NeedsPhysicalResolution`].
    ///
    /// The conservative default delegates the authorization decision to
    /// [`Self::check_permission_with_table_targets`] with zero catalog lookups
    /// when [`Self::uses_table_targets`] is `false`, and otherwise requests
    /// physical resolution for every resolved target not already marked physical.
    fn precheck_table_targets(
        &self,
        _user_info: UserInfoRef,
        _req: PermissionReq,
        targets: &PermissionTableTargets,
        _current_schema: Option<&str>,
    ) -> Result<TableTargetPrecheck> {
        if !self.uses_table_targets() {
            return Ok(TableTargetPrecheck::NeedsPhysicalResolution(Vec::new()));
        }

        match targets {
            PermissionTableTargets::Resolved(targets) => {
                let indices = targets
                    .iter()
                    .enumerate()
                    .filter_map(|(index, target)| {
                        (!target.is_physical_metric_table).then_some(index)
                    })
                    .collect();
                Ok(TableTargetPrecheck::NeedsPhysicalResolution(indices))
            }
            PermissionTableTargets::Unresolved => {
                Ok(TableTargetPrecheck::NeedsPhysicalResolution(Vec::new()))
            }
        }
    }

    /// Checks the operation privilege and its resolved user-visible table targets.
    ///
    /// [`PermissionTableTargets::Resolved`] with an empty vector still requires
    /// checking the operation privilege in `req`, but has no table ACLs to check.
    ///
    /// ACL-aware implementations must apply any admin bypass first, then reject
    /// [`PermissionTableTargets::Unresolved`] for non-admin users.
    fn check_permission_with_table_targets(
        &self,
        user_info: UserInfoRef,
        req: PermissionReq,
        targets: PermissionTableTargets,
        current_schema: Option<&str>,
    ) -> Result<PermissionResp>;
}

fn check_permission_result(result: Result<PermissionResp>) -> Result<PermissionResp> {
    match result {
        Ok(PermissionResp::Reject) => PermissionDeniedSnafu.fail(),
        Ok(PermissionResp::Allow) => Ok(PermissionResp::Allow),
        Err(e) => Err(e),
    }
}

impl PermissionChecker for Option<&PermissionCheckerRef> {
    fn check_permission(
        &self,
        user_info: UserInfoRef,
        req: PermissionReq,
    ) -> Result<PermissionResp> {
        self.check_permission_with_context(user_info, req, None)
    }

    fn check_permission_with_context(
        &self,
        user_info: UserInfoRef,
        req: PermissionReq,
        current_schema: Option<&str>,
    ) -> Result<PermissionResp> {
        match self {
            Some(checker) => check_permission_result(checker.check_permission_with_context(
                user_info,
                req,
                current_schema,
            )),
            None => Ok(PermissionResp::Allow),
        }
    }

    fn uses_table_targets(&self) -> bool {
        match self {
            Some(checker) => checker.uses_table_targets(),
            None => false,
        }
    }

    fn grpc_table_targets(
        &self,
        request: &Request,
        catalog: &str,
        schema: &str,
    ) -> PermissionTableTargets {
        match self {
            Some(checker) => checker.grpc_table_targets(request, catalog, schema),
            None => PermissionTableTargets::Unresolved,
        }
    }

    fn precheck_table_targets(
        &self,
        user_info: UserInfoRef,
        req: PermissionReq,
        targets: &PermissionTableTargets,
        current_schema: Option<&str>,
    ) -> Result<TableTargetPrecheck> {
        match self {
            Some(checker) => {
                match checker.precheck_table_targets(user_info, req, targets, current_schema)? {
                    TableTargetPrecheck::Reject => PermissionDeniedSnafu.fail(),
                    other => Ok(other),
                }
            }
            None => Ok(TableTargetPrecheck::Allow),
        }
    }

    fn check_permission_with_table_targets(
        &self,
        user_info: UserInfoRef,
        req: PermissionReq,
        targets: PermissionTableTargets,
        current_schema: Option<&str>,
    ) -> Result<PermissionResp> {
        match self {
            Some(checker) => check_permission_result(checker.check_permission_with_table_targets(
                user_info,
                req,
                targets,
                current_schema,
            )),
            None => Ok(PermissionResp::Allow),
        }
    }
}

/// The default permission checker implementation.
/// It checks the permission mode of [DefaultUserInfo].
pub struct DefaultPermissionChecker;

impl DefaultPermissionChecker {
    /// Returns a new [PermissionCheckerRef] instance.
    pub fn arc() -> PermissionCheckerRef {
        Arc::new(DefaultPermissionChecker)
    }
}

impl PermissionChecker for DefaultPermissionChecker {
    fn check_permission(
        &self,
        user_info: UserInfoRef,
        req: PermissionReq,
    ) -> Result<PermissionResp> {
        if let Some(default_user) = user_info.as_any().downcast_ref::<DefaultUserInfo>() {
            let permission_mode = default_user.permission_mode();

            if req.is_readonly() && !permission_mode.can_read() {
                debug!(
                    "Permission denied: read operation not allowed, user = {}, permission = {}",
                    default_user.username(),
                    permission_mode.as_str()
                );
                return Ok(PermissionResp::Reject);
            }

            if req.is_write() && !permission_mode.can_write() {
                debug!(
                    "Permission denied: write operation not allowed, user = {}, permission = {}",
                    default_user.username(),
                    permission_mode.as_str()
                );
                return Ok(PermissionResp::Reject);
            }
        }

        // default allow all
        Ok(PermissionResp::Allow)
    }

    fn uses_table_targets(&self) -> bool {
        false
    }

    fn check_permission_with_table_targets(
        &self,
        user_info: UserInfoRef,
        req: PermissionReq,
        _targets: PermissionTableTargets,
        _current_schema: Option<&str>,
    ) -> Result<PermissionResp> {
        self.check_permission(user_info, req)
    }
}
#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;
    use crate::error::{Error, InternalStateSnafu};
    use crate::user_info::PermissionMode;

    struct TargetAwarePermissionChecker;

    impl PermissionChecker for TargetAwarePermissionChecker {
        fn check_permission(
            &self,
            _user_info: UserInfoRef,
            _req: PermissionReq,
        ) -> Result<PermissionResp> {
            Ok(PermissionResp::Reject)
        }

        fn grpc_table_targets(
            &self,
            request: &Request,
            catalog: &str,
            schema: &str,
        ) -> PermissionTableTargets {
            match request {
                Request::RowInserts(requests) => {
                    PermissionTableTargets::from_row_insert_requests(catalog, schema, requests)
                }
                _ => PermissionTableTargets::Unresolved,
            }
        }

        fn check_permission_with_table_targets(
            &self,
            _user_info: UserInfoRef,
            req: PermissionReq,
            targets: PermissionTableTargets,
            _current_schema: Option<&str>,
        ) -> Result<PermissionResp> {
            if !matches!(req, PermissionReq::Action(PROM_STORE_READ)) {
                return Ok(PermissionResp::Reject);
            }
            let PermissionTableTargets::Resolved(targets) = targets else {
                return Ok(PermissionResp::Reject);
            };
            if targets.iter().any(|target| target.table == "error") {
                return InternalStateSnafu {
                    msg: "testing".to_string(),
                }
                .fail();
            }
            Ok(if targets.iter().all(|target| target.table == "allowed") {
                PermissionResp::Allow
            } else {
                PermissionResp::Reject
            })
        }
    }

    fn resolved_targets(table: &str) -> PermissionTableTargets {
        PermissionTableTargets::resolved(vec![PermissionTableTarget::new(
            "greptime", "public", table,
        )])
    }

    #[test]
    fn test_resolve_permission_table_targets() {
        assert_eq!(
            PermissionTableTargets::Resolved(Vec::new()),
            PermissionTableTargets::resolved(Vec::new())
        );
        assert_eq!(
            resolved_targets("metrics"),
            PermissionTableTargets::Resolved(vec![PermissionTableTarget::new(
                "greptime", "public", "metrics"
            )])
        );

        for target in [
            PermissionTableTarget::new("", "public", "metrics"),
            PermissionTableTarget::new("greptime", "", "metrics"),
            PermissionTableTarget::new("greptime", "public", ""),
        ] {
            assert_eq!(
                PermissionTableTargets::Unresolved,
                PermissionTableTargets::resolved(vec![target])
            );
        }
    }

    #[test]
    fn test_resolve_row_insert_request_targets() {
        let requests = RowInsertRequests {
            inserts: ["cpu", "mem"]
                .into_iter()
                .map(|table_name| api::v1::RowInsertRequest {
                    table_name: table_name.to_string(),
                    ..Default::default()
                })
                .collect(),
        };

        assert_eq!(
            PermissionTableTargets::Resolved(vec![
                PermissionTableTarget::new("greptime", "public", "cpu"),
                PermissionTableTarget::new("greptime", "public", "mem"),
            ]),
            PermissionTableTargets::from_row_insert_requests("greptime", "public", &requests)
        );
        assert_eq!(
            PermissionTableTargets::Unresolved,
            PermissionTableTargets::from_row_insert_requests("", "public", &requests)
        );
        assert_eq!(
            PermissionTableTargets::Unresolved,
            PermissionTableTargets::from_row_insert_requests("greptime", "", &requests)
        );

        let unresolved = RowInsertRequests {
            inserts: vec![api::v1::RowInsertRequest::default()],
        };
        assert_eq!(
            PermissionTableTargets::Unresolved,
            PermissionTableTargets::from_row_insert_requests("greptime", "public", &unresolved)
        );

        let empty = RowInsertRequests::default();
        assert_eq!(
            PermissionTableTargets::Resolved(Vec::new()),
            PermissionTableTargets::from_row_insert_requests("greptime", "public", &empty)
        );
    }

    #[test]
    fn test_default_permission_checker_allow_all_operations() {
        let checker = DefaultPermissionChecker;
        let user_info =
            DefaultUserInfo::with_name_and_permission("test_user", PermissionMode::ReadWrite);

        let read_req = PermissionReq::Action(PROMQL_QUERY);
        let write_req = PermissionReq::Action(PROM_STORE_WRITE);

        let read_result = checker
            .check_permission(user_info.clone(), read_req)
            .unwrap();
        let write_result = checker.check_permission(user_info, write_req).unwrap();

        assert!(matches!(read_result, PermissionResp::Allow));
        assert!(matches!(write_result, PermissionResp::Allow));
    }

    #[test]
    fn test_default_permission_checker_readonly_user() {
        let checker = DefaultPermissionChecker;
        let user_info =
            DefaultUserInfo::with_name_and_permission("readonly_user", PermissionMode::ReadOnly);

        let read_req = PermissionReq::Action(PROMQL_QUERY);
        let write_req = PermissionReq::Action(PROM_STORE_WRITE);

        let read_result = checker
            .check_permission(user_info.clone(), read_req)
            .unwrap();
        let write_result = checker.check_permission(user_info, write_req).unwrap();

        assert!(matches!(read_result, PermissionResp::Allow));
        assert!(matches!(write_result, PermissionResp::Reject));
    }

    #[test]
    fn test_default_permission_checker_writeonly_user() {
        let checker = DefaultPermissionChecker;
        let user_info =
            DefaultUserInfo::with_name_and_permission("writeonly_user", PermissionMode::WriteOnly);

        let read_req = PermissionReq::Action(LOG_QUERY);
        let write_req = PermissionReq::Action(LOG_WRITE);

        let read_result = checker
            .check_permission(user_info.clone(), read_req)
            .unwrap();
        let write_result = checker.check_permission(user_info, write_req).unwrap();

        assert!(matches!(read_result, PermissionResp::Reject));
        assert!(matches!(write_result, PermissionResp::Allow));
    }

    #[test]
    fn test_grpc_insert_into_plan_is_write_request() {
        let request = Request::Query(api::v1::QueryRequest {
            query: Some(Query::InsertIntoPlan(api::v1::InsertIntoPlan::default())),
        });
        let req = PermissionReq::GrpcRequest(&request);

        assert!(req.is_write());
    }

    #[test]
    fn test_bulk_insert_is_write_request() {
        let req = PermissionReq::BulkInsert {
            catalog: "greptime",
            schema: "public",
            table: "metrics",
        };

        assert!(req.is_write());
    }

    #[test]
    fn test_action_access_modes() {
        let checker = DefaultPermissionChecker;
        let mut names = HashSet::new();

        for &action in ALL_ACTIONS {
            assert!(
                names.insert(action.name()),
                "duplicate permission action: {}",
                action.name()
            );
            let access_mode = action.access_mode();
            let req = PermissionReq::Action(action);
            assert_eq!(
                access_mode == AccessMode::Read,
                req.is_readonly(),
                "{}",
                action.name()
            );

            if matches!(action, PIPELINE_QUERY | PIPELINE_INSERT | PIPELINE_DELETE) {
                for name in [None, Some("etl")] {
                    let pipeline_req = PermissionReq::Pipeline {
                        catalog: "greptime",
                        action,
                        name,
                    };
                    assert_eq!(
                        access_mode == AccessMode::Read,
                        pipeline_req.is_readonly(),
                        "{} ({name:?})",
                        action.name()
                    );
                }
            }
            if matches!(action, DASHBOARD_QUERY | DASHBOARD_SAVE | DASHBOARD_DELETE) {
                for name in [None, Some("ops")] {
                    let dashboard_req = PermissionReq::Dashboard {
                        catalog: "greptime",
                        action,
                        name,
                    };
                    assert_eq!(
                        access_mode == AccessMode::Read,
                        dashboard_req.is_readonly(),
                        "{} ({name:?})",
                        action.name()
                    );
                }
            }

            for (permission_mode, allowed) in [
                (PermissionMode::ReadOnly, access_mode == AccessMode::Read),
                (PermissionMode::WriteOnly, access_mode == AccessMode::Write),
                (PermissionMode::ReadWrite, true),
            ] {
                let user = DefaultUserInfo::with_name_and_permission("test_user", permission_mode);
                let result = checker.check_permission(user, req.clone()).unwrap();
                assert_eq!(
                    allowed,
                    matches!(result, PermissionResp::Allow),
                    "{permission_mode:?}: {}",
                    action.name()
                );
            }
        }
    }

    #[test]
    fn test_table_target_permission_forwarding() {
        let inner_checker: PermissionCheckerRef = Arc::new(TargetAwarePermissionChecker);
        let checker = Some(&inner_checker);
        assert!(checker.uses_table_targets());

        let allowed = checker
            .check_permission_with_table_targets(
                crate::userinfo_by_name(None),
                PermissionReq::Action(PROM_STORE_READ),
                resolved_targets("allowed"),
                None,
            )
            .unwrap();
        assert!(matches!(allowed, PermissionResp::Allow));

        let empty = checker
            .check_permission_with_table_targets(
                crate::userinfo_by_name(None),
                PermissionReq::Action(PROM_STORE_READ),
                PermissionTableTargets::resolved(Vec::new()),
                None,
            )
            .unwrap();
        assert!(matches!(empty, PermissionResp::Allow));

        let rejected_operation = checker.check_permission_with_table_targets(
            crate::userinfo_by_name(None),
            PermissionReq::Action(PROM_STORE_WRITE),
            PermissionTableTargets::resolved(Vec::new()),
            None,
        );
        assert!(matches!(
            rejected_operation,
            Err(Error::PermissionDenied { .. })
        ));

        let rejected = checker.check_permission_with_table_targets(
            crate::userinfo_by_name(None),
            PermissionReq::Action(PROM_STORE_READ),
            resolved_targets("denied"),
            None,
        );
        assert!(matches!(rejected, Err(Error::PermissionDenied { .. })));

        let mixed = checker.check_permission_with_table_targets(
            crate::userinfo_by_name(None),
            PermissionReq::Action(PROM_STORE_READ),
            PermissionTableTargets::resolved(vec![
                PermissionTableTarget::new("greptime", "public", "allowed"),
                PermissionTableTarget::new("greptime", "public", "denied"),
            ]),
            None,
        );
        assert!(matches!(mixed, Err(Error::PermissionDenied { .. })));

        let error = checker.check_permission_with_table_targets(
            crate::userinfo_by_name(None),
            PermissionReq::Action(PROM_STORE_READ),
            resolved_targets("error"),
            None,
        );
        assert!(matches!(error, Err(Error::InternalState { msg }) if msg == "testing"));

        let no_checker: Option<&PermissionCheckerRef> = None;
        assert!(!no_checker.uses_table_targets());
        for request in [
            Request::RowInserts(RowInsertRequests {
                inserts: vec![api::v1::RowInsertRequest {
                    table_name: "allowed".to_string(),
                    ..Default::default()
                }],
            }),
            Request::RowInserts(RowInsertRequests::default()),
            Request::Query(api::v1::QueryRequest::default()),
        ] {
            assert_eq!(
                inner_checker.grpc_table_targets(&request, "catalog", "schema"),
                checker.grpc_table_targets(&request, "catalog", "schema"),
            );
            assert_eq!(
                PermissionTableTargets::Unresolved,
                no_checker.grpc_table_targets(&request, "catalog", "schema"),
            );
        }
        let allowed = no_checker
            .check_permission_with_table_targets(
                crate::userinfo_by_name(None),
                PermissionReq::Action(PROM_STORE_READ),
                PermissionTableTargets::Unresolved,
                None,
            )
            .unwrap();
        assert!(matches!(allowed, PermissionResp::Allow));
    }

    #[test]
    fn test_default_permission_checker_table_target_parity() {
        let checker = DefaultPermissionChecker;
        assert!(!checker.uses_table_targets());

        for (permission, req) in [
            (
                PermissionMode::ReadOnly,
                PermissionReq::Action(PROMQL_QUERY),
            ),
            (
                PermissionMode::ReadOnly,
                PermissionReq::Action(PROM_STORE_WRITE),
            ),
            (
                PermissionMode::WriteOnly,
                PermissionReq::Action(PROMQL_QUERY),
            ),
            (
                PermissionMode::WriteOnly,
                PermissionReq::Action(PROM_STORE_WRITE),
            ),
        ] {
            let user = DefaultUserInfo::with_name_and_permission("test_user", permission);
            let direct = checker.check_permission(user.clone(), req.clone()).unwrap();
            let targeted = checker
                .check_permission_with_table_targets(user, req, resolved_targets("metrics"), None)
                .unwrap();

            assert_eq!(
                matches!(direct, PermissionResp::Allow),
                matches!(targeted, PermissionResp::Allow)
            );
        }
    }

    #[test]
    fn test_default_precheck_table_targets() {
        let default_checker = DefaultPermissionChecker;
        let ro_user = DefaultUserInfo::with_name_and_permission("ro", PermissionMode::ReadOnly);
        let rw_user = DefaultUserInfo::with_name_and_permission("rw", PermissionMode::ReadWrite);
        let targets = resolved_targets("metrics");

        assert_eq!(
            default_checker
                .precheck_table_targets(
                    ro_user.clone(),
                    PermissionReq::Action(PROMQL_QUERY),
                    &targets,
                    None
                )
                .unwrap(),
            TableTargetPrecheck::NeedsPhysicalResolution(Vec::new())
        );
        assert_eq!(
            default_checker
                .precheck_table_targets(
                    ro_user,
                    PermissionReq::Action(PROM_STORE_WRITE),
                    &targets,
                    None
                )
                .unwrap(),
            TableTargetPrecheck::NeedsPhysicalResolution(Vec::new())
        );
        assert_eq!(
            default_checker
                .precheck_table_targets(
                    rw_user,
                    PermissionReq::Action(PROM_STORE_WRITE),
                    &targets,
                    None
                )
                .unwrap(),
            TableTargetPrecheck::NeedsPhysicalResolution(Vec::new())
        );

        struct EndpointTargetIndependentChecker;
        impl PermissionChecker for EndpointTargetIndependentChecker {
            fn check_permission(&self, _: UserInfoRef, _: PermissionReq) -> Result<PermissionResp> {
                panic!("precheck_table_targets must not bypass check_permission_with_table_targets")
            }

            fn uses_table_targets(&self) -> bool {
                false
            }

            fn check_permission_with_table_targets(
                &self,
                _: UserInfoRef,
                _: PermissionReq,
                _: PermissionTableTargets,
                _: Option<&str>,
            ) -> Result<PermissionResp> {
                Ok(PermissionResp::Reject)
            }
        }
        assert_eq!(
            EndpointTargetIndependentChecker
                .precheck_table_targets(
                    crate::userinfo_by_name(None),
                    PermissionReq::Action(PROM_STORE_WRITE),
                    &targets,
                    None,
                )
                .unwrap(),
            TableTargetPrecheck::NeedsPhysicalResolution(Vec::new())
        );

        let target_aware: PermissionCheckerRef = Arc::new(TargetAwarePermissionChecker);
        let mixed_targets = PermissionTableTargets::resolved(vec![
            PermissionTableTarget::new("greptime", "public", "allowed"),
            PermissionTableTarget::new("greptime", "public", "physical")
                .with_physical_metric_table(true),
            PermissionTableTarget::new("greptime", "public", "other"),
        ]);
        assert_eq!(
            target_aware
                .precheck_table_targets(
                    crate::userinfo_by_name(None),
                    PermissionReq::Action(PROM_STORE_READ),
                    &mixed_targets,
                    None,
                )
                .unwrap(),
            TableTargetPrecheck::NeedsPhysicalResolution(vec![0, 2])
        );
        assert_eq!(
            target_aware
                .precheck_table_targets(
                    crate::userinfo_by_name(None),
                    PermissionReq::Action(PROM_STORE_READ),
                    &PermissionTableTargets::Unresolved,
                    None,
                )
                .unwrap(),
            TableTargetPrecheck::NeedsPhysicalResolution(Vec::new())
        );

        let some_target_aware = Some(&target_aware);
        assert_eq!(
            some_target_aware
                .precheck_table_targets(
                    crate::userinfo_by_name(None),
                    PermissionReq::Action(PROM_STORE_READ),
                    &mixed_targets,
                    None,
                )
                .unwrap(),
            TableTargetPrecheck::NeedsPhysicalResolution(vec![0, 2])
        );

        struct PrecheckRejectChecker;
        impl PermissionChecker for PrecheckRejectChecker {
            fn check_permission(&self, _: UserInfoRef, _: PermissionReq) -> Result<PermissionResp> {
                Ok(PermissionResp::Reject)
            }

            fn precheck_table_targets(
                &self,
                _: UserInfoRef,
                _: PermissionReq,
                _: &PermissionTableTargets,
                _: Option<&str>,
            ) -> Result<TableTargetPrecheck> {
                Ok(TableTargetPrecheck::Reject)
            }

            fn check_permission_with_table_targets(
                &self,
                _: UserInfoRef,
                _: PermissionReq,
                _: PermissionTableTargets,
                _: Option<&str>,
            ) -> Result<PermissionResp> {
                Ok(PermissionResp::Reject)
            }
        }
        let reject_ref: PermissionCheckerRef = Arc::new(PrecheckRejectChecker);
        let some_reject = Some(&reject_ref);
        let rejected = some_reject.precheck_table_targets(
            crate::userinfo_by_name(None),
            PermissionReq::Action(PROM_STORE_WRITE),
            &targets,
            None,
        );
        assert!(matches!(rejected, Err(Error::PermissionDenied { .. })));

        let no_checker: Option<&PermissionCheckerRef> = None;
        assert_eq!(
            no_checker
                .precheck_table_targets(
                    crate::userinfo_by_name(None),
                    PermissionReq::Action(PROM_STORE_WRITE),
                    &PermissionTableTargets::Unresolved,
                    None,
                )
                .unwrap(),
            TableTargetPrecheck::Allow
        );
    }
}
