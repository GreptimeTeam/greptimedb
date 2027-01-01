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

//! Whole-call retry ownership for distributed direct inserts.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::mem::size_of;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock};

use ahash::HashMap as AHashMap;
use api::v1::region::{
    InsertRequest as RegionInsertRequest, RegionRequest, RegionRequestHeader, region_request::Body,
};
use api::v1::{
    ColumnDataTypeExtension, ColumnSchema as ProtoColumnSchema, JsonValue, Row, Rows, Value,
    column_data_type_extension::TypeExt, json_value::Value as ProtoJsonValue, value::ValueData,
};
use common_catalog::consts::{MITO_ENGINE, MITO2_ENGINE};
use common_meta::error::Error as MetaError;
use common_meta::error::Result as MetaResult;
use common_meta::peer::{Peer, PeerRef};
use common_meta::rpc::router::RegionRoute;
use datatypes::data_type::ConcreteDataType;
use datatypes::schema::{ColumnDefaultConstraint, ColumnSchema, Metadata, TIME_INDEX_KEY};
use datatypes::value::Value as DatatypesValue;
use partition::manager::{PartitionInfoWithVersion, PartitionRuleManager};
use session::write_progress::WriteProgress;
use snafu::{OptionExt, ResultExt};
use store_api::metric_engine_consts::{
    MEMTABLE_PARTITION_TREE_PRIMARY_KEY_ENCODING, PRIMARY_KEY_ENCODING,
};
use store_api::mito_engine_options::APPEND_MODE_KEY;
use store_api::storage::{RegionId, TableId};
use table::metadata::{TableInfoRef, TableType};

use crate::error::{self, RequestRegionSnafu, UnexpectedSnafu, WriteQueueUnavailableSnafu};
use crate::write_dispatcher::capture::PreparedFirstRound;
use crate::write_dispatcher::{EntryNotifications, WriteDispatcher};
use crate::write_queue::{
    COMPLETION_STATE_ALLOWANCE, ChargeGuard, ColumnCompatibility, RECORD_STATE_ALLOWANCE,
    REQUEST_HANDLE_ALLOWANCE, SharedCharge,
};

/// Internal, default-disabled write queue runtime state.
pub(crate) struct WriteQueueRuntime {
    max_bytes: u64,
    open: AtomicBool,
    #[cfg(test)]
    preparation_barrier: Option<tokio::sync::Barrier>,
}

impl WriteQueueRuntime {
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn new(max_bytes: u64) -> Self {
        Self {
            max_bytes,
            open: AtomicBool::new(true),
            #[cfg(test)]
            preparation_barrier: None,
        }
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn close(&self) {
        self.open.store(false, Ordering::Release);
    }
}

/// The immutable retry owner selected before the first Write RPC.
pub(crate) enum PreparedWriteCall {
    Legacy {
        writes: Vec<(PeerRef, RegionRequest, EntryNotifications)>,
    },
    Queue(PreparedFirstRound),
}

struct RegionExpectation {
    partition_expr_version: u64,
    leader_peer: Peer,
}

struct TablePlanSnapshot {
    table_version: u64,
    route_version: u64,
    metadata_bytes: Option<u64>,
    regions: HashMap<RegionId, RegionExpectation>,
}

struct QueueCallSnapshot {
    tables: HashMap<TableId, TablePlanSnapshot>,
}

impl WriteDispatcher {
    /// Selects one retry owner for this insert batch before any Region write RPC.
    /// Only the direct-insert producer may provide planning metadata. Its
    /// header comes from RegionRequestFactory with a fresh W3C context.
    pub(crate) async fn prepare_write_call(
        &self,
        mut requests: Vec<(RegionRequest, EntryNotifications)>,
        planning: Option<&AHashMap<TableId, TableInfoRef>>,
        progress: Option<Arc<WriteProgress>>,
    ) -> error::Result<PreparedWriteCall> {
        let (Some(runtime), Some(planning)) = (self.queue.as_ref(), planning) else {
            return self.prepare_legacy_write_call(requests).await;
        };
        // The direct-insert producer sends all normal Regions in one envelope.
        let [(request, notifications)] = requests.as_mut_slice() else {
            return self.prepare_legacy_write_call(requests).await;
        };
        let Some(Body::Inserts(inserts)) = &mut request.body else {
            return self.prepare_legacy_write_call(requests).await;
        };
        if inserts.requests.is_empty()
            || !notifications.is_empty()
            || progress
                .as_deref()
                .is_some_and(WriteProgress::has_opaque_attachments)
        {
            return self.prepare_legacy_write_call(requests).await;
        }

        let Some(snapshot) =
            eligible_snapshot(&self.partition_manager, &inserts.requests, planning).await?
        else {
            return self.prepare_legacy_write_call(requests).await;
        };
        if !all_records_fit_individually(
            &inserts.requests,
            header_bytes(request.header.as_ref()),
            &snapshot,
            progress.is_some(),
            runtime.max_bytes,
        ) {
            return self.prepare_legacy_write_call(requests).await;
        }

        // Only reorder after ruling out Legacy. Preserve repeated requests to one Region.
        inserts.requests.sort_by_key(|insert| insert.region_id);

        #[cfg(test)]
        if let Some(barrier) = &runtime.preparation_barrier {
            barrier.wait().await;
            barrier.wait().await;
        }
        let prepared = self
            .prepare_first_round(vec![std::mem::take(request)], progress)
            .await
            .context(RequestRegionSnafu)?;
        snapshot.validate(&prepared)?;
        // Peer resolution exposes the leader but not the route version.
        // A partition change can keep the same leader.
        for (&id, table) in validation_order(&snapshot.tables) {
            let (physical_id, route) = self
                .partition_manager
                .find_physical_table_route_with_id(id)
                .await
                .context(error::FindRegionLeaderSnafu)?;
            if physical_id != id || route.version() != table.route_version {
                return Err(inconsistent_metadata(format!(
                    "route changed for table {id}"
                )));
            }
        }

        // The last open observation selects the owner. Later closure cannot
        // send a prepared call back through inline retries.
        if !runtime.open.load(Ordering::Acquire) {
            return WriteQueueUnavailableSnafu.fail();
        }
        Ok(PreparedWriteCall::Queue(prepared))
    }

    async fn prepare_legacy_write_call(
        &self,
        requests: Vec<(RegionRequest, EntryNotifications)>,
    ) -> error::Result<PreparedWriteCall> {
        let writes = self.prepare_with(requests).await?;
        Ok(PreparedWriteCall::Legacy { writes })
    }

    /// Executes one prepared call through its fixed retry owner.
    pub(crate) async fn execute_prepared_write_call(
        &self,
        prepared: PreparedWriteCall,
        cancellation: Option<&tokio_util::sync::CancellationToken>,
        progress: Option<Arc<WriteProgress>>,
    ) -> MetaResult<api::region::RegionResponse> {
        match prepared {
            PreparedWriteCall::Legacy { writes } => {
                self.execute_with_progress(writes, None, cancellation, progress)
                    .await
            }
            PreparedWriteCall::Queue(call) => {
                let captured = self.execute_first_round(call).await;
                drop(captured.entries);
                into_meta_result(captured.result)
            }
        }
    }
}

fn into_meta_result(
    result: std::result::Result<api::region::RegionResponse, Arc<MetaError>>,
) -> MetaResult<api::region::RegionResponse> {
    result.map_err(|error| match Arc::try_unwrap(error) {
        Ok(error) => error,
        Err(shared) => MetaError::BatchRequest { source: shared },
    })
}

impl QueueCallSnapshot {
    fn validate(&self, prepared: &PreparedFirstRound) -> error::Result<()> {
        for attempt in prepared.attempts() {
            let entry = &attempt.entry;
            let id = entry.region_id;
            let table = self.tables.get(&id.table_id()).ok_or_else(|| {
                inconsistent_metadata(format!("unexpected table for region {id}"))
            })?;
            let region = table
                .regions
                .get(&id)
                .ok_or_else(|| inconsistent_metadata(format!("unexpected prepared region {id}")))?;
            if attempt.request.region_id != id.as_u64()
                || entry.peer.id != region.leader_peer.id
                || entry.peer.addr != region.leader_peer.addr
                || attempt.request.partition_expr_version.map(|v| v.value)
                    != Some(region.partition_expr_version)
            {
                return Err(inconsistent_metadata(format!(
                    "prepared attempt {} does not match region {id} at table version {} and route version {}",
                    entry.ordinal, table.table_version, table.route_version
                )));
            }
        }
        Ok(())
    }
}

fn use_linear_lookup(requested: usize, partitions: usize, routes: usize) -> bool {
    // A few linear searches can beat probing the requested-ID map for each
    // source entry. Also keep linear lookup when the total scan cost is small.
    const MIN_INDEXED_REQUESTS: usize = 48;
    const MIN_INDEXED_COMPARISONS: usize = 8192;
    requested < MIN_INDEXED_REQUESTS
        || requested.saturating_mul(partitions.saturating_add(routes)) < MIN_INDEXED_COMPARISONS
}

struct RequestedRegion<'a> {
    version: u64,
    partition: Option<&'a PartitionInfoWithVersion>,
    route: Option<&'a RegionRoute>,
}

// Competing preparation errors can carry different retry hints. Check tables
// and their Regions by ascending ID, independently of first-round ordinals.
fn validation_order<K: Ord + Copy, V>(entries: impl IntoIterator<Item = (K, V)>) -> Vec<(K, V)> {
    let mut entries: Vec<_> = entries.into_iter().collect();
    entries.sort_unstable_by_key(|&(id, _)| id);
    entries
}

async fn eligible_snapshot(
    partition_manager: &PartitionRuleManager,
    inserts: &[RegionInsertRequest],
    planning: &AHashMap<TableId, TableInfoRef>,
) -> error::Result<Option<QueueCallSnapshot>> {
    // Check the planned inputs for the whole call before resolving any leaders.
    let mut region_requests = HashMap::new();
    for insert in inserts {
        let Some(version) = insert.partition_expr_version.map(|v| v.value) else {
            return Ok(None);
        };
        let region_id = RegionId::from_u64(insert.region_id);
        let table_id = region_id.table_id();
        let (_, regions) = match region_requests.entry(table_id) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let info = planning.get(&table_id).ok_or_else(|| {
                    inconsistent_metadata(format!("missing planning metadata for table {table_id}"))
                })?;
                if info.ident.table_id != table_id {
                    return Err(inconsistent_metadata(format!(
                        "planning identity changed for table {table_id}"
                    )));
                }
                if !eligible_table(info) || !eligible_schema(info) {
                    return Ok(None);
                }
                entry.insert((info, HashMap::new()))
            }
        };
        let requested = RequestedRegion {
            version,
            partition: None,
            route: None,
        };
        if let Some(existing) = regions.insert(region_id, requested)
            && existing.version != version
        {
            return Err(inconsistent_metadata(format!(
                "conflicting partition versions for region {region_id}"
            )));
        }
    }

    let mut tables = HashMap::with_capacity(region_requests.len());
    for (table_id, (info, mut regions)) in validation_order(region_requests) {
        let (physical_id, route) = partition_manager
            .find_physical_table_route_with_id(table_id)
            .await
            .context(error::FindRegionLeaderSnafu)?;
        if physical_id != table_id {
            return Ok(None);
        }
        let partition_info = partition_manager
            .find_physical_partition_info(table_id)
            .await
            .with_context(|_| error::FindTablePartitionRuleSnafu {
                table_name: info.name.clone(),
            })?;
        if partition_info.route_version != route.version() {
            return Err(inconsistent_metadata(format!(
                "route changed for table {table_id}"
            )));
        }
        if use_linear_lookup(
            regions.len(),
            partition_info.partitions.len(),
            route.region_routes.len(),
        ) {
            for (&id, region) in &mut regions {
                region.partition = partition_info.partitions.iter().find(|p| p.id == id);
                region.route = route.region_routes.iter().find(|r| r.region.id == id);
            }
        } else {
            // Reuse the requested IDs as the index and keep the first match,
            // including a route with no leader.
            for partition in &partition_info.partitions {
                if let Some(region) = regions.get_mut(&partition.id) {
                    region.partition.get_or_insert(partition);
                }
            }
            for entry in &route.region_routes {
                if let Some(region) = regions.get_mut(&entry.region.id) {
                    region.route.get_or_insert(entry);
                }
            }
        }
        let mut expectations = HashMap::with_capacity(regions.len());
        for (region_id, region) in validation_order(regions) {
            let version = region.version;
            let partition = region.partition.ok_or_else(|| {
                inconsistent_metadata(format!("missing writable partition for region {region_id}"))
            })?;
            if partition.partition_expr.is_none()
                || partition.partition_expr_version != Some(version)
            {
                return Err(inconsistent_metadata(format!(
                    "partition changed for region {region_id}"
                )));
            }
            let leader_peer = region
                .route
                .and_then(|r| r.leader_peer.clone())
                .context(partition::error::FindLeaderSnafu {
                    table_id,
                    region_id,
                })
                .context(error::FindRegionLeaderSnafu)?;
            expectations.insert(
                region_id,
                RegionExpectation {
                    partition_expr_version: version,
                    leader_peer,
                },
            );
        }
        tables.insert(
            table_id,
            TablePlanSnapshot {
                table_version: info.ident.version,
                route_version: route.version(),
                // Only all_records_fit_individually can exclude the call on size. Finish every
                // table's route checks even if an earlier estimate is unknown.
                metadata_bytes: table_metadata_bytes(info),
                regions: expectations,
            },
        );
    }
    Ok(Some(QueueCallSnapshot { tables }))
}

fn eligible_table(info: &TableInfoRef) -> bool {
    if info.table_type != TableType::Base || info.is_physical_table() || info.is_ttl_instant_table()
    {
        return false;
    }
    if !matches!(info.meta.engine.as_str(), MITO_ENGINE | MITO2_ENGINE) {
        return false;
    }
    let extra = &info.meta.options.extra_options;
    if extra
        .get(APPEND_MODE_KEY)
        .is_some_and(|value| value.parse::<bool>() != Ok(false))
    {
        return false;
    }
    extra
        .get(PRIMARY_KEY_ENCODING)
        .or_else(|| extra.get(MEMTABLE_PARTITION_TREE_PRIMARY_KEY_ENCODING))
        .is_none_or(|encoding| encoding.eq_ignore_ascii_case("dense"))
}

fn eligible_schema(info: &TableInfoRef) -> bool {
    let ids = &info.meta.column_ids;
    let schema = &info.meta.schema;
    let columns = schema.column_schemas();
    if ids.len() != columns.len()
        || ids.iter().collect::<std::collections::HashSet<_>>().len() != columns.len()
    {
        return false;
    }
    columns
        .iter()
        .all(|column| eligible_column_type(&column.data_type))
}

fn eligible_column_type(data_type: &ConcreteDataType) -> bool {
    match data_type {
        ConcreteDataType::Null(_)
        | ConcreteDataType::Boolean(_)
        | ConcreteDataType::Int8(_)
        | ConcreteDataType::Int16(_)
        | ConcreteDataType::Int32(_)
        | ConcreteDataType::Int64(_)
        | ConcreteDataType::UInt8(_)
        | ConcreteDataType::UInt16(_)
        | ConcreteDataType::UInt32(_)
        | ConcreteDataType::UInt64(_)
        | ConcreteDataType::Float32(_)
        | ConcreteDataType::Float64(_)
        | ConcreteDataType::Decimal128(_)
        | ConcreteDataType::Binary(_)
        | ConcreteDataType::String(_)
        | ConcreteDataType::Date(_)
        | ConcreteDataType::Timestamp(_)
        | ConcreteDataType::Time(_)
        | ConcreteDataType::Duration(_)
        | ConcreteDataType::Interval(_)
        | ConcreteDataType::Vector(_) => true,
        ConcreteDataType::Json(json) => !json.is_json2(),
        ConcreteDataType::List(_)
        | ConcreteDataType::Dictionary(_)
        | ConcreteDataType::Struct(_) => false,
    }
}

fn inconsistent_metadata(detail: impl Into<String>) -> error::Error {
    UnexpectedSnafu {
        violated: detail.into(),
    }
    .build()
}

fn shared_progress_bytes() -> Option<u64> {
    size_of::<WriteProgress>()
        .checked_add(2 * size_of::<usize>())?
        .checked_add(size_of::<ChargeGuard>())?
        .checked_add(2 * size_of::<usize>())
        .and_then(|bytes| u64::try_from(bytes).ok())
}

// Rust 1.100.1: hashbrown 0.17.1 capacity_to_buckets, TableLayout and RawTable::clone
// https://docs.rs/crate/hashbrown/0.17.1/source/src/raw.rs
// One or two inserts into a fresh string map allocate four buckets. Cloning
// preserves them. Allow up to 16-byte alignment and one extra control group.
const INITIAL_MAP_BYTES: usize = (4 * size_of::<(String, String)>()).next_multiple_of(16) + 4 + 16;

// Plan the metadata owned by ColumnCompatibility.schema from immutable,
// insert-only templates. Its map must come from this source, never a clone
// of the catalog map (which can retain arbitrary deleted slots). Require
// exact equality so no planning-time schema property is dropped.
fn compatibility_metadata(column: &ColumnSchema) -> Option<&'static Metadata> {
    static EMPTY: LazyLock<Metadata> = LazyLock::new(Metadata::new);
    static TIME_INDEX: LazyLock<Metadata> =
        LazyLock::new(|| Metadata::from([(TIME_INDEX_KEY.to_string(), "true".to_string())]));
    let metadata = if column.is_time_index() {
        &*TIME_INDEX
    } else {
        &*EMPTY
    };
    (column.metadata() == metadata).then_some(metadata)
}

// RecordCharge covers owned buffers. Admission adds fixed inline/handle costs separately.
fn table_metadata_bytes(info: &TableInfoRef) -> Option<u64> {
    let columns = info.meta.schema.column_schemas();
    let mut bytes = columns
        .len()
        .checked_mul(size_of::<ColumnCompatibility>())?
        .checked_add(info.meta.engine.capacity())?;
    for column in columns {
        // ColumnCompatibility already includes the inline ColumnSchema and default.
        let default_bytes = match column.default_constraint() {
            Some(ColumnDefaultConstraint::Function(expr)) => expr.capacity(),
            // StringBytes clones its String into a new buffer of the visible length.
            Some(ColumnDefaultConstraint::Value(DatatypesValue::String(s))) => s.len(),
            // Bytes can share a larger backing allocation. Nested values also lack
            // a retained-capacity estimate.
            Some(ColumnDefaultConstraint::Value(
                DatatypesValue::Binary(_)
                | DatatypesValue::List(_)
                | DatatypesValue::Struct(_)
                | DatatypesValue::Json(_),
            )) => return None,
            _ => 0,
        };
        bytes = bytes
            .checked_add(default_bytes)?
            .checked_add(column.name.capacity())?;
        let metadata = compatibility_metadata(column)?;
        if !metadata.is_empty() {
            bytes = bytes.checked_add(initial_map_bytes(metadata)?)?;
        }
    }
    bytes.try_into().ok()
}

// Only for known one- or two-insert constructions, never for request options.
fn initial_map_bytes(map: &HashMap<String, String>) -> Option<usize> {
    map.iter().try_fold(INITIAL_MAP_BYTES, |bytes, (k, v)| {
        bytes.checked_add(k.capacity())?.checked_add(v.capacity())
    })
}

fn header_bytes(header: Option<&RegionRequestHeader>) -> Option<u64> {
    // set_accept_partial_result inserts into a fresh QueryContext. The peer
    // batch and split_request clone it, leaving one header per retained Region.
    let mut total = INITIAL_MAP_BYTES + api::region::ACCEPT_PARTIAL_RESULT.len() + "true".len();
    if let Some(header) = header {
        // Direct inserts create a fresh header with no query context. Do not
        // guess the cost of extending/replacing an arbitrary context's maps.
        if header.query_context.is_some() {
            return None;
        }
        // dispatch_normal_region_requests uses TracingContext::to_w3c, which
        // injects only traceparent and tracestate into a new map, or neither.
        let trace = &header.tracing_context;
        total = total.checked_add(header.dbname.capacity())?;
        // Reject inputs inconsistent with that producer. These checks alone
        // cannot establish the allocation history of an arbitrary map.
        match trace.len() {
            0 if trace.capacity() == 0 => (),
            2 if trace.capacity() == 3
                && trace.contains_key("traceparent")
                && trace.contains_key("tracestate") =>
            {
                total = total.checked_add(initial_map_bytes(trace)?)?;
            }
            _ => return None,
        }
    }
    total.try_into().ok()
}

// A record that exceeds the limit or cannot be measured excludes the whole call.
fn retained_bytes(
    insert: &RegionInsertRequest,
    header: u64,
    snapshot: &QueueCallSnapshot,
    has_progress: bool,
    max_bytes: u64,
) -> Option<u64> {
    let id = RegionId::from_u64(insert.region_id);
    let table = snapshot.tables.get(&id.table_id())?;
    let peer = &table.regions.get(&id)?.leader_peer;
    // split_request retains a one-element insert vector in Arc<RegionRequest>.
    // WriteAttribution::new creates exactly one span per direct insert.
    let fixed = size_of::<RegionRequest>()
        .checked_add(2 * size_of::<usize>())?
        .checked_add(size_of::<RegionInsertRequest>())?
        .checked_add(size_of::<(usize, Option<Arc<WriteProgress>>)>())?
        .checked_add(peer.addr.capacity())?;
    let mut bytes = header
        .checked_add(u64::try_from(fixed).ok()?)?
        .checked_add(table.metadata_bytes?)?
        .checked_add(REQUEST_HANDLE_ALLOWANCE)?
        .checked_add(RECORD_STATE_ALLOWANCE)?
        .checked_add(COMPLETION_STATE_ALLOWANCE)?;
    if has_progress {
        // Each record must fit alone, including one shared allocation and
        // both the record and retained-request guard vector buffers.
        bytes = bytes
            .checked_add(shared_progress_bytes()?)?
            .checked_add(u64::try_from(2 * size_of::<SharedCharge>()).ok()?)?;
    }
    add_rows(insert.rows.as_ref()?, bytes, max_bytes)
}

fn all_records_fit_individually(
    inserts: &[RegionInsertRequest],
    header_bytes: Option<u64>,
    snapshot: &QueueCallSnapshot,
    has_progress: bool,
    max_bytes: u64,
) -> bool {
    let Some(header) = header_bytes else {
        return false;
    };
    if snapshot
        .tables
        .values()
        .any(|table| table.metadata_bytes.is_none())
    {
        return false;
    }
    inserts
        .iter()
        .all(|insert| retained_bytes(insert, header, snapshot, has_progress, max_bytes).is_some())
}

fn vec_capacity_bytes<T>(capacity: usize) -> Option<u64> {
    capacity.checked_mul(size_of::<T>())?.try_into().ok()
}

fn add_rows(rows: &Rows, mut total: u64, max_bytes: u64) -> Option<u64> {
    total = total.checked_add(vec_capacity_bytes::<ProtoColumnSchema>(
        rows.schema.capacity(),
    )?)?;
    total = total.checked_add(vec_capacity_bytes::<Row>(rows.rows.capacity())?)?;
    if total > max_bytes {
        return None;
    }
    for schema in &rows.schema {
        total = add_column_schema(schema, total)?;
    }
    for row in &rows.rows {
        total = total.checked_add(vec_capacity_bytes::<Value>(row.values.capacity())?)?;
        if total > max_bytes {
            return None;
        }
        for value in &row.values {
            total = add_value(value, total)?;
        }
    }
    (total <= max_bytes).then_some(total)
}

fn add_column_schema(schema: &ProtoColumnSchema, mut total: u64) -> Option<u64> {
    total = total.checked_add(u64::try_from(schema.column_name.capacity()).ok()?)?;
    if let Some(extension) = &schema.datatype_extension {
        total = add_extension_contents(extension, total)?;
    }
    // The materialized request retains the caller's options, including any
    // opaque backing storage even after all entries have been removed.
    if schema.options.is_some() {
        return None;
    }
    Some(total)
}

fn add_extension_contents(extension: &ColumnDataTypeExtension, mut total: u64) -> Option<u64> {
    let Some(type_ext) = &extension.type_ext else {
        return Some(total);
    };
    match type_ext {
        TypeExt::DecimalType(_) | TypeExt::JsonType(_) | TypeExt::VectorType(_) => {}
        TypeExt::ListType(inner) => {
            total = total.checked_add(u64::try_from(size_of_val(inner.as_ref())).ok()?)?;
            if let Some(child) = &inner.datatype_extension {
                total =
                    total.checked_add(u64::try_from(size_of::<ColumnDataTypeExtension>()).ok()?)?;
                total = add_extension_contents(child, total)?;
            }
        }
        TypeExt::StructType(inner) => {
            total = total.checked_add(vec_capacity_bytes::<api::v1::StructField>(
                inner.fields.capacity(),
            )?)?;
            for field in &inner.fields {
                total = total.checked_add(u64::try_from(field.name.capacity()).ok()?)?;
                if let Some(extension) = &field.datatype_extension {
                    total = add_extension_contents(extension, total)?;
                }
            }
        }
        TypeExt::JsonNativeType(inner) => {
            total = total.checked_add(u64::try_from(size_of_val(inner.as_ref())).ok()?)?;
            if let Some(child) = &inner.datatype_extension {
                total =
                    total.checked_add(u64::try_from(size_of::<ColumnDataTypeExtension>()).ok()?)?;
                total = add_extension_contents(child, total)?;
            }
        }
        TypeExt::DictionaryType(inner) => {
            total = total.checked_add(u64::try_from(size_of_val(inner.as_ref())).ok()?)?;
            if let Some(child) = &inner.key_datatype_extension {
                total =
                    total.checked_add(u64::try_from(size_of::<ColumnDataTypeExtension>()).ok()?)?;
                total = add_extension_contents(child, total)?;
            }
            if let Some(child) = &inner.value_datatype_extension {
                total =
                    total.checked_add(u64::try_from(size_of::<ColumnDataTypeExtension>()).ok()?)?;
                total = add_extension_contents(child, total)?;
            }
        }
    }
    Some(total)
}

fn add_value(value: &Value, mut total: u64) -> Option<u64> {
    let Some(data) = &value.value_data else {
        return Some(total);
    };
    match data {
        ValueData::BinaryValue(bytes) => {
            total = total.checked_add(u64::try_from(bytes.capacity()).ok()?)?;
        }
        ValueData::StringValue(string) => {
            total = total.checked_add(u64::try_from(string.capacity()).ok()?)?;
        }
        ValueData::ListValue(list) => {
            total = total.checked_add(vec_capacity_bytes::<Value>(list.items.capacity())?)?;
            for item in &list.items {
                total = add_value(item, total)?;
            }
        }
        ValueData::StructValue(value) => {
            total = total.checked_add(vec_capacity_bytes::<Value>(value.items.capacity())?)?;
            for item in &value.items {
                total = add_value(item, total)?;
            }
        }
        ValueData::JsonValue(json) => {
            total = add_json_value(json, total)?;
        }
        _ => {}
    }
    Some(total)
}

fn add_json_value(json: &JsonValue, mut total: u64) -> Option<u64> {
    let Some(value) = &json.value else {
        return Some(total);
    };
    match value {
        ProtoJsonValue::Str(string) => {
            total = total.checked_add(u64::try_from(string.capacity()).ok()?)?;
        }
        ProtoJsonValue::Variant(bytes) => {
            total = total.checked_add(u64::try_from(bytes.capacity()).ok()?)?;
        }
        ProtoJsonValue::Array(array) => {
            total = total.checked_add(vec_capacity_bytes::<JsonValue>(array.items.capacity())?)?;
            for item in &array.items {
                total = add_json_value(item, total)?;
            }
        }
        ProtoJsonValue::Object(object) => {
            total = total.checked_add(vec_capacity_bytes::<api::v1::json_object::Entry>(
                object.entries.capacity(),
            )?)?;
            for entry in &object.entries {
                total = total.checked_add(u64::try_from(entry.key.capacity()).ok()?)?;
                if let Some(value) = &entry.value {
                    total = add_json_value(value, total)?;
                }
            }
        }
        ProtoJsonValue::Boolean(_)
        | ProtoJsonValue::Int(_)
        | ProtoJsonValue::Uint(_)
        | ProtoJsonValue::Float(_) => {}
    }
    Some(total)
}

#[cfg(test)]
mod tests;
