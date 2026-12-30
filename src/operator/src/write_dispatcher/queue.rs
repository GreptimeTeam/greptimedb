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
use std::mem::size_of;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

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
use datatypes::data_type::ConcreteDataType;
use datatypes::schema::ColumnDefaultConstraint;
use datatypes::value::Value as DatatypesValue;
use partition::manager::PartitionRuleManager;
use session::write_progress::WriteProgress;
use snafu::ResultExt;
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
    info: TableInfoRef,
    route_version: u64,
    metadata_bytes: u64,
    regions: HashMap<RegionId, RegionExpectation>,
}

struct QueueCallSnapshot {
    tables: HashMap<TableId, TablePlanSnapshot>,
    attempt_count: usize,
}

impl WriteDispatcher {
    /// Selects one retry owner for this insert batch before any Region write RPC.
    pub(crate) async fn prepare_write_call(
        &self,
        requests: Vec<(RegionRequest, EntryNotifications)>,
        planning: Option<&AHashMap<TableId, TableInfoRef>>,
        progress: Option<Arc<WriteProgress>>,
    ) -> error::Result<PreparedWriteCall> {
        let (Some(runtime), Some(planning)) = (self.queue.as_ref(), planning) else {
            return self.prepare_legacy_write_call(requests).await;
        };
        if requests.is_empty()
            || progress
                .as_deref()
                .is_some_and(WriteProgress::has_opaque_attachments)
            || requests
                .iter()
                .any(|(_, notifications)| !notifications.is_empty())
        {
            return self.prepare_legacy_write_call(requests).await;
        }

        let Some(snapshot) =
            eligible_snapshot(&self.partition_manager, &requests, planning).await?
        else {
            return self.prepare_legacy_write_call(requests).await;
        };

        if !records_fit(&requests, &snapshot, progress.as_deref(), runtime.max_bytes) {
            return self.prepare_legacy_write_call(requests).await;
        }

        // No fallback is possible after capture takes the materialized inserts.
        // Routing uses hash maps. Stable sorting preserves the order of repeated
        // requests to one Region without moving rows between requests.
        let mut ordered = Vec::with_capacity(requests.len());
        let mut expected = Vec::with_capacity(snapshot.attempt_count);
        for (mut request, _) in requests {
            let Some(Body::Inserts(inserts)) = &mut request.body else {
                return Err(inconsistent_metadata("expected an insert envelope"));
            };
            inserts.requests.sort_by_key(|insert| insert.region_id);
            let mut slots = HashMap::new();
            for insert in &inserts.requests {
                let id = RegionId::from_u64(insert.region_id);
                let region = &snapshot.tables[&id.table_id()].regions[&id];
                let slot = slots.entry(&region.leader_peer).or_insert(0usize);
                expected.push((id, *slot, insert.rows.as_ref().map_or(0, |r| r.rows.len())));
                *slot += 1;
            }
            ordered.push(request);
        }

        #[cfg(test)]
        if let Some(barrier) = &runtime.preparation_barrier {
            barrier.wait().await;
            barrier.wait().await;
        }
        let tracked = progress.is_some();
        let prepared = self
            .prepare_first_round(ordered, progress)
            .await
            .context(RequestRegionSnafu)?;
        snapshot.validate(&prepared, &expected, tracked)?;
        // Peer resolution exposes the leader but not the route version.
        // A partition change can keep the same leader.
        for (&id, table) in &snapshot.tables {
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
    fn validate(
        &self,
        prepared: &PreparedFirstRound,
        expected: &[(RegionId, usize, usize)],
        tracked: bool,
    ) -> error::Result<()> {
        if prepared.attempts().len() != expected.len() {
            return Err(inconsistent_metadata("prepared attempt count changed"));
        }
        for (index, (attempt, &(id, slot, rows))) in
            prepared.attempts().iter().zip(expected).enumerate()
        {
            let entry = &attempt.entry;
            let table = &self.tables[&id.table_id()];
            let region = &table.regions[&id];
            if entry.ordinal as usize != index
                || entry.region_id != id
                || entry.peer_batch_slot as usize != slot
                || entry.peer.id != region.leader_peer.id
                || entry.peer.addr != region.leader_peer.addr
                || entry.attribution.is_tracked() != tracked
                || entry
                    .attribution
                    .try_row_count()
                    .context(RequestRegionSnafu)?
                    != rows
                || attempt.request.region_id != id.as_u64()
                || attempt.request.partition_expr_version.map(|v| v.value)
                    != Some(region.partition_expr_version)
            {
                return Err(inconsistent_metadata(format!(
                    "prepared attempt {index} does not match region {id} at table version {} and route version {}",
                    table.info.ident.version, table.route_version
                )));
            }
        }
        Ok(())
    }
}

async fn eligible_snapshot(
    partition_manager: &PartitionRuleManager,
    requests: &[(RegionRequest, EntryNotifications)],
    planning: &AHashMap<TableId, TableInfoRef>,
) -> error::Result<Option<QueueCallSnapshot>> {
    let mut region_requests = HashMap::<TableId, HashMap<RegionId, u64>>::new();
    let mut attempt_count = 0usize;
    for (request, _) in requests {
        let Some(Body::Inserts(inserts)) = &request.body else {
            return Ok(None);
        };
        if inserts.requests.is_empty() {
            return Ok(None);
        }
        for insert in &inserts.requests {
            let region_id = RegionId::from_u64(insert.region_id);
            let table_id = region_id.table_id();
            let Some(info) = planning.get(&table_id) else {
                return Err(inconsistent_metadata(format!(
                    "missing planning metadata for table {table_id}"
                )));
            };
            if info.ident.table_id != table_id {
                return Ok(None);
            }
            let Some(version) = insert
                .partition_expr_version
                .as_ref()
                .map(|version| version.value)
            else {
                return Ok(None);
            };
            if let Some(existing) = region_requests
                .entry(table_id)
                .or_default()
                .insert(region_id, version)
                && existing != version
            {
                return Ok(None);
            }
            attempt_count = attempt_count
                .checked_add(1)
                .ok_or_else(|| inconsistent_metadata("attempt count overflow"))?;
        }
    }
    if attempt_count == 0 {
        return Ok(None);
    }

    let mut tables = HashMap::with_capacity(region_requests.len());
    for (table_id, regions) in region_requests {
        let Some(info) = planning.get(&table_id).cloned() else {
            return Err(inconsistent_metadata(format!(
                "missing planning metadata for table {table_id}"
            )));
        };
        if !eligible_table(&info) || !eligible_schema(&info) {
            return Ok(None);
        }
        let Some(metadata_bytes) = table_metadata_bytes(&info) else {
            return Ok(None);
        };
        let Ok((physical_id, route)) = partition_manager
            .find_physical_table_route_with_id(table_id)
            .await
        else {
            return Ok(None);
        };
        let Ok(partition_info) = partition_manager
            .find_physical_partition_info(table_id)
            .await
        else {
            return Ok(None);
        };
        if physical_id != table_id || partition_info.route_version != route.version() {
            return Ok(None);
        }
        let mut expectations = HashMap::with_capacity(regions.len());
        for (region_id, version) in regions {
            let number = region_id.region_number();
            let Some(partition) = partition_info
                .partitions
                .iter()
                .find(|partition| partition.id.region_number() == number)
            else {
                return Ok(None);
            };
            if partition.id.table_id() != physical_id
                || partition.partition_expr.is_none()
                || partition.partition_expr_version != Some(version)
            {
                return Ok(None);
            }
            let Some(route_region) = route
                .region_routes
                .iter()
                .find(|route_region| route_region.region.id.region_number() == number)
            else {
                return Ok(None);
            };
            if route_region.region.id.table_id() != physical_id {
                return Ok(None);
            }
            let Some(leader_peer) = route_region.leader_peer.clone() else {
                return Ok(None);
            };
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
                info,
                route_version: route.version(),
                metadata_bytes,
                regions: expectations,
            },
        );
    }
    Ok(Some(QueueCallSnapshot {
        tables,
        attempt_count,
    }))
}

fn eligible_table(info: &TableInfoRef) -> bool {
    if info.table_type != TableType::Base
        || info.is_physical_table()
        || info.is_ttl_instant_table()
        || info.has_sparse_primary_key_option()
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
    for key in [
        PRIMARY_KEY_ENCODING,
        MEMTABLE_PARTITION_TREE_PRIMARY_KEY_ENCODING,
    ] {
        if extra
            .get(key)
            .is_some_and(|encoding| !encoding.eq_ignore_ascii_case("dense"))
        {
            return false;
        }
    }
    true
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
    columns.iter().all(|column| {
        eligible_column_type(&column.data_type)
            && matches!(
                column.default_constraint(),
                None | Some(ColumnDefaultConstraint::Value(DatatypesValue::Null))
            )
    })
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

// RecordCharge covers owned buffers. Admission adds fixed inline/handle costs separately.
fn table_metadata_bytes(info: &TableInfoRef) -> Option<u64> {
    let columns = info.meta.schema.column_schemas();
    let mut bytes = columns
        .len()
        .checked_mul(size_of::<ColumnCompatibility>())?
        .checked_add(info.meta.engine.capacity())?;
    for column in columns {
        bytes = bytes
            .checked_add(column.name.capacity())?
            .checked_add(string_map_bytes(column.metadata())?)?;
    }
    bytes.try_into().ok()
}

// A bounded accounting policy for small metadata maps, not a bucket layout
// calculation. Charge a full page for every 16 slots (including spare slots)
// and count owned string buffers separately. Larger maps stay on legacy.
fn map_bytes(capacity: usize) -> Option<usize> {
    (capacity <= 64).then(|| capacity.div_ceil(16) * 4096)
}

fn string_map_bytes(map: &HashMap<String, String>) -> Option<usize> {
    map.iter()
        .try_fold(map_bytes(map.capacity())?, |total, (k, v)| {
            total.checked_add(k.capacity())?.checked_add(v.capacity())
        })
}

// The original envelope is still needed unchanged if a sibling fails preflight.
// Capture adds accept_partial_result even when there was no header or context.
fn header_bytes(header: Option<&RegionRequestHeader>) -> Option<u64> {
    let mut total = 0usize;
    if let Some(header) = header {
        total = header
            .dbname
            .capacity()
            .checked_add(string_map_bytes(&header.tracing_context)?)?;
        // Direct inserts create a fresh header with no query context. Do not
        // guess the cost of extending/replacing an arbitrary context's maps.
        if header.query_context.is_some() {
            return None;
        }
    }
    let mut partial = RegionRequestHeader::default();
    api::region::set_accept_partial_result(&mut partial);
    let extensions = &partial.query_context.as_ref()?.extensions;
    total
        .checked_add(string_map_bytes(extensions)?)?
        .try_into()
        .ok()
}

fn retained_bytes(
    insert: &RegionInsertRequest,
    header: u64,
    snapshot: &QueueCallSnapshot,
    progress: Option<&WriteProgress>,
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
        .checked_add(table.metadata_bytes)?
        .checked_add(REQUEST_HANDLE_ALLOWANCE)?
        .checked_add(RECORD_STATE_ALLOWANCE)?
        .checked_add(COMPLETION_STATE_ALLOWANCE)?;
    if let Some(progress) = progress {
        if progress.has_opaque_attachments() {
            return None;
        }
        // Each record must fit alone, including one shared allocation and
        // both the record and retained-request guard vector buffers.
        bytes = bytes
            .checked_add(shared_progress_bytes()?)?
            .checked_add(u64::try_from(2 * size_of::<SharedCharge>()).ok()?)?;
    }
    add_rows(insert.rows.as_ref()?, bytes)
}

fn records_fit(
    requests: &[(RegionRequest, EntryNotifications)],
    snapshot: &QueueCallSnapshot,
    progress: Option<&WriteProgress>,
    max_bytes: u64,
) -> bool {
    requests.iter().all(|(request, _)| {
        let (Some(Body::Inserts(inserts)), Some(header)) =
            (&request.body, header_bytes(request.header.as_ref()))
        else {
            return false;
        };
        inserts.requests.iter().all(|insert| {
            retained_bytes(insert, header, snapshot, progress)
                .is_some_and(|bytes| bytes <= max_bytes)
        })
    })
}

fn add(left: u64, right: u64) -> Option<u64> {
    left.checked_add(right)
}

fn add_rows(rows: &Rows, mut total: u64) -> Option<u64> {
    total = add(
        total,
        u64::try_from(
            rows.schema
                .capacity()
                .checked_mul(size_of::<ProtoColumnSchema>())?,
        )
        .ok()?,
    )?;
    for schema in &rows.schema {
        total = add_column_schema(schema, total)?;
    }
    total = add(
        total,
        u64::try_from(rows.rows.capacity().checked_mul(size_of::<Row>())?).ok()?,
    )?;
    for row in &rows.rows {
        total = add(
            total,
            u64::try_from(row.values.capacity().checked_mul(size_of::<Value>())?).ok()?,
        )?;
        for value in &row.values {
            total = add_value(value, total)?;
        }
    }
    Some(total)
}

fn add_column_schema(schema: &ProtoColumnSchema, mut total: u64) -> Option<u64> {
    total = add(total, u64::try_from(schema.column_name.capacity()).ok()?)?;
    if let Some(extension) = &schema.datatype_extension {
        total = add_extension_contents(extension, total)?;
    }
    if let Some(options) = &schema.options {
        total = add(
            total,
            u64::try_from(string_map_bytes(&options.options)?).ok()?,
        )?;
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
            total = add(total, u64::try_from(size_of_val(inner.as_ref())).ok()?)?;
            if let Some(child) = &inner.datatype_extension {
                total = add(
                    total,
                    u64::try_from(size_of::<ColumnDataTypeExtension>()).ok()?,
                )?;
                total = add_extension_contents(child, total)?;
            }
        }
        TypeExt::StructType(inner) => {
            total = add(
                total,
                u64::try_from(
                    inner
                        .fields
                        .capacity()
                        .checked_mul(size_of::<api::v1::StructField>())?,
                )
                .ok()?,
            )?;
            for field in &inner.fields {
                total = add(total, u64::try_from(field.name.capacity()).ok()?)?;
                if let Some(extension) = &field.datatype_extension {
                    total = add_extension_contents(extension, total)?;
                }
            }
        }
        TypeExt::JsonNativeType(inner) => {
            total = add(total, u64::try_from(size_of_val(inner.as_ref())).ok()?)?;
            if let Some(child) = &inner.datatype_extension {
                total = add(
                    total,
                    u64::try_from(size_of::<ColumnDataTypeExtension>()).ok()?,
                )?;
                total = add_extension_contents(child, total)?;
            }
        }
        TypeExt::DictionaryType(inner) => {
            total = add(total, u64::try_from(size_of_val(inner.as_ref())).ok()?)?;
            if let Some(child) = &inner.key_datatype_extension {
                total = add(
                    total,
                    u64::try_from(size_of::<ColumnDataTypeExtension>()).ok()?,
                )?;
                total = add_extension_contents(child, total)?;
            }
            if let Some(child) = &inner.value_datatype_extension {
                total = add(
                    total,
                    u64::try_from(size_of::<ColumnDataTypeExtension>()).ok()?,
                )?;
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
            total = add(total, u64::try_from(bytes.capacity()).ok()?)?;
        }
        ValueData::StringValue(string) => {
            total = add(total, u64::try_from(string.capacity()).ok()?)?;
        }
        ValueData::ListValue(list) => {
            total = add(
                total,
                u64::try_from(list.items.capacity().checked_mul(size_of::<Value>())?).ok()?,
            )?;
            for item in &list.items {
                total = add_value(item, total)?;
            }
        }
        ValueData::StructValue(value) => {
            total = add(
                total,
                u64::try_from(value.items.capacity().checked_mul(size_of::<Value>())?).ok()?,
            )?;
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
            total = add(total, u64::try_from(string.capacity()).ok()?)?;
        }
        ProtoJsonValue::Variant(bytes) => {
            total = add(total, u64::try_from(bytes.capacity()).ok()?)?;
        }
        ProtoJsonValue::Array(array) => {
            total = add(
                total,
                u64::try_from(array.items.capacity().checked_mul(size_of::<JsonValue>())?).ok()?,
            )?;
            for item in &array.items {
                total = add_json_value(item, total)?;
            }
        }
        ProtoJsonValue::Object(object) => {
            total = add(
                total,
                u64::try_from(
                    object
                        .entries
                        .capacity()
                        .checked_mul(size_of::<api::v1::json_object::Entry>())?,
                )
                .ok()?,
            )?;
            for entry in &object.entries {
                total = add(total, u64::try_from(entry.key.capacity()).ok()?)?;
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
