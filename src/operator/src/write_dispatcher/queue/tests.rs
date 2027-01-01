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

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use ahash::HashMap as AHashMap;
use api::v1::region::{
    InsertRequest, InsertRequests, RegionRequest, RegionRequestHeader, region_request::Body,
};
use api::v1::value::ValueData;
use api::v1::{
    ColumnDataType, ColumnSchema as ProtoColumnSchema, PartitionExprVersion, Row, Rows, Value,
};
use catalog::CatalogManagerRef;
use catalog::information_schema::NoopInformationExtension;
use catalog::kvbackend::KvBackendCatalogManagerBuilder;
use common_catalog::consts::{MITO_ENGINE, MITO2_ENGINE};
use common_error::ext::{BoxedError, ErrorExt, RetryHint, SubmissionDisposition};
use common_error::status_code::StatusCode;
use common_meta::cache::{
    LayeredCacheRegistry, LayeredCacheRegistryBuilder, TableRoute, TableRouteCache,
    TableRouteCacheRef,
};
use common_meta::cache_invalidator::CacheInvalidator;
use common_meta::error::{Error, Result as MetaResult, UnexpectedSnafu};
use common_meta::instruction::CacheIdent;
use common_meta::key::TableMetadataManager;
use common_meta::key::table_route::TableRouteManager;
use common_meta::kv_backend::KvBackendRef;
use common_meta::kv_backend::memory::MemoryKvBackend;
use common_meta::node_manager::{
    Datanode, DatanodeManager, DatanodeRef, FlownodeManager, FlownodeRef,
};
use common_meta::peer::Peer;
use common_meta::rpc::router::{Region, RegionRoute};
use common_query::request::QueryRequest;
use common_recordbatch::SendableRecordBatchStream;
use common_telemetry::tracing_context::TracingContext;
use datatypes::data_type::ConcreteDataType;
use datatypes::schema::{ColumnDefaultConstraint, ColumnSchema, Schema, SchemaBuilder};
use datatypes::value::Value as DatatypesValue;
use moka::future::Cache;
use partition::cache::{PartitionInfoCache, PartitionInfoCacheRef};
use partition::expr::{Operand, PartitionExpr, RestrictedOp};
use partition::manager::{PartitionRuleManager, PartitionRuleManagerRef};
use session::write_progress::WriteProgress;
use store_api::metric_engine_consts::{
    MEMTABLE_PARTITION_TREE_PRIMARY_KEY_ENCODING, PRIMARY_KEY_ENCODING,
};
use store_api::mito_engine_options::MEMTABLE_TYPE;
use store_api::storage::{RegionId, TableId};
use table::metadata::{TableInfo, TableInfoBuilder, TableInfoRef, TableMetaBuilder};
use table::requests::TableOptions;

use crate::error;
use crate::insert::InstantAndNormalInsertRequests;
use crate::region_req_factory::RegionRequestFactory;
use crate::req_convert::insert::{RowToRegion, fill_reqs_with_impure_default};
use crate::write_dispatcher::queue::{
    INITIAL_MAP_BYTES, PreparedWriteCall, WriteQueueRuntime, add_column_schema,
    all_records_fit_individually, compatibility_metadata, eligible_snapshot, header_bytes,
    retained_bytes, table_metadata_bytes, use_linear_lookup, validation_order, vec_capacity_bytes,
};
use crate::write_dispatcher::{EntryNotifications, WriteDispatcher, WriteRetryOptions};

const TABLE_1: TableId = 1;
const TABLE_2: TableId = 2;
const ROW_COLUMN: &str = "a";

struct TableSpec {
    table_id: TableId,
    engine: &'static str,
    table_version: u64,
    /// `(region_number, leader_peer_id)` pairs.
    regions: Vec<(u32, u32)>,
}

struct TestEnv {
    backend: KvBackendRef,
    partition_manager: PartitionRuleManagerRef,
    catalog_manager: CatalogManagerRef,
    registry: Arc<LayeredCacheRegistry>,
    table_infos: AHashMap<TableId, TableInfoRef>,
    partition_versions: HashMap<RegionId, u64>,
}

fn peer(id: u32) -> Peer {
    Peer::new(id as u64, format!("peer-{id}"))
}

fn table_info(spec: &TableSpec) -> TableInfo {
    let columns = vec![
        ColumnSchema::new(ROW_COLUMN, ConcreteDataType::int32_datatype(), false),
        ColumnSchema::new(
            "ts",
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
        )
        .with_time_index(true),
        ColumnSchema::new("b", ConcreteDataType::float64_datatype(), true),
    ];
    let schema = SchemaBuilder::try_from(columns)
        .unwrap()
        .version(123)
        .build()
        .unwrap();
    let meta = TableMetaBuilder::empty()
        .schema(Arc::new(schema))
        .primary_key_indices(vec![0])
        .partition_key_indices(vec![0])
        .column_ids(vec![1, 2, 3])
        .next_column_id(4)
        .engine(spec.engine)
        .build()
        .unwrap();
    TableInfoBuilder::default()
        .table_id(spec.table_id)
        .table_version(spec.table_version)
        .name(format!("table_{}", spec.table_id))
        .meta(meta)
        .build()
        .unwrap()
}

fn region_routes(spec: &TableSpec) -> Vec<RegionRoute> {
    spec.regions
        .iter()
        .enumerate()
        .map(|(index, (region_number, peer_id))| {
            let bound = |op, value| {
                PartitionExpr::new(
                    Operand::Column(ROW_COLUMN.to_string()),
                    op,
                    Operand::Value(datatypes::value::Value::Int32(value)),
                )
            };
            let lower = index as i32 * 10;
            let partition_expr = if index == 0 {
                bound(RestrictedOp::Lt, 10)
            } else if index + 1 == spec.regions.len() {
                bound(RestrictedOp::GtEq, lower)
            } else {
                bound(RestrictedOp::GtEq, lower).and(bound(RestrictedOp::Lt, lower + 10))
            }
            .as_json_str()
            .unwrap();
            RegionRoute {
                region: Region {
                    id: RegionId::new(spec.table_id, *region_number),
                    name: format!("r{region_number}"),
                    attrs: BTreeMap::new(),
                    partition_expr,
                },
                leader_peer: Some(peer(*peer_id)),
                follower_peers: vec![],
                leader_state: None,
                leader_down_since: None,
                write_route_policy: None,
                ownership: None,
            }
        })
        .collect()
}

fn create_caches(
    backend: KvBackendRef,
) -> (
    PartitionRuleManagerRef,
    CatalogManagerRef,
    Arc<LayeredCacheRegistry>,
) {
    let registry = Arc::new(
        cache::with_default_composite_cache_registry(
            LayeredCacheRegistryBuilder::default()
                .add_cache_registry(cache::build_fundamental_cache_registry(backend.clone())),
        )
        .unwrap()
        .build(),
    );
    let partition_manager = Arc::new(PartitionRuleManager::new(
        backend.clone(),
        registry.get::<TableRouteCacheRef>().unwrap(),
        registry.get::<PartitionInfoCacheRef>().unwrap(),
    ));
    let catalog_manager = KvBackendCatalogManagerBuilder::new(
        Arc::new(NoopInformationExtension),
        backend,
        registry.clone(),
    )
    .build();
    (partition_manager, catalog_manager, registry)
}

async fn create_env(specs: Vec<TableSpec>) -> TestEnv {
    let backend: KvBackendRef = Arc::new(MemoryKvBackend::new());
    let metadata_manager = TableMetadataManager::new(backend.clone());
    let mut table_infos = AHashMap::default();
    for spec in &specs {
        let info = table_info(spec);
        table_infos.insert(spec.table_id, Arc::new(info.clone()));
        metadata_manager
            .create_table_metadata(
                info,
                common_meta::key::table_route::TableRouteValue::physical(region_routes(spec)),
                Default::default(),
            )
            .await
            .unwrap();
    }

    let (partition_manager, catalog_manager, registry) = create_caches(backend.clone());
    let mut partition_versions = HashMap::new();
    for spec in &specs {
        let partition_info = partition_manager
            .find_physical_partition_info(spec.table_id)
            .await
            .unwrap();
        for partition in &partition_info.partitions {
            partition_versions.insert(partition.id, partition.partition_expr_version.unwrap());
        }
    }

    TestEnv {
        backend,
        partition_manager,
        catalog_manager,
        registry,
        table_infos,
        partition_versions,
    }
}

impl TestEnv {
    fn dispatcher(
        &self,
        handler: RecordingHandler,
        runtime: &Arc<WriteQueueRuntime>,
        max_retries: usize,
    ) -> WriteDispatcher {
        let dispatcher = WriteDispatcher::new(Arc::new(handler), self.partition_manager.clone())
            .with_write_queue(runtime.clone());
        if max_retries == 0 {
            dispatcher
        } else {
            dispatcher.with_retry(
                WriteRetryOptions {
                    max_retries,
                    initial_backoff: Duration::from_millis(1),
                    max_backoff: Duration::from_millis(2),
                    ..Default::default()
                },
                self.catalog_manager.clone(),
                self.registry.clone(),
            )
        }
    }

    fn request(&self, entries: &[(TableId, u32, usize)]) -> RegionRequest {
        let requests = entries
            .iter()
            .map(|(table_id, region_number, rows)| {
                let region_id = RegionId::new(*table_id, *region_number);
                let version = self.partition_versions[&region_id];
                InsertRequest {
                    region_id: region_id.as_u64(),
                    partition_expr_version: Some(PartitionExprVersion { value: version }),
                    rows: Some(Rows {
                        schema: vec![ProtoColumnSchema {
                            column_name: ROW_COLUMN.to_string(),
                            datatype: ColumnDataType::Int32 as i32,
                            ..Default::default()
                        }],
                        rows: (0..*rows)
                            .map(|row| Row {
                                values: vec![Value {
                                    value_data: Some(ValueData::I32Value(
                                        (*region_number as i32) * 100 + row as i32,
                                    )),
                                }],
                            })
                            .collect(),
                    }),
                    ..Default::default()
                }
            })
            .collect();
        RegionRequest {
            header: None,
            body: Some(Body::Inserts(InsertRequests { requests })),
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Reply {
    Applied,
    Overreported,
    RetryablePartial,
    UnknownRetryable,
}

#[derive(Clone)]
struct RecordingHandler {
    replies: Arc<HashMap<u64, Reply>>,
    calls: Arc<AtomicUsize>,
}

impl RecordingHandler {
    fn new(replies: Vec<(RegionId, Reply)>) -> Self {
        Self {
            replies: Arc::new(
                replies
                    .into_iter()
                    .map(|(region, reply)| (region.as_u64(), reply))
                    .collect(),
            ),
            calls: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn call_count(&self) -> usize {
        self.calls.load(Ordering::Relaxed)
    }
}

#[async_trait::async_trait]
impl DatanodeManager for RecordingHandler {
    async fn datanode(&self, _: &Peer) -> DatanodeRef {
        Arc::new(self.clone())
    }
}

#[async_trait::async_trait]
impl FlownodeManager for RecordingHandler {
    async fn flownode(&self, _node: &Peer) -> FlownodeRef {
        unreachable!("queue tests do not use flownodes")
    }
}

fn retryable_error(region_id: u64) -> Error {
    Error::RetryLater {
        source: BoxedError::new(
            UnexpectedSnafu {
                err_msg: format!("failed region {region_id}"),
            }
            .build(),
        ),
        clean_poisons: false,
    }
}

#[async_trait::async_trait]
impl Datanode for RecordingHandler {
    async fn handle_request(
        &self,
        request: Arc<RegionRequest>,
    ) -> MetaResult<api::region::RegionResponse> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        let Some(Body::Inserts(inserts)) = &request.body else {
            panic!("expected insert request");
        };
        let replies = inserts
            .requests
            .iter()
            .map(|insert| {
                let region_id = RegionId::from_u64(insert.region_id);
                *self
                    .replies
                    .get(&region_id.as_u64())
                    .unwrap_or(&Reply::Applied)
            })
            .collect::<Vec<_>>();
        if let [Reply::UnknownRetryable] = replies.as_slice() {
            return Err(retryable_error(inserts.requests[0].region_id));
        }
        let mut failures = Vec::new();
        let mut affected_rows = 0usize;
        for (slot, (insert, reply)) in inserts.requests.iter().zip(replies).enumerate() {
            match reply {
                Reply::Applied => {
                    affected_rows += insert.rows.as_ref().map_or(0, |rows| rows.rows.len())
                }
                Reply::Overreported => {
                    affected_rows += insert.rows.as_ref().unwrap().rows.len() + 1
                }
                Reply::RetryablePartial => {
                    assert!(inserts.requests.len() > 1);
                    failures.push((slot, retryable_error(insert.region_id)));
                }
                Reply::UnknownRetryable => panic!("expected a single-entry RPC"),
            }
        }
        if failures.is_empty() {
            Ok(api::region::RegionResponse {
                affected_rows: affected_rows as _,
                extensions: Default::default(),
                metadata: Vec::new(),
                sketch: None,
            })
        } else {
            Err(Error::PartialRegion {
                response: Box::new(api::region::BatchRegionResponse {
                    affected_rows: affected_rows as _,
                    extensions: Default::default(),
                    failures,
                }),
            })
        }
    }

    async fn handle_query(&self, _: QueryRequest) -> MetaResult<SendableRecordBatchStream> {
        unreachable!()
    }
}

fn prepare_requests(request: RegionRequest) -> Vec<(RegionRequest, EntryNotifications)> {
    vec![(request, Vec::new())]
}

async fn two_regions(second_peer: u32) -> TestEnv {
    create_env(vec![TableSpec {
        table_id: TABLE_1,
        engine: MITO2_ENGINE,
        table_version: 5,
        regions: vec![(1, 1), (2, second_peer)],
    }])
    .await
}

#[test]
fn test_vec_capacity_bytes() {
    assert_eq!(vec_capacity_bytes::<u32>(0), Some(0));
    assert_eq!(vec_capacity_bytes::<u32>(3), Some(12));
    assert_eq!(vec_capacity_bytes::<u32>(usize::MAX), None);
}

fn grow<T>(items: &mut Vec<T>) -> usize {
    let old = items.capacity();
    items.reserve(128);
    assert!(items.capacity() > old);
    (items.capacity() - old) * size_of::<T>()
}

fn grow_string(text: &mut String) -> usize {
    let old = text.capacity();
    text.reserve(128);
    assert!(text.capacity() > old);
    text.capacity() - old
}

#[tokio::test]
async fn test_per_record_limit_precedes_owner_selection() {
    let env = two_regions(1).await;
    let handler = RecordingHandler::new(vec![]);
    let pair = prepare_requests(env.request(&[(TABLE_1, 2, 1), (TABLE_1, 1, 1)]));
    let Some(Body::Inserts(inserts)) = &pair[0].0.body else {
        unreachable!()
    };
    let inserts = &inserts.requests;
    let snapshot = eligible_snapshot(&env.partition_manager, inserts, &env.table_infos)
        .await
        .unwrap()
        .unwrap();
    let header = header_bytes(pair[0].0.header.as_ref()).unwrap();
    let limit = retained_bytes(&inserts[0], header, &snapshot, false, u64::MAX).unwrap();
    for (max, fits) in [(limit - 1, false), (limit, true), (limit + 1, true)] {
        assert_eq!(
            all_records_fit_individually(&inserts[..1], Some(header), &snapshot, false, max),
            fits
        );
    }
    assert!(all_records_fit_individually(
        inserts,
        Some(header),
        &snapshot,
        false,
        limit
    ));
    assert!(!all_records_fit_individually(
        inserts,
        Some(header),
        &snapshot,
        false,
        limit - 1
    ));
    assert!(!all_records_fit_individually(
        inserts,
        Some(header),
        &snapshot,
        true,
        limit
    ));

    // A larger allocation with unchanged contents must increase the charge.
    let mut spare = inserts[0].clone();
    let original_charge = retained_bytes(&spare, header, &snapshot, false, u64::MAX).unwrap();
    let name = &mut spare.rows.as_mut().unwrap().schema[0].column_name;
    let before = name.capacity();
    name.reserve(128);
    let extra = name.capacity() - before;
    assert_eq!(
        retained_bytes(&spare, header, &snapshot, false, u64::MAX),
        Some(original_charge + extra as u64)
    );
    // The last value can push the record over the limit after the last row check.
    let rows = spare.rows.as_mut().unwrap();
    rows.schema[0].datatype = ColumnDataType::String as i32;
    let payload = String::from("payload");
    let bytes = original_charge + extra as u64 + payload.capacity() as u64;
    rows.rows[0].values[0].value_data = Some(ValueData::StringValue(payload));
    assert_eq!(
        retained_bytes(&spare, header, &snapshot, false, bytes),
        Some(bytes)
    );
    assert_eq!(
        retained_bytes(&spare, header, &snapshot, false, bytes - 1),
        None
    );
    let runtime = Arc::new(WriteQueueRuntime::new(limit));
    let dispatcher = env.dispatcher(handler.clone(), &runtime, 0);
    // Each record fits exactly, even though their sum exceeds the limit.
    assert!(matches!(
        dispatcher
            .prepare_write_call(pair, Some(&env.table_infos), None)
            .await
            .unwrap(),
        PreparedWriteCall::Queue(_)
    ));
    runtime.close();
    // Only the second Region has spare capacity. Its logical payload is unchanged.
    let mut padded = env.request(&[(TABLE_1, 2, 1), (TABLE_1, 1, 1)]);
    let original = padded.clone();
    let Some(Body::Inserts(batch)) = &mut padded.body else {
        unreachable!()
    };
    let insert = &mut batch.requests[1];

    let estimate = |request: &InsertRequest| {
        retained_bytes(request, header, &snapshot, false, u64::MAX).unwrap()
    };
    let before = estimate(insert);
    let schema_bytes = grow(&mut insert.rows.as_mut().unwrap().schema);
    let after_schema = estimate(insert);
    assert_eq!(after_schema - before, schema_bytes as u64);

    let row_bytes = grow(&mut insert.rows.as_mut().unwrap().rows);
    let after_rows = estimate(insert);
    assert_eq!(after_rows - after_schema, row_bytes as u64);

    let value_bytes = grow(&mut insert.rows.as_mut().unwrap().rows[0].values);
    let after = estimate(insert);
    assert_eq!(after - after_rows, value_bytes as u64);
    let added = schema_bytes + row_bytes + value_bytes;
    assert_eq!(after - before, added as u64);
    assert!(after > limit);
    assert_eq!(padded, original);
    assert!(matches!(
        dispatcher
            .prepare_write_call(prepare_requests(padded), Some(&env.table_infos), None)
            .await
            .unwrap(),
        PreparedWriteCall::Legacy { .. }
    ));
    assert_eq!(handler.call_count(), 0);

    let mut mixed = env.request(&[(TABLE_1, 2, 10), (TABLE_1, 1, 1)]);
    mixed.header = Some(RegionRequestHeader::default());
    let Some(Body::Inserts(inserts)) = &mut mixed.body else {
        unreachable!()
    };
    inserts.requests[0].skip_wal = true;
    let rows = inserts.requests[0].rows.as_ref().unwrap().rows.as_ptr();
    let original = mixed.clone();
    let PreparedWriteCall::Legacy { writes } = dispatcher
        .prepare_write_call(prepare_requests(mixed), Some(&env.table_infos), None)
        .await
        .unwrap()
    else {
        panic!("oversized sibling must exclude the call")
    };
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0].1, original);
    let Some(Body::Inserts(inserts)) = &writes[0].1.body else {
        unreachable!()
    };
    assert_eq!(
        inserts.requests[0].rows.as_ref().unwrap().rows.as_ptr(),
        rows
    );
    assert_eq!(handler.call_count(), 0);
}

#[tokio::test]
async fn test_retained_binary_and_json_payload_capacities() {
    use api::v1::{JsonList, JsonObject, JsonValue, json_object::Entry, json_value::Value as Json};

    let mut env = two_regions(1).await;
    let info = Arc::make_mut(env.table_infos.get_mut(&TABLE_1).unwrap());
    let mut columns = info.meta.schema.column_schemas().to_vec();
    columns[2] = ColumnSchema::new("b", ConcreteDataType::binary_datatype(), true);
    columns.push(ColumnSchema::new(
        "j",
        ConcreteDataType::json_datatype(),
        true,
    ));
    info.meta.column_ids.push(4);
    info.meta.next_column_id = 5;
    info.meta.schema = Arc::new(Schema::new(columns));

    let mut request = env.request(&[(TABLE_1, 2, 1)]);
    let Some(Body::Inserts(inserts)) = &mut request.body else {
        unreachable!()
    };
    let rows = inserts.requests[0].rows.as_mut().unwrap();
    let mut json = api::v1::helper::field_column_schema("j", ColumnDataType::Json);
    json.datatype_extension =
        api::helper::ColumnDataTypeWrapper::try_from(ConcreteDataType::json_datatype())
            .unwrap()
            .into_parts()
            .1;
    rows.schema.extend([
        api::v1::helper::field_column_schema("b", ColumnDataType::Binary),
        json,
    ]);
    let wrap = |value| JsonValue { value: Some(value) };
    let snapshot = eligible_snapshot(&env.partition_manager, &inserts.requests, &env.table_infos)
        .await
        .unwrap()
        .unwrap();
    let insert = &mut inserts.requests[0];
    let estimate = |request: &InsertRequest| {
        retained_bytes(
            request,
            header_bytes(None).unwrap(),
            &snapshot,
            false,
            u64::MAX,
        )
        .unwrap()
    };
    let mut check = |binary: Vec<u8>, json: Json, extra: usize| {
        let values = &mut insert.rows.as_mut().unwrap().rows[0].values;
        values.truncate(1);
        values.push(ValueData::BinaryValue(binary).into());
        values.push(ValueData::JsonValue(wrap(json)).into());
        // Compact only the payload buffers, leaving the enclosing row allocations intact.
        let padded = estimate(insert);
        for value in &mut insert.rows.as_mut().unwrap().rows[0].values[1..] {
            *value = value.clone();
        }
        assert_eq!(padded - estimate(insert), extra as u64);
    };

    let mut binary = vec![1];
    let extra = grow(&mut binary);
    check(binary, Json::Int(1), extra);

    let array = |items| Json::Array(JsonList { items });
    let object = |entries| Json::Object(JsonObject { entries });
    let entry = |key, value| Entry {
        key,
        value: Some(wrap(value)),
    };

    let mut items = vec![wrap(Json::Int(1))];
    let extra = grow(&mut items);
    check(vec![], array(items), extra);

    let mut text = String::from("text");
    let extra = grow_string(&mut text);
    check(vec![], array(vec![wrap(Json::Str(text))]), extra);

    let mut entries = vec![entry("k".into(), Json::Int(1))];
    let extra = grow(&mut entries);
    check(vec![], object(entries), extra);

    let mut key = String::from("key");
    let extra = grow_string(&mut key);
    check(vec![], object(vec![entry(key, Json::Int(1))]), extra);

    let mut variant = vec![1];
    let extra = grow(&mut variant);
    check(
        vec![],
        object(vec![entry("k".into(), Json::Variant(variant))]),
        extra,
    );

    let handler = RecordingHandler::new(vec![]);
    let dispatcher = env.dispatcher(handler, &Arc::new(WriteQueueRuntime::new(1 << 20)), 0);
    assert!(matches!(
        dispatcher
            .prepare_write_call(prepare_requests(request), Some(&env.table_infos), None)
            .await
            .unwrap(),
        PreparedWriteCall::Queue(_)
    ));
}

#[test]
fn test_region_lookup_cost() {
    assert!(use_linear_lookup(2, 8, 8));
    assert!(use_linear_lookup(2, 1024, 1024));
    assert!(use_linear_lookup(63, 65, 65)); // 8190 comparisons
    assert!(!use_linear_lookup(64, 64, 64)); // 8192 comparisons
    assert!(!use_linear_lookup(63, 64, 1024));
    assert!(!use_linear_lookup(63, 1024, 64));
    assert!(use_linear_lookup(56, 8192, 8192));
    assert!(!use_linear_lookup(57, 8192, 8192));
    for count in [57, 63, 64, 1024] {
        assert!(!use_linear_lookup(count, 1024, 1024));
    }
}

#[tokio::test]
async fn test_preflight_matches_large_region_subset_by_id() {
    let env = create_env(vec![TableSpec {
        table_id: TABLE_1,
        engine: MITO_ENGINE,
        table_version: 1,
        regions: (1..=1024).map(|n| (n, n % 7 + 1)).collect(),
    }])
    .await;
    let entries = (1..=1024)
        .rev()
        .step_by(2)
        .chain((1..1024).step_by(2))
        .map(|n| (TABLE_1, n, 1))
        .collect::<Vec<_>>();
    let Some(Body::Inserts(mut inserts)) = env.request(&entries).body else {
        unreachable!()
    };
    // Vary the request count to exercise both strategies against the same table.
    for count in [2, 63, 64, 1024] {
        let requests = &mut inserts.requests[..count];
        let snapshot = eligible_snapshot(&env.partition_manager, requests, &env.table_infos)
            .await
            .unwrap()
            .unwrap();
        let regions = &snapshot.tables[&TABLE_1].regions;
        assert_eq!(regions.len(), count);
        for &(_, n, _) in &entries[..count] {
            let id = RegionId::new(TABLE_1, n);
            assert_eq!(regions[&id].leader_peer, peer(n % 7 + 1));
            assert_eq!(
                regions[&id].partition_expr_version,
                env.partition_versions[&id]
            );
        }
        let missing = RegionId::new(TABLE_1, 1025);
        let original = std::mem::replace(&mut requests[0].region_id, missing.as_u64());
        assert!(matches!(
            eligible_snapshot(&env.partition_manager, requests, &env.table_infos).await,
            Err(error::Error::Unexpected { violated, .. })
                if violated == format!("missing writable partition for region {missing}")
        ));
        requests[0].region_id = original;
    }
    // Both versions are valid for the table, but only for their own Regions.
    let (first, rest) = inserts.requests.split_first_mut().unwrap();
    assert_ne!(first.partition_expr_version, rest[0].partition_expr_version);
    std::mem::swap(
        &mut first.partition_expr_version,
        &mut rest[0].partition_expr_version,
    );
    assert!(matches!(
        eligible_snapshot(&env.partition_manager, &inserts.requests, &env.table_infos).await,
        Err(error::Error::Unexpected { .. })
    ));
}

#[tokio::test]
async fn test_queue_preparation_retains_original_rows() {
    let env = two_regions(1).await;
    let dispatcher = env.dispatcher(
        RecordingHandler::new(vec![]),
        &Arc::new(WriteQueueRuntime::new(u64::MAX)),
        0,
    );
    let pair = prepare_requests(env.request(&[(TABLE_1, 2, 1), (TABLE_1, 1, 1)]));
    let Some(Body::Inserts(inserts)) = &pair[0].0.body else {
        unreachable!()
    };
    let first_rows = inserts.requests[0].rows.as_ref().unwrap().rows.as_ptr();
    let PreparedWriteCall::Queue(prepared) = dispatcher
        .prepare_write_call(pair, Some(&env.table_infos), None)
        .await
        .unwrap()
    else {
        panic!("ordinary inserts must reach queue preparation")
    };
    assert_eq!(
        prepared.attempts()[1]
            .request
            .rows
            .as_ref()
            .unwrap()
            .rows
            .as_ptr(),
        first_rows
    );
}

#[tokio::test]
async fn test_unmeasurable_column_options_exclude_the_whole_call() {
    let env = two_regions(1).await;
    let handler = RecordingHandler::new(vec![]);
    let dispatcher = env.dispatcher(
        handler.clone(),
        &Arc::new(WriteQueueRuntime::new(u64::MAX)),
        0,
    );
    let mut options = HashMap::new();
    options.insert("fulltext".to_string(), r#"{"enable":true}"#.to_string());
    let mut reused = options.clone();
    reused.clear();
    reused.extend(options.clone());
    assert_eq!(options, reused);
    let mut cleared = options.clone();
    cleared.clear();

    for map in [
        options,
        reused,
        HashMap::new(),
        cleared,
        empty_map_with_retained_capacity(),
    ] {
        let mut request = env.request(&[(TABLE_1, 2, 1), (TABLE_1, 1, 1)]);
        let Some(Body::Inserts(inserts)) = &mut request.body else {
            unreachable!()
        };
        let rows = inserts.requests[1].rows.as_mut().unwrap();
        let column = &mut rows.schema[0];
        assert_eq!(
            add_column_schema(column, 0),
            Some(column.column_name.capacity() as u64)
        );
        column.options.get_or_insert_default().options = map;
        assert_eq!(add_column_schema(column, 0), None);
        let original = request.clone();
        let PreparedWriteCall::Legacy { writes } = dispatcher
            .prepare_write_call(prepare_requests(request), Some(&env.table_infos), None)
            .await
            .unwrap()
        else {
            panic!("one unmeasurable sibling must exclude both Regions")
        };
        assert_eq!(writes.len(), 1);
        assert_eq!(writes[0].1, original);
        assert_eq!(handler.call_count(), 0);
    }
}

fn empty_map_with_retained_capacity() -> HashMap<String, String> {
    let mut map = HashMap::with_capacity(32);
    map.insert("key".into(), "value".into());
    map.retain(|_, _| false);
    assert!(map.is_empty());
    assert!(map.capacity() > 0);
    map
}

#[test]
fn test_capture_extension_charge_without_a_header() {
    let mut header = RegionRequestHeader::default();
    let partial = header_bytes(None).unwrap();
    assert_eq!(header_bytes(Some(&header)), Some(partial));
    api::region::set_accept_partial_result(&mut header);
    let extensions = &header.query_context.as_ref().unwrap().extensions;
    assert_eq!(extensions.len(), 1);
    let (key, value) = extensions
        .get_key_value(api::region::ACCEPT_PARTIAL_RESULT)
        .unwrap();
    assert_eq!(value, "true");
    assert_eq!(
        partial,
        (INITIAL_MAP_BYTES + key.capacity() + value.capacity()) as u64
    );
    // A pre-existing context has no such construction guarantee.
    assert_eq!(header_bytes(Some(&header)), None);
}

#[test]
fn test_direct_insert_header_charges_w3c_context() {
    let trace = HashMap::from([
        (
            "traceparent".into(),
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".into(),
        ),
        ("tracestate".into(), "vendor=value".into()),
    ]);
    let header = RegionRequestHeader {
        tracing_context: TracingContext::from_w3c(&trace).to_w3c(),
        dbname: "public".into(),
        ..Default::default()
    };
    assert_eq!(header.tracing_context, trace);
    let buffers = header.dbname.capacity()
        + header
            .tracing_context
            .iter()
            .map(|(k, v)| k.capacity() + v.capacity())
            .sum::<usize>();
    assert_eq!(
        header_bytes(Some(&header)).unwrap() - header_bytes(None).unwrap(),
        (buffers + INITIAL_MAP_BYTES) as u64
    );
}

#[tokio::test]
async fn test_traceparent_only_input_remains_queue_eligible() {
    let trace = HashMap::from([(
        "traceparent".into(),
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".into(),
    )]);
    let header = RegionRequestHeader {
        tracing_context: TracingContext::from_w3c(&trace).to_w3c(),
        dbname: "public".into(),
        ..Default::default()
    };
    // The pinned propagator injects tracestate even when the input omits it.
    let fields = &header.tracing_context;
    assert_eq!(fields.len(), 2);
    assert_eq!(fields["traceparent"], trace["traceparent"]);
    assert_eq!(fields["tracestate"], "");
    assert_eq!(fields.capacity(), 3);
    let buffers = fields
        .iter()
        .map(|(k, v)| k.capacity() + v.capacity())
        .sum::<usize>();
    assert_eq!(
        header_bytes(Some(&header)),
        Some(
            header_bytes(None).unwrap()
                + (INITIAL_MAP_BYTES + buffers + header.dbname.capacity()) as u64
        )
    );

    let env = two_regions(1).await;
    let dispatcher = env.dispatcher(
        RecordingHandler::new(vec![]),
        &Arc::new(WriteQueueRuntime::new(u64::MAX)),
        0,
    );
    let mut request = env.request(&[(TABLE_1, 1, 1)]);
    request.header = Some(header);
    let prepared = dispatcher
        .prepare_write_call(prepare_requests(request), Some(&env.table_infos), None)
        .await
        .unwrap();
    assert!(matches!(prepared, PreparedWriteCall::Queue(_)));
}

#[tokio::test]
async fn test_unmeasurable_cost_keeps_legacy_progress() {
    let env = two_regions(1).await;
    let handler = RecordingHandler::new(vec![]);
    let runtime = Arc::new(WriteQueueRuntime::new(u64::MAX));
    let dispatcher = env.dispatcher(handler.clone(), &runtime, 0);
    runtime.close();
    let batch = || env.request(&[(TABLE_1, 2, 1), (TABLE_1, 1, 1)]);
    let mut unbounded = batch();
    unbounded
        .header
        .get_or_insert_default()
        .tracing_context
        .reserve(1000);
    for (request, progress) in [
        (unbounded, None),
        (
            batch(),
            Some(WriteProgress::with_reservation(0, Arc::new(()))),
        ),
        (
            batch(),
            Some(WriteProgress::default().with_observer(|_| {})),
        ),
    ] {
        let progress = progress.map(Arc::new);
        let prepared = dispatcher
            .prepare_write_call(
                prepare_requests(request),
                Some(&env.table_infos),
                progress.clone(),
            )
            .await
            .unwrap();
        assert!(matches!(prepared, PreparedWriteCall::Legacy { .. }));
        let result = dispatcher
            .execute_prepared_write_call(prepared, None, progress.clone())
            .await
            .unwrap();
        assert_eq!(result.affected_rows, 2);
        if let Some(progress) = progress {
            assert_eq!(progress.written(), 2);
            assert_eq!(Arc::strong_count(&progress), 1);
        }
    }
    assert_eq!(handler.call_count(), 3);
}

#[tokio::test]
async fn test_close_during_preparation_releases_progress_before_dispatch() {
    let mut env = two_regions(1).await;
    let handler = RecordingHandler::new(vec![]);
    let runtime = Arc::new(WriteQueueRuntime::new(1 << 20));
    let (_, route) = env
        .partition_manager
        .find_physical_table_route_with_id(TABLE_1)
        .await
        .unwrap();
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let gate = barrier.clone();
    let reads = AtomicUsize::new(0);
    // Bypass route caching so the snapshot, peer resolution and final version
    // check each load the route. The partition cache is already warm.
    let routes = TableRouteCache::new(
        "queue_close_during_route_check".into(),
        Cache::new(0),
        Arc::new(move |_| {
            let last = reads.fetch_add(1, Ordering::Relaxed) == 2;
            let gate = gate.clone();
            let route = route.clone();
            Box::pin(async move {
                if last {
                    gate.wait().await;
                    gate.wait().await;
                }
                Ok(Some(Arc::new(TableRoute::Physical(route))))
            })
        }),
        CacheIdent::table_id_key,
    );
    env.partition_manager = Arc::new(PartitionRuleManager::new(
        env.backend.clone(),
        Arc::new(routes),
        env.registry.get::<PartitionInfoCacheRef>().unwrap(),
    ));
    let dispatcher = env.dispatcher(handler.clone(), &runtime, 2);
    let progress = Arc::new(WriteProgress::default());
    let prepare = dispatcher.prepare_write_call(
        prepare_requests(env.request(&[(TABLE_1, 1, 1)])),
        Some(&env.table_infos),
        Some(progress.clone()),
    );
    tokio::pin!(prepare);
    tokio::select! {
        _ = &mut prepare => panic!("preparation finished before the final route check"),
        _ = barrier.wait() => {}
    }
    assert!(Arc::strong_count(&progress) > 1);
    runtime.close();
    let (result, _) = tokio::join!(prepare, barrier.wait());
    assert!(matches!(
        result,
        Err(error::Error::WriteQueueUnavailable { .. })
    ));
    assert_eq!(handler.call_count(), 0);
    assert_eq!(Arc::strong_count(&progress), 1);
}

#[tokio::test]
async fn test_routed_ordinals_and_first_error_are_independent_of_peer_grouping() {
    use api::v1::helper::tag_column_schema;
    use api::v1::{RowInsertRequest, RowInsertRequests};

    for second_peer in [1, 2] {
        let env = two_regions(second_peer).await;
        let table = &env.table_infos[&TABLE_1];
        let converter = RowToRegion::new(
            AHashMap::from_iter([(table.name.clone(), table.clone())]),
            Default::default(),
            &env.partition_manager,
        );
        let handler = RecordingHandler::new(vec![
            (RegionId::new(TABLE_1, 1), Reply::RetryablePartial),
            (RegionId::new(TABLE_1, 2), Reply::RetryablePartial),
        ]);
        let dispatcher = env.dispatcher(handler, &Arc::new(WriteQueueRuntime::new(1 << 20)), 2);
        for reverse in [false, true] {
            // Start with the higher Region, then split a row group over both.
            let inserts = [vec![20], vec![21, 1], vec![3]]
                .into_iter()
                .map(|values| RowInsertRequest {
                    table_name: table.name.clone(),
                    rows: Some(Rows {
                        schema: vec![tag_column_schema(ROW_COLUMN, ColumnDataType::Int32)],
                        rows: values
                            .into_iter()
                            .map(|value| Row {
                                values: vec![Value {
                                    value_data: Some(ValueData::I32Value(value)),
                                }],
                            })
                            .collect(),
                    }),
                })
                .collect();
            let mut routed = converter
                .convert(RowInsertRequests { inserts }, false)
                .await
                .unwrap();
            // Change only the relative order of the two fragments from the split group.
            if reverse {
                routed.normal_requests.requests.swap(1, 2);
            }
            let request = RegionRequestFactory::new(RegionRequestHeader {
                tracing_context: TracingContext::from_current_span().to_w3c(),
                dbname: "public".into(),
                ..Default::default()
            })
            .build_insert(routed.normal_requests);
            let PreparedWriteCall::Queue(prepared) = dispatcher
                .prepare_write_call(prepare_requests(request), Some(&env.table_infos), None)
                .await
                .unwrap()
            else {
                panic!("routed call must select queue");
            };
            let captured = dispatcher.execute_first_round(prepared).await;
            let entries = &captured.entries;
            assert_eq!(entries.len(), 4);
            for (i, (region, value)) in [(1, 1), (1, 3), (2, 20), (2, 21)].into_iter().enumerate() {
                let entry = &entries[i];
                assert_eq!(entry.ordinal, i as u32);
                assert_eq!(entry.region_id, RegionId::new(TABLE_1, region));
                assert_eq!(
                    entry.peer_batch_slot,
                    if second_peer == 1 {
                        i as u32
                    } else {
                        (i % 2) as u32
                    }
                );
                let retained = &entry.candidate.as_ref().unwrap().1;
                let header = retained.header.as_ref().unwrap();
                assert_eq!(header.dbname, "public");
                assert_eq!(
                    header.query_context.as_ref().unwrap().extensions
                        [api::region::ACCEPT_PARTIAL_RESULT],
                    "true"
                );
                let Some(Body::Inserts(inserts)) = &retained.body else {
                    panic!("expected retained insert")
                };
                let rows = inserts.requests[0].rows.as_ref().unwrap();
                assert_eq!(
                    rows.rows[0].values[0].value_data,
                    Some(ValueData::I32Value(value))
                );
            }
            assert!(Arc::ptr_eq(
                &captured.result.unwrap_err(),
                entries[0].error.as_ref().unwrap()
            ));
        }
    }
}

async fn two_tables() -> TestEnv {
    create_env(
        [TABLE_1, TABLE_2]
            .into_iter()
            .map(|table_id| TableSpec {
                table_id,
                engine: MITO2_ENGINE,
                table_version: 5,
                regions: vec![(1, 1)],
            })
            .collect(),
    )
    .await
}

#[test]
fn test_compatibility_metadata_does_not_retain_catalog_storage() {
    let mut column = ColumnSchema::new("a", ConcreteDataType::int32_datatype(), false);
    *column.mut_metadata() = empty_map_with_retained_capacity();
    let empty = compatibility_metadata(&column).unwrap();
    assert_eq!(empty, column.metadata());
    assert!(!std::ptr::eq(empty, column.metadata()));

    let mut ts = ColumnSchema::new(
        "ts",
        ConcreteDataType::timestamp_millisecond_datatype(),
        false,
    )
    .with_time_index(true);
    let original = ts.metadata().clone();
    ts.mut_metadata().reserve(1000);
    let planned = compatibility_metadata(&ts).unwrap();
    assert_eq!(planned, &original);
    assert!(planned.capacity() < ts.metadata().capacity());
}

#[tokio::test]
async fn test_opaque_column_metadata_excludes_both_tables() {
    let env = two_tables().await;
    let handler = RecordingHandler::new(vec![]);
    let dispatcher = env.dispatcher(
        handler.clone(),
        &Arc::new(WriteQueueRuntime::new(u64::MAX)),
        0,
    );
    let mut planning = env.table_infos.clone();
    let mut columns = planning[&TABLE_1].meta.schema.column_schemas().to_vec();
    columns[0].mut_metadata().insert("k".into(), "v".into());
    let info = planning.get_mut(&TABLE_1).unwrap();
    Arc::make_mut(info).meta.schema = Arc::new(Schema::new(columns));
    assert_eq!(table_metadata_bytes(info), None);
    let original = prepare_requests(env.request(&[(TABLE_2, 1, 2), (TABLE_1, 1, 1)]));
    let Some(Body::Inserts(inserts)) = &original[0].0.body else {
        unreachable!()
    };
    let snapshot = eligible_snapshot(&env.partition_manager, &inserts.requests, &planning)
        .await
        .unwrap()
        .unwrap();
    // Even the measurable prefix must be rejected when the call snapshot is incomplete.
    let first = &inserts.requests[..1];
    assert!(retained_bytes(&first[0], 0, &snapshot, false, u64::MAX).is_some());
    assert!(!all_records_fit_individually(
        first,
        Some(0),
        &snapshot,
        false,
        u64::MAX
    ));

    let PreparedWriteCall::Legacy { writes } = dispatcher
        .prepare_write_call(original.clone(), Some(&planning), None)
        .await
        .unwrap()
    else {
        panic!("unmeasurable table metadata must exclude both tables")
    };
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0].1, original[0].0);

    // An unmeasurable table must not mask a stale partition on its sibling.
    let mut stale = original;
    let Some(Body::Inserts(inserts)) = &mut stale[0].0.body else {
        unreachable!()
    };
    inserts.requests[0]
        .partition_expr_version
        .as_mut()
        .unwrap()
        .value ^= 1;
    assert!(matches!(
        dispatcher.prepare_write_call(stale, Some(&planning), None).await,
        Err(error::Error::Unexpected { violated, .. }) if violated.contains("partition changed")
    ));
    assert_eq!(handler.call_count(), 0);
}

#[tokio::test]
async fn test_full_region_order_and_peer_slots_across_tables() {
    let env = two_tables().await;
    let handler = RecordingHandler::new(vec![]);
    let dispatcher = WriteDispatcher::new(Arc::new(handler.clone()), env.partition_manager.clone());
    let batch = || prepare_requests(env.request(&[(TABLE_2, 1, 2), (TABLE_1, 1, 1)]));
    let legacy = dispatcher
        .prepare_write_call(batch(), Some(&env.table_infos), None)
        .await
        .unwrap();
    assert!(matches!(legacy, PreparedWriteCall::Legacy { .. }));
    let dispatcher = dispatcher.with_write_queue(Arc::new(WriteQueueRuntime::new(1 << 20)));
    let PreparedWriteCall::Queue(prepared) = dispatcher
        .prepare_write_call(batch(), Some(&env.table_infos), None)
        .await
        .unwrap()
    else {
        panic!("eligible call must use queue");
    };
    let slots = prepared
        .attempts()
        .iter()
        .map(|attempt| {
            (
                attempt.entry.ordinal,
                attempt.entry.region_id.table_id(),
                attempt.entry.peer_batch_slot,
                attempt.entry.attribution.try_row_count().unwrap(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(slots, [(0, TABLE_1, 0, 1), (1, TABLE_2, 1, 2)]);
    assert_eq!(handler.call_count(), 0);
}

#[tokio::test]
async fn test_effective_primary_key_encoding_selects_owner() {
    let mut env = two_regions(1).await;
    let dispatcher = env.dispatcher(
        RecordingHandler::new(vec![]),
        &Arc::new(WriteQueueRuntime::new(u64::MAX)),
        0,
    );
    for (encoding, legacy, eligible) in [
        (Some("dense"), "sparse", true),
        (None, "sparse", false),
        (Some("sparse"), "dense", false),
    ] {
        let info = Arc::make_mut(env.table_infos.get_mut(&TABLE_1).unwrap());
        info.meta.engine = MITO_ENGINE.into();
        let mut options = vec![
            (MEMTABLE_TYPE, "partition_tree"),
            (MEMTABLE_PARTITION_TREE_PRIMARY_KEY_ENCODING, legacy),
        ];
        if let Some(encoding) = encoding {
            options.push((PRIMARY_KEY_ENCODING, encoding));
        }
        info.meta.options = TableOptions::try_from_iter(options).unwrap();
        let prepared = dispatcher
            .prepare_write_call(
                prepare_requests(env.request(&[(TABLE_1, 1, 1), (TABLE_1, 2, 1)])),
                Some(&env.table_infos),
                None,
            )
            .await
            .unwrap();
        assert_eq!(matches!(prepared, PreparedWriteCall::Queue(_)), eligible);
    }
}

#[tokio::test]
async fn test_ineligible_table_or_schema_excludes_the_whole_call() {
    use datatypes::types::{StructType, json_type::JsonNativeType};
    use store_api::metric_engine_consts::PHYSICAL_TABLE_METADATA_KEY;
    use table::metadata::TableType;

    let env = two_tables().await;
    let handler = RecordingHandler::new(vec![]);
    let dispatcher = env.dispatcher(
        handler.clone(),
        &Arc::new(WriteQueueRuntime::new(1 << 20)),
        0,
    );
    let request = || prepare_requests(env.request(&[(TABLE_1, 1, 1), (TABLE_2, 1, 1)]));
    assert!(matches!(
        dispatcher
            .prepare_write_call(request(), Some(&env.table_infos), None)
            .await
            .unwrap(),
        PreparedWriteCall::Queue(_)
    ));

    let base = env.table_infos[&TABLE_2].as_ref();
    let mut view = base.clone();
    view.table_type = TableType::View;
    let mut metric = base.clone();
    metric
        .meta
        .options
        .extra_options
        .insert(PHYSICAL_TABLE_METADATA_KEY.into(), String::new());
    let mut duplicate = base.clone();
    duplicate.meta.column_ids[2] = duplicate.meta.column_ids[1];
    let mut excluded = vec![view, metric, duplicate];
    for ty in [
        ConcreteDataType::list_datatype(Arc::new(ConcreteDataType::int32_datatype())),
        ConcreteDataType::dictionary_datatype(
            ConcreteDataType::int32_datatype(),
            ConcreteDataType::string_datatype(),
        ),
        ConcreteDataType::struct_datatype(StructType::new(Arc::new(vec![]))),
        ConcreteDataType::json2(JsonNativeType::object()),
    ] {
        let mut info = base.clone();
        let mut columns = info.meta.schema.column_schemas().to_vec();
        columns[2] = ColumnSchema::new("b", ty, true);
        info.meta.schema = Arc::new(Schema::new(columns));
        excluded.push(info);
    }
    let mut planning = env.table_infos.clone();
    for info in excluded {
        planning.insert(TABLE_2, Arc::new(info));
        let PreparedWriteCall::Legacy { writes } = dispatcher
            .prepare_write_call(request(), Some(&planning), None)
            .await
            .unwrap()
        else {
            panic!(
                "second table should exclude the call: {:?}",
                planning[&TABLE_2]
            );
        };
        assert_eq!(writes.len(), 1);
        assert_eq!(writes[0].1, request()[0].0);
    }

    // A logical route can resolve a leader through its backing table.
    let mut logical = base.clone();
    logical.ident.table_id = 3;
    logical.name = "logical".into();
    TableMetadataManager::new(env.backend.clone())
        .create_table_metadata(
            logical.clone(),
            common_meta::key::table_route::TableRouteValue::logical(TABLE_2),
            Default::default(),
        )
        .await
        .unwrap();
    planning.insert(3, Arc::new(logical));
    let mut mixed = request();
    let Some(Body::Inserts(inserts)) = &mut mixed[0].0.body else {
        unreachable!()
    };
    inserts.requests[1].region_id = RegionId::new(3, 1).as_u64();
    assert!(matches!(
        dispatcher
            .prepare_write_call(mixed, Some(&planning), None)
            .await
            .unwrap(),
        PreparedWriteCall::Legacy { .. }
    ));
    assert_eq!(handler.call_count(), 0);
}

#[tokio::test]
async fn test_mixed_eligibility_selects_legacy_owner_for_whole_call() {
    let env = create_env(vec![
        TableSpec {
            table_id: TABLE_1,
            engine: MITO2_ENGINE,
            table_version: 5,
            regions: vec![(1, 1)],
        },
        TableSpec {
            table_id: TABLE_2,
            engine: "unsupported_engine",
            table_version: 5,
            regions: vec![(1, 2)],
        },
    ])
    .await;
    let handler = RecordingHandler::new(vec![]);
    let runtime = Arc::new(WriteQueueRuntime::new(1 << 20));
    let dispatcher = env.dispatcher(handler.clone(), &runtime, 2);

    let eligible_only = env.request(&[(TABLE_1, 1, 1)]);
    let prepared = dispatcher
        .prepare_write_call(
            prepare_requests(eligible_only),
            Some(&env.table_infos),
            None,
        )
        .await
        .unwrap();
    assert!(matches!(prepared, PreparedWriteCall::Queue(_)));
    assert_eq!(handler.call_count(), 0);

    let mixed = env.request(&[(TABLE_1, 1, 1), (TABLE_2, 1, 1)]);
    let prepared = dispatcher
        .prepare_write_call(prepare_requests(mixed), Some(&env.table_infos), None)
        .await
        .unwrap();
    assert!(matches!(prepared, PreparedWriteCall::Legacy { .. }));
    assert_eq!(handler.call_count(), 0);
}

async fn update_table_leader(backend: &KvBackendRef, table_id: TableId, new_peer: Option<Peer>) {
    update_routes(backend, table_id, |routes| {
        for route in routes {
            route.leader_peer = new_peer.clone();
        }
    })
    .await;
}

async fn update_routes(
    backend: &KvBackendRef,
    table_id: TableId,
    update: impl FnOnce(&mut [RegionRoute]),
) {
    let manager = TableRouteManager::new(backend.clone());
    let storage = manager.table_route_storage();
    let current = storage.get_with_raw_bytes(table_id).await.unwrap().unwrap();
    let mut routes = current.region_routes().unwrap().clone();
    update(&mut routes);
    let updated = current.update(routes).unwrap();
    let (txn, _) = storage
        .build_update_txn(table_id, &current, &updated)
        .unwrap();
    assert!(backend.txn(txn).await.unwrap().succeeded);
}

#[tokio::test]
async fn test_queue_returns_capture_error_and_counts_only_valid_peer_acknowledgements() {
    let env = two_regions(2).await;
    let handler = RecordingHandler::new(vec![(RegionId::new(TABLE_1, 1), Reply::Overreported)]);
    let dispatcher = env.dispatcher(
        handler.clone(),
        &Arc::new(WriteQueueRuntime::new(1 << 20)),
        2,
    );
    let progress = Arc::new(WriteProgress::default());
    let prepared = dispatcher
        .prepare_write_call(
            prepare_requests(env.request(&[(TABLE_1, 2, 2), (TABLE_1, 1, 1)])),
            Some(&env.table_infos),
            Some(progress.clone()),
        )
        .await
        .unwrap();
    assert!(matches!(prepared, PreparedWriteCall::Queue(_)));
    let err = dispatcher
        .execute_prepared_write_call(prepared, None, Some(progress.clone()))
        .await
        .unwrap_err();
    assert!(
        matches!(err, Error::Unexpected { err_msg, .. } if err_msg.contains("expected 1 rows, got 2"))
    );
    assert_eq!(progress.written(), 2);
    assert_eq!(handler.call_count(), 2);
    assert_eq!(Arc::strong_count(&progress), 1);
}

#[tokio::test]
async fn test_oversized_request_keeps_legacy_retries() {
    let env = two_regions(1).await;
    let handler = RecordingHandler::new(vec![(RegionId::new(TABLE_1, 1), Reply::UnknownRetryable)]);
    let dispatcher = env.dispatcher(handler.clone(), &Arc::new(WriteQueueRuntime::new(1)), 2);
    let prepared = dispatcher
        .prepare_write_call(
            prepare_requests(env.request(&[(TABLE_1, 1, 1)])),
            Some(&env.table_infos),
            None,
        )
        .await
        .unwrap();
    assert!(matches!(prepared, PreparedWriteCall::Legacy { .. }));
    assert_eq!(handler.call_count(), 0);
    dispatcher
        .execute_prepared_write_call(prepared, None, None)
        .await
        .unwrap_err();
    assert_eq!(handler.call_count(), 3);
}

#[tokio::test]
async fn test_queue_owned_call_captures_first_round_without_inline_retry() {
    for max_retries in [0, 3] {
        let env = create_env(vec![TableSpec {
            table_id: TABLE_1,
            engine: MITO2_ENGINE,
            table_version: 5,
            regions: vec![(1, 1)],
        }])
        .await;
        let region = RegionId::new(TABLE_1, 1);
        let handler = RecordingHandler::new(vec![(region, Reply::UnknownRetryable)]);
        let runtime = Arc::new(WriteQueueRuntime::new(1 << 20));
        let dispatcher = env.dispatcher(handler.clone(), &runtime, max_retries);

        let prepared = dispatcher
            .prepare_write_call(
                prepare_requests(env.request(&[(TABLE_1, 1, 1)])),
                Some(&env.table_infos),
                None,
            )
            .await
            .unwrap();
        assert!(matches!(prepared, PreparedWriteCall::Queue(_)));
        assert_eq!(handler.call_count(), 0);

        let outcome = dispatcher
            .execute_prepared_write_call(prepared, None, None)
            .await;
        assert!(outcome.is_err());
        assert_eq!(
            handler.call_count(),
            1,
            "queue ownership must not run inline retries (max_retries={max_retries})"
        );
    }
}

#[tokio::test]
async fn test_owner_remains_immutable_and_closed_queue_refuses_before_rpc() {
    let env = create_env(vec![TableSpec {
        table_id: TABLE_1,
        engine: MITO2_ENGINE,
        table_version: 5,
        regions: vec![(1, 1)],
    }])
    .await;
    let region = RegionId::new(TABLE_1, 1);
    let handler = RecordingHandler::new(vec![(region, Reply::UnknownRetryable)]);
    let runtime = Arc::new(WriteQueueRuntime::new(1 << 20));
    let dispatcher = env.dispatcher(handler.clone(), &runtime, 2);

    let prepared = dispatcher
        .prepare_write_call(
            prepare_requests(env.request(&[(TABLE_1, 1, 1)])),
            Some(&env.table_infos),
            None,
        )
        .await
        .unwrap();
    assert!(matches!(prepared, PreparedWriteCall::Queue(_)));
    runtime.close();
    let outcome = dispatcher
        .execute_prepared_write_call(prepared, None, None)
        .await;
    assert!(outcome.is_err());
    assert_eq!(
        handler.call_count(),
        1,
        "selected owner cannot change to inline retry"
    );

    let error = match dispatcher
        .prepare_write_call(
            prepare_requests(env.request(&[(TABLE_1, 1, 1)])),
            Some(&env.table_infos),
            None,
        )
        .await
    {
        Ok(_) => panic!("closed queue must reject queue ownership"),
        Err(error) => error,
    };
    assert!(matches!(
        error,
        crate::error::Error::WriteQueueUnavailable { .. }
    ));
    assert_eq!(error.status_code(), StatusCode::StorageUnavailable);
    assert_eq!(
        error.submission_disposition(),
        SubmissionDisposition::PotentiallySubmitted
    );
    assert_eq!(error.retry_hint(), RetryHint::Retryable);
    assert_eq!(
        error.to_string(),
        "Write queue closed before any Region write RPC was issued for this insert batch. This batch may be resubmitted."
    );
    assert_eq!(
        handler.call_count(),
        1,
        "closed queue must fail before any Region RPC"
    );
}

#[tokio::test]
async fn test_preparation_rejects_leader_drift_and_releases_cancelled_call() {
    let env = two_regions(1).await;
    let handler = RecordingHandler::new(vec![]);
    let runtime = Arc::new(WriteQueueRuntime {
        preparation_barrier: Some(tokio::sync::Barrier::new(2)),
        ..WriteQueueRuntime::new(1 << 20)
    });
    let dispatcher = env.dispatcher(handler.clone(), &runtime, 2);
    let progress = Arc::new(WriteProgress::default());
    let prepare = || {
        dispatcher.prepare_write_call(
            prepare_requests(env.request(&[(TABLE_1, 1, 1)])),
            Some(&env.table_infos),
            Some(progress.clone()),
        )
    };
    let barrier = runtime.preparation_barrier.as_ref().unwrap();
    for (leader, reason) in [(1, "route changed"), (99, "prepared attempt")] {
        let preparing = prepare();
        tokio::pin!(preparing);
        tokio::select! {
            _ = &mut preparing => panic!("preparation finished before peer resolution"),
            _ = barrier.wait() => {}
        }
        let (result, ()) = tokio::join!(preparing, async {
            update_table_leader(&env.backend, TABLE_1, Some(peer(leader))).await;
            env.registry
                .invalidate(
                    &Default::default(),
                    &[common_meta::instruction::CacheIdent::TableId(TABLE_1)],
                )
                .await
                .unwrap();
            barrier.wait().await;
        });
        let Err(error::Error::Unexpected { violated, .. }) = result else {
            panic!("route drift must stop dispatch")
        };
        assert!(violated.contains(reason));
        assert_eq!(handler.call_count(), 0);
        assert_eq!(Arc::strong_count(&progress), 1);
    }

    tokio::select! {
        _ = prepare() => panic!("preparation finished before peer resolution"),
        _ = barrier.wait() => {}
    }
    assert_eq!(Arc::strong_count(&progress), 1);
}

#[tokio::test]
async fn test_preflight_selects_preparation_error_deterministically() {
    let env = two_regions(1).await;
    let lower = RegionId::new(TABLE_1, 1);
    let higher = RegionId::new(TABLE_1, 2);
    // Exercise a known reversed traversal without depending on a random hash seed.
    assert_eq!(
        validation_order([(higher, ()), (lower, ())]),
        [(lower, ()), (higher, ())]
    );
    update_routes(&env.backend, TABLE_1, |routes| {
        routes
            .iter_mut()
            .find(|r| r.region.id == higher)
            .unwrap()
            .leader_peer = None;
    })
    .await;
    env.registry
        .invalidate(&Default::default(), &[CacheIdent::TableId(TABLE_1)])
        .await
        .unwrap();
    let handler = RecordingHandler::new(vec![]);
    let dispatcher = env.dispatcher(
        handler.clone(),
        &Arc::new(WriteQueueRuntime::new(1 << 20)),
        2,
    );
    let mut request = env.request(&[(TABLE_1, 1, 1), (TABLE_1, 2, 1)]);
    // With both versions valid, the higher Region's missing leader is observable.
    assert!(matches!(
        dispatcher.prepare_write_call(prepare_requests(request.clone()), Some(&env.table_infos), None).await,
        Err(error::Error::FindRegionLeader { source: partition::error::Error::FindLeader {region_id, ..}, .. }) if region_id == higher
    ));
    let Some(Body::Inserts(inserts)) = &mut request.body else {
        unreachable!()
    };
    inserts.requests[0]
        .partition_expr_version
        .as_mut()
        .unwrap()
        .value ^= 1;
    let forward = request.clone();
    let Some(Body::Inserts(inserts)) = &mut request.body else {
        unreachable!()
    };
    inserts.requests.reverse();
    for input in [forward, request] {
        let Err(err) = dispatcher
            .prepare_write_call(prepare_requests(input), Some(&env.table_infos), None)
            .await
        else {
            panic!("stale partition must reject preparation")
        };
        assert!(
            matches!(&err, error::Error::Unexpected { violated, .. } if violated == &format!("partition changed for region {lower}"))
        );
        assert_eq!(err.status_code(), StatusCode::Unexpected);
        assert_eq!(err.retry_hint(), RetryHint::NonRetryable);
    }
    assert_eq!(handler.call_count(), 0);
}

#[tokio::test]
async fn test_preflight_rejects_initial_partition_route_version_mismatch() {
    let env = two_regions(1).await;
    let manager = &env.partition_manager;
    let partitions = manager.find_physical_partition_info(TABLE_1).await.unwrap();
    let (_, old) = manager
        .find_physical_table_route_with_id(TABLE_1)
        .await
        .unwrap();
    assert_eq!(partitions.route_version, old.version());
    update_table_leader(&env.backend, TABLE_1, Some(peer(1))).await;
    let routes = env.registry.get::<TableRouteCacheRef>().unwrap();
    routes
        .invalidate(&[CacheIdent::TableId(TABLE_1)])
        .await
        .unwrap();
    let (_, fresh) = manager
        .find_physical_table_route_with_id(TABLE_1)
        .await
        .unwrap();
    let cached = manager.find_physical_partition_info(TABLE_1).await.unwrap();
    assert_eq!(cached.route_version, partitions.route_version);
    assert_eq!((cached.route_version, fresh.version()), (0, 1));
    assert_eq!(old.region_routes, fresh.region_routes);

    let handler = RecordingHandler::new(vec![]);
    let dispatcher = env.dispatcher(
        handler.clone(),
        &Arc::new(WriteQueueRuntime::new(1 << 20)),
        0,
    );
    let request = env.request(&[(TABLE_1, 1, 1)]);
    assert!(matches!(
        dispatcher.prepare_write_call(prepare_requests(request), Some(&env.table_infos), None).await,
        Err(error::Error::Unexpected { violated, .. }) if violated == format!("route changed for table {TABLE_1}")
    ));
    assert_eq!(handler.call_count(), 0);
}

#[tokio::test]
async fn test_preflight_metadata_failure_does_not_fall_back_to_legacy() {
    let mut env = two_regions(1).await;
    let handler = RecordingHandler::new(vec![]);
    let runtime = Arc::new(WriteQueueRuntime::new(1 << 20));
    let mut request = env.request(&[(TABLE_1, 1, 1)]);
    // Unknown retained cost must not hide either preparation error below.
    let Some(Body::Inserts(inserts)) = &mut request.body else {
        unreachable!()
    };
    inserts.requests[0].rows.as_mut().unwrap().schema[0].options = Some(Default::default());

    // Legacy can still resolve the leader when only the partition lookup fails.
    let routes = env.registry.get::<TableRouteCacheRef>().unwrap();
    let partitions = PartitionInfoCache::new(
        "queue_partition_failure".into(),
        Cache::new(1),
        Arc::new(|_| {
            Box::pin(async {
                UnexpectedSnafu {
                    err_msg: "partition lookup failed",
                }
                .fail()
            })
        }),
        CacheIdent::table_id_key,
    );
    env.partition_manager = Arc::new(PartitionRuleManager::new(
        env.backend.clone(),
        routes,
        Arc::new(partitions),
    ));
    let dispatcher = env.dispatcher(handler.clone(), &runtime, 2);
    dispatcher
        .resolve_peers(&[RegionId::new(TABLE_1, 1)])
        .await
        .unwrap();
    assert!(matches!(
        dispatcher
            .prepare_write_call(
                prepare_requests(request.clone()),
                Some(&env.table_infos),
                None
            )
            .await,
        Err(error::Error::FindTablePartitionRule { .. })
    ));

    // A missing leader must fail the first lookup, even though Legacy would
    // also fail if allowed to perform a second lookup.
    update_table_leader(&env.backend, TABLE_1, None).await;
    let name = "queue_missing_leader";
    let routes = Arc::new(common_meta::cache::new_table_route_cache(
        name.into(),
        Cache::new(1),
        env.backend.clone(),
    ));
    let partitions = env.registry.get::<PartitionInfoCacheRef>().unwrap();
    env.registry
        .invalidate(&Default::default(), &[CacheIdent::TableId(TABLE_1)])
        .await
        .unwrap();
    env.partition_manager = Arc::new(PartitionRuleManager::new(
        env.backend.clone(),
        routes,
        partitions,
    ));
    let dispatcher = env.dispatcher(handler.clone(), &runtime, 2);
    let gets = common_meta::metrics::CACHE_CONTAINER_CACHE_GET.with_label_values(&[name]);
    let before = gets.get();
    assert!(matches!(
        dispatcher
            .prepare_write_call(prepare_requests(request), Some(&env.table_infos), None)
            .await,
        Err(error::Error::FindRegionLeader {
            source: partition::error::Error::FindLeader { .. },
            ..
        })
    ));
    assert_eq!(gets.get() - before, 1);
    assert_eq!(handler.call_count(), 0);
}

#[tokio::test]
async fn test_preflight_accounts_for_retained_defaults() {
    let mut env = two_regions(1).await;
    let handler = RecordingHandler::new(vec![]);
    let dispatcher = env.dispatcher(
        handler.clone(),
        &Arc::new(WriteQueueRuntime::new(1 << 20)),
        2,
    );
    let baseline = table_metadata_bytes(&env.table_infos[&TABLE_1]).unwrap();
    for (ty, value, extra) in [
        (
            ConcreteDataType::int32_datatype(),
            DatatypesValue::Null,
            Some(0),
        ),
        (
            ConcreteDataType::int32_datatype(),
            DatatypesValue::Int32(0),
            Some(0),
        ),
        (
            ConcreteDataType::string_datatype(),
            DatatypesValue::String("value".into()),
            Some(5),
        ),
        (
            ConcreteDataType::binary_datatype(),
            DatatypesValue::Binary(vec![1].into()),
            None,
        ),
    ] {
        let info = Arc::make_mut(env.table_infos.get_mut(&TABLE_1).unwrap());
        let mut columns = info.meta.schema.column_schemas().to_vec();
        let mut expr = String::with_capacity(32);
        expr.push_str("now()");
        let expr_bytes = expr.capacity() as u64;
        columns[1] = columns[1]
            .clone()
            .with_default_constraint(Some(ColumnDefaultConstraint::Function(expr)))
            .unwrap();
        columns[2] = ColumnSchema::new("b", ty, true)
            .with_default_constraint(Some(ColumnDefaultConstraint::Value(value)))
            .unwrap();
        info.meta.schema = Arc::new(Schema::new(columns));
        assert_eq!(
            table_metadata_bytes(&env.table_infos[&TABLE_1]),
            extra.map(|n| baseline + expr_bytes + n)
        );

        let mut request = env.request(&[(TABLE_1, 1, 1)]);
        let Some(Body::Inserts(normal_requests)) = request.body.take() else {
            unreachable!()
        };
        let filled = fill_reqs_with_impure_default(
            &env.table_infos,
            InstantAndNormalInsertRequests {
                normal_requests,
                ..Default::default()
            },
        )
        .unwrap();
        let rows = filled.normal_requests.requests[0].rows.as_ref().unwrap();
        assert_eq!(rows.schema[1].column_name, "ts");
        assert!(rows.rows[0].values[1].value_data.is_some());
        request.body = Some(Body::Inserts(filled.normal_requests));
        let prepared = dispatcher
            .prepare_write_call(prepare_requests(request), Some(&env.table_infos), None)
            .await
            .unwrap();
        assert_eq!(
            matches!(prepared, PreparedWriteCall::Queue(_)),
            extra.is_some()
        );
    }
    assert_eq!(handler.call_count(), 0);
}

#[tokio::test]
async fn test_preflight_rejects_missing_metadata_and_excludes_unfenced_regions() {
    let mut env = two_regions(1).await;
    let handler = RecordingHandler::new(vec![]);
    let runtime = Arc::new(WriteQueueRuntime::new(1 << 20));
    let dispatcher = env.dispatcher(handler.clone(), &runtime, 0);
    let request = env.request(&[(TABLE_1, 1, 1), (TABLE_1, 2, 1)]);
    let missing = dispatcher
        .prepare_write_call(
            prepare_requests(request.clone()),
            Some(&AHashMap::default()),
            None,
        )
        .await;
    assert!(matches!(missing, Err(error::Error::Unexpected { .. })));

    let mut stale = request.clone();
    let Some(Body::Inserts(inserts)) = &mut stale.body else {
        unreachable!()
    };
    inserts.requests[1]
        .partition_expr_version
        .as_mut()
        .unwrap()
        .value ^= 1;
    assert!(matches!(
        dispatcher
            .prepare_write_call(prepare_requests(stale), Some(&env.table_infos), None)
            .await,
        Err(error::Error::Unexpected { .. })
    ));
    assert_eq!(handler.call_count(), 0);

    let mut unfenced = request.clone();
    let Some(Body::Inserts(inserts)) = &mut unfenced.body else {
        unreachable!()
    };
    inserts.requests[1].partition_expr_version = None;
    assert!(matches!(
        dispatcher
            .prepare_write_call(prepare_requests(unfenced), Some(&env.table_infos), None)
            .await
            .unwrap(),
        PreparedWriteCall::Legacy { .. }
    ));
    Arc::make_mut(env.table_infos.get_mut(&TABLE_1).unwrap())
        .meta
        .column_ids
        .clear();
    assert!(matches!(
        dispatcher
            .prepare_write_call(prepare_requests(request), Some(&env.table_infos), None)
            .await
            .unwrap(),
        PreparedWriteCall::Legacy { .. }
    ));
    assert_eq!(handler.call_count(), 0);
}
