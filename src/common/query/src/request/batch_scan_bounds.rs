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

use std::sync::Arc;
use std::time::{Duration, Instant};

use api::v1::SemanticType;
use api::v1::region::{self, RegionRequestHeader, ScanBoundsColumnBinding, ScanBoundsEnvelope};
use bytes::Bytes;
use datafusion_execution::TaskContext;
use datafusion_expr::Expr;
use datafusion_proto::logical_plan::DefaultLogicalExtensionCodec;
use datafusion_proto::logical_plan::from_proto::parse_expr;
use datafusion_proto::logical_plan::to_proto::serialize_expr;
use datafusion_proto::protobuf::LogicalExprNode;
use datatypes::arrow::datatypes::{Field, Schema as ArrowSchema};
use datatypes::arrow::ipc::{convert, writer};
use prost::Message;
use store_api::region_engine::{ExpectedScanColumn, RegionScanBounds, ScanColumnBinding};
use store_api::storage::{RegionId, TableId};

/// Current wire version for Flight `GetFlightInfo` batch scan-bounds payloads.
pub const BATCH_SCAN_BOUNDS_WIRE_VERSION: u32 = 1;

const MAX_FLIGHT_SCAN_BOUNDS_REGIONS: usize = 4096;
const MAX_FLIGHT_SCAN_BOUNDS_SCHEMA_BYTES: usize = 128 * 1024;
const MAX_FLIGHT_SCAN_BOUNDS_FILTERS: usize = 256;
const MAX_FLIGHT_SCAN_BOUNDS_EXPR_BYTES: usize = 16 * 1024;

/// In-memory request to inspect conservative pruning-only scan upper bounds for a batch of
/// regions on one datanode sharing the same scan predicates and column bindings.
#[derive(Clone, Debug)]
pub struct BatchScanBoundsRequest {
    /// Optional request header carrying query context (snapshot fences, flow extensions, etc.).
    pub header: Option<RegionRequestHeader>,
    /// Physical table identifier shared by all target regions in this batch.
    pub table_id: TableId,
    /// Target regions on this datanode to inspect.
    pub region_ids: Vec<RegionId>,
    /// Referenced base-table column bindings validated against each region's current metadata.
    pub expected_columns: Arc<[ExpectedScanColumn]>,
    /// Static top-level conjunction of base-table scan predicates (`ScanRequest.filters`).
    pub filters: Arc<[Expr]>,
    /// Monotonic planning deadline in the local process clock.
    pub deadline: Instant,
    /// Optional cap on metadata work units allocated to this peer batch.
    pub max_work_units: Option<usize>,
}

impl BatchScanBoundsRequest {
    /// Encodes this peer's scan as a versioned Protobuf command for Flight `GetFlightInfo`.
    pub fn encode_flight_cmd(&self) -> Result<Vec<u8>, String> {
        check_region_count(self.region_ids.len())?;
        let fields: Vec<Field> = self
            .expected_columns
            .iter()
            .map(|col| Field::new(&col.name, col.data_type.clone(), col.is_nullable))
            .collect();
        let expected_schema_ipc = encode_arrow_schema_ipc(&ArrowSchema::new(fields))?;
        if expected_schema_ipc.len() > MAX_FLIGHT_SCAN_BOUNDS_SCHEMA_BYTES {
            return Err(format!(
                "Batch scan bounds schema IPC size {} exceeds limit {}",
                expected_schema_ipc.len(),
                MAX_FLIGHT_SCAN_BOUNDS_SCHEMA_BYTES
            ));
        }
        let column_bindings = self
            .expected_columns
            .iter()
            .map(|col| ScanBoundsColumnBinding {
                column_id: Some(col.binding.column_id),
                semantic_type: Some(col.binding.semantic_type as i32),
            })
            .collect();

        // A conjunct that cannot be sent only widens the pruning bound.
        let codec = DefaultLogicalExtensionCodec {};
        let filter_exprs_proto = self
            .filters
            .iter()
            .filter_map(|expr| serialize_expr(expr, &codec).ok())
            .filter(|proto| proto.encoded_len() <= MAX_FLIGHT_SCAN_BOUNDS_EXPR_BYTES)
            .take(MAX_FLIGHT_SCAN_BOUNDS_FILTERS)
            .map(|proto| Bytes::from(proto.encode_to_vec()))
            .collect();

        let remaining = self.deadline.saturating_duration_since(Instant::now());
        Ok(encode_v1(&region::BatchScanBoundsRequest {
            header: self.header.clone(),
            table_id: Some(self.table_id),
            region_ids: self.region_ids.iter().map(|id| id.as_u64()).collect(),
            expected_schema_ipc: expected_schema_ipc.into(),
            column_bindings,
            filter_exprs_proto,
            timeout_micros: Some(u64::try_from(remaining.as_micros()).unwrap_or(u64::MAX)),
            max_work_units: self.max_work_units.map(|units| units as u64),
        }))
    }

    /// Builds a minimal empty request for transport and forwarding tests.
    pub fn empty_for_test(table_id: TableId, region_ids: Vec<RegionId>, timeout: Duration) -> Self {
        Self {
            header: None,
            table_id,
            region_ids,
            expected_columns: Arc::default(),
            filters: Arc::default(),
            deadline: Instant::now() + timeout,
            max_work_units: Some(256),
        }
    }
}

/// Per-region scan-bound entry returned in a [`BatchScanBoundsResponse`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RegionScanBoundsEntry {
    /// Target region identifier.
    pub region_id: RegionId,
    /// Conservative upper bounds for this region, or `None` if unavailable/unsupported.
    pub bounds: Option<RegionScanBounds>,
}

/// Batch outcome returned by a datanode for [`BatchScanBoundsRequest`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BatchScanBoundsResponse {
    /// Per-region scan upper bounds.
    pub regions: Vec<RegionScanBoundsEntry>,
    /// Total metadata work units consumed across inspected regions in this batch.
    pub consumed_work_units: usize,
}

impl BatchScanBoundsResponse {
    /// Encodes the v1 response carried by `FlightInfo::app_metadata`.
    pub fn encode_flight_metadata(&self) -> Vec<u8> {
        let regions = self
            .regions
            .iter()
            .map(|entry| region::RegionScanBoundsEntry {
                region_id: Some(entry.region_id.as_u64()),
                bounds: entry.bounds.map(|bounds| region::RegionScanBounds {
                    max_rows: Some(bounds.max_rows),
                    scan_cost_bytes: Some(bounds.scan_cost_bytes),
                }),
            })
            .collect();
        encode_v1(&region::BatchScanBoundsResponse {
            regions,
            consumed_work_units: Some(self.consumed_work_units as u64),
        })
    }

    /// Rejects incomplete responses so missing bounds or work cannot be mistaken for zeros.
    pub fn decode_flight_metadata(metadata: Bytes) -> Result<Self, String> {
        let response: region::BatchScanBoundsResponse = decode_v1(metadata, "response")?;
        let consumed_work_units = usize::try_from(required(
            response.consumed_work_units,
            "consumed_work_units",
        )?)
        .map_err(|err| err.to_string())?;
        check_region_count(response.regions.len())?;
        let mut regions = Vec::with_capacity(response.regions.len());
        for entry in response.regions {
            let region_id = RegionId::from_u64(required(entry.region_id, "region_id")?);
            let bounds = match entry.bounds {
                Some(bounds) => Some(RegionScanBounds {
                    max_rows: required(bounds.max_rows, "max_rows")?,
                    scan_cost_bytes: required(bounds.scan_cost_bytes, "scan_cost_bytes")?,
                }),
                None => None,
            };
            regions.push(RegionScanBoundsEntry { region_id, bounds });
        }
        Ok(Self {
            regions,
            consumed_work_units,
        })
    }

    /// Constructs an all-`None` response for `region_ids` consuming zero work units.
    pub fn unknown_for_regions(region_ids: &[RegionId]) -> Self {
        Self {
            regions: region_ids
                .iter()
                .copied()
                .map(|region_id| RegionScanBoundsEntry {
                    region_id,
                    bounds: None,
                })
                .collect(),
            consumed_work_units: 0,
        }
    }
}

/// A Flight request with a checked wire version and region count.
#[derive(Clone, Debug, PartialEq)]
pub struct BatchScanBoundsWireRequest {
    proto: region::BatchScanBoundsRequest,
}

impl BatchScanBoundsWireRequest {
    /// Decodes the envelope before interpreting its version-specific request body.
    pub fn from_cmd(cmd: Bytes) -> Result<Self, String> {
        let proto: region::BatchScanBoundsRequest = decode_v1(cmd, "request")?;
        check_region_count(proto.region_ids.len())?;
        Ok(Self { proto })
    }

    /// Lets the datanode return unknown bounds if it cannot decode the schema or filters.
    pub fn region_ids(&self) -> &[u64] {
        &self.proto.region_ids
    }

    /// Restores column bindings and filters and anchors the remaining time at receipt.
    pub fn into_request(self, received_at: Instant) -> Result<BatchScanBoundsRequest, String> {
        let request = self.proto;
        let table_id = required(request.table_id, "table_id")?;
        let timeout = Duration::from_micros(required(request.timeout_micros, "timeout_micros")?);
        let deadline = received_at
            .checked_add(timeout)
            .ok_or("Invalid scan bounds timeout")?;
        let max_work_units = request
            .max_work_units
            .map(usize::try_from)
            .transpose()
            .map_err(|err| err.to_string())?;

        if request.expected_schema_ipc.len() > MAX_FLIGHT_SCAN_BOUNDS_SCHEMA_BYTES
            || request.filter_exprs_proto.len() > MAX_FLIGHT_SCAN_BOUNDS_FILTERS
            || request
                .filter_exprs_proto
                .iter()
                .any(|expr| expr.len() > MAX_FLIGHT_SCAN_BOUNDS_EXPR_BYTES)
        {
            return Err("Batch scan bounds wire request exceeds decode budget".to_string());
        }
        let schema = decode_arrow_schema_ipc(&request.expected_schema_ipc)?;
        if schema.fields().len() != request.column_bindings.len() {
            return Err(format!(
                "Expected column count mismatch: {} schema fields vs {} bindings",
                schema.fields().len(),
                request.column_bindings.len()
            ));
        }
        let mut expected_columns = Vec::with_capacity(request.column_bindings.len());
        for (field, binding) in schema.fields().iter().zip(request.column_bindings) {
            let semantic_type = required(binding.semantic_type, "semantic_type")?;
            expected_columns.push(ExpectedScanColumn {
                name: field.name().clone(),
                binding: ScanColumnBinding {
                    column_id: required(binding.column_id, "column_id")?,
                    semantic_type: SemanticType::try_from(semantic_type)
                        .map_err(|err| err.to_string())?,
                },
                data_type: field.data_type().clone(),
                is_nullable: field.is_nullable(),
            });
        }

        let task_ctx = TaskContext::default();
        let codec = DefaultLogicalExtensionCodec {};
        let mut filters = Vec::with_capacity(request.filter_exprs_proto.len());
        for bytes in request.filter_exprs_proto {
            let proto = LogicalExprNode::decode(bytes).map_err(|err| err.to_string())?;
            // Dropping an unsupported conjunct can only widen the bound.
            if let Ok(expr) = parse_expr(&proto, &task_ctx, &codec) {
                filters.push(expr);
            }
        }

        Ok(BatchScanBoundsRequest {
            header: request.header,
            table_id,
            region_ids: request
                .region_ids
                .into_iter()
                .map(RegionId::from_u64)
                .collect(),
            expected_columns: expected_columns.into(),
            filters: filters.into(),
            deadline,
            max_work_units,
        })
    }
}

fn encode_v1(body: &impl Message) -> Vec<u8> {
    ScanBoundsEnvelope {
        version: BATCH_SCAN_BOUNDS_WIRE_VERSION,
        payload: body.encode_to_vec().into(),
    }
    .encode_to_vec()
}

fn decode_v1<T: Message + Default>(bytes: Bytes, kind: &str) -> Result<T, String> {
    let envelope = ScanBoundsEnvelope::decode(bytes).map_err(|err| err.to_string())?;
    if envelope.version != BATCH_SCAN_BOUNDS_WIRE_VERSION {
        return Err(format!(
            "Unsupported batch scan bounds {kind} wire version: {}",
            envelope.version
        ));
    }
    T::decode(envelope.payload).map_err(|err| err.to_string())
}

fn required<T>(value: Option<T>, field: &str) -> Result<T, String> {
    value.ok_or_else(|| format!("Missing scan bounds field: {field}"))
}

fn check_region_count(count: usize) -> Result<(), String> {
    if count > MAX_FLIGHT_SCAN_BOUNDS_REGIONS {
        return Err(format!(
            "Batch scan bounds region count {count} exceeds limit {MAX_FLIGHT_SCAN_BOUNDS_REGIONS}"
        ));
    }
    Ok(())
}

fn encode_arrow_schema_ipc(schema: &ArrowSchema) -> Result<Vec<u8>, String> {
    let write_options = writer::IpcWriteOptions::default();
    let mut dict_tracker = writer::DictionaryTracker::new(false);
    let encoded = writer::IpcDataGenerator::default().schema_to_bytes_with_dictionary_tracker(
        schema,
        &mut dict_tracker,
        &write_options,
    );
    Ok(encoded.ipc_message)
}

fn decode_arrow_schema_ipc(bytes: &[u8]) -> Result<ArrowSchema, String> {
    convert::try_schema_from_flatbuffer_bytes(bytes).map_err(|err| err.to_string())
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use datafusion_common::ScalarValue;
    use datafusion_expr::{col, lit};
    use datatypes::arrow::datatypes::{DataType, TimeUnit};

    use super::*;

    fn fixture(name: &str) -> Bytes {
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../../tests/compatibility/wire/flight_scan_bounds")
            .join(name);
        std::fs::read(path).unwrap().into()
    }

    #[test]
    fn test_scan_bounds_v1_requires_consumed_work_units() {
        let bytes = fixture("response_v1_missing_consumed_work_units.pb");
        let err = BatchScanBoundsResponse::decode_flight_metadata(bytes.clone()).unwrap_err();
        assert!(err.contains("consumed_work_units"), "{err}");

        let mut reply: region::BatchScanBoundsResponse = decode_v1(bytes, "response").unwrap();
        reply.consumed_work_units = Some(0);
        let response =
            BatchScanBoundsResponse::decode_flight_metadata(encode_v1(&reply).into()).unwrap();
        assert_eq!(response.consumed_work_units, 0);
        assert!(response.regions[0].bounds.is_some());
    }

    #[test]
    fn test_scan_bounds_v1_requires_explicit_region_and_bound_values() {
        let response = BatchScanBoundsResponse {
            regions: vec![RegionScanBoundsEntry {
                region_id: RegionId::from_u64(0),
                bounds: Some(RegionScanBounds {
                    max_rows: 0,
                    scan_cost_bytes: 0,
                }),
            }],
            consumed_work_units: 0,
        };
        let bytes: Bytes = response.encode_flight_metadata().into();
        assert_eq!(
            BatchScanBoundsResponse::decode_flight_metadata(bytes.clone()).unwrap(),
            response
        );

        let wire: region::BatchScanBoundsResponse = decode_v1(bytes, "response").unwrap();
        for field in ["region_id", "max_rows", "scan_cost_bytes"] {
            let mut incomplete = wire.clone();
            let entry = &mut incomplete.regions[0];
            match field {
                "region_id" => entry.region_id = None,
                "max_rows" => entry.bounds.as_mut().unwrap().max_rows = None,
                _ => entry.bounds.as_mut().unwrap().scan_cost_bytes = None,
            }
            let bytes = encode_v1(&incomplete);
            let err = BatchScanBoundsResponse::decode_flight_metadata(bytes.into()).unwrap_err();
            assert!(err.contains(field), "{err}");
        }
    }

    #[test]
    fn test_scan_bounds_wire_checks_version_before_payload() {
        let future: Bytes = ScanBoundsEnvelope {
            version: 2,
            payload: Bytes::from_static(&[0xff]), // Malformed as either v1 message.
        }
        .encode_to_vec()
        .into();
        let err = BatchScanBoundsWireRequest::from_cmd(future.clone()).unwrap_err();
        assert!(
            err.contains("Unsupported batch scan bounds request wire version: 2"),
            "{err}"
        );
        let err = BatchScanBoundsResponse::decode_flight_metadata(future).unwrap_err();
        assert!(
            err.contains("Unsupported batch scan bounds response wire version: 2"),
            "{err}"
        );

        for invalid in [Bytes::new(), Bytes::from_static(&[0x08, 1, 0x12, 1, 0xff])] {
            assert!(BatchScanBoundsWireRequest::from_cmd(invalid.clone()).is_err());
            assert!(BatchScanBoundsResponse::decode_flight_metadata(invalid).is_err());
        }
    }

    #[test]
    fn test_scan_bounds_v1_request_scalar_presence() {
        let received_at = Instant::now();
        let mut request: region::BatchScanBoundsRequest =
            decode_v1(fixture("request_v1.pb"), "request").unwrap();
        let decode = |request: &region::BatchScanBoundsRequest| {
            BatchScanBoundsWireRequest::from_cmd(encode_v1(request).into())?
                .into_request(received_at)
        };

        request.timeout_micros = Some(0);
        request.max_work_units = Some(0);
        let decoded = decode(&request).unwrap();
        assert_eq!(decoded.deadline, received_at);
        assert_eq!(decoded.max_work_units, Some(0));

        request.max_work_units = None;
        assert_eq!(decode(&request).unwrap().max_work_units, None);

        request.timeout_micros = None;
        assert!(decode(&request).unwrap_err().contains("timeout_micros"));

        // The datanode still needs the IDs for its unknown-bounds reply.
        request.timeout_micros = Some(0);
        request.table_id = None;
        let wire = BatchScanBoundsWireRequest::from_cmd(encode_v1(&request).into()).unwrap();
        assert_eq!(wire.region_ids(), request.region_ids);
        let err = wire.into_request(received_at).unwrap_err();
        assert!(err.contains("table_id"), "{err}");
    }

    #[test]
    fn test_scan_bounds_wire_checks_bindings_and_expression_budget() {
        let request = BatchScanBoundsWireRequest::from_cmd(fixture("request_v1.pb")).unwrap();
        for role in [None, Some(999)] {
            let mut invalid = request.clone();
            invalid.proto.column_bindings[0].semantic_type = role;
            assert!(invalid.into_request(Instant::now()).is_err());
        }
        let mut invalid = request.clone();
        invalid.proto.column_bindings[0].column_id = None;
        assert!(invalid.into_request(Instant::now()).is_err());
        let mut oversized = request;
        oversized.proto.filter_exprs_proto[0] =
            vec![0; MAX_FLIGHT_SCAN_BOUNDS_EXPR_BYTES + 1].into();
        let err = oversized.into_request(Instant::now()).unwrap_err();
        assert!(err.contains("decode budget"), "{err}");
    }

    #[test]
    fn test_scan_bounds_wire_roundtrip_and_compatibility_fixtures() {
        let r0 = RegionId::new(1024, 0);
        let r1 = RegionId::new(1024, 1);
        let expected_columns = vec![
            ExpectedScanColumn {
                name: "host".to_string(),
                binding: ScanColumnBinding {
                    column_id: 1,
                    semantic_type: SemanticType::Tag,
                },
                data_type: DataType::Dictionary(
                    Box::new(DataType::UInt32),
                    Box::new(DataType::Utf8),
                ),
                is_nullable: true,
            },
            ExpectedScanColumn {
                name: "ts".to_string(),
                binding: ScanColumnBinding {
                    column_id: 2,
                    semantic_type: SemanticType::Timestamp,
                },
                data_type: DataType::Timestamp(TimeUnit::Millisecond, None),
                is_nullable: false,
            },
        ];
        let filters = vec![
            col("host").eq(lit("web-1")),
            col("ts").gt_eq(lit(ScalarValue::TimestampMillisecond(Some(1_000), None))),
        ];
        let req = BatchScanBoundsRequest {
            header: Some(RegionRequestHeader {
                tracing_context: Default::default(),
                dbname: "public".to_string(),
                query_context: None,
            }),
            table_id: 1024,
            region_ids: vec![r0, r1],
            expected_columns: Arc::from(expected_columns),
            filters: Arc::from(filters),
            deadline: Instant::now() + Duration::from_millis(150),
            max_work_units: Some(512),
        };

        let frozen = fixture("request_v1.pb");
        let wire = BatchScanBoundsWireRequest::from_cmd(frozen.clone()).unwrap();
        assert_eq!(encode_v1(&wire.proto), frozen);
        let received_at = Instant::now();
        let decoded = wire.into_request(received_at).unwrap();
        assert_eq!(decoded.deadline, received_at + Duration::from_millis(150));

        let cmd = req.encode_flight_cmd().unwrap();
        let roundtrip = BatchScanBoundsWireRequest::from_cmd(cmd.into())
            .unwrap()
            .into_request(received_at)
            .unwrap();
        for actual in [decoded, roundtrip] {
            assert_eq!(actual.header, req.header);
            assert_eq!(actual.table_id, req.table_id);
            assert_eq!(actual.region_ids, req.region_ids);
            assert_eq!(actual.expected_columns, req.expected_columns);
            assert_eq!(actual.filters, req.filters);
            assert_eq!(actual.max_work_units, req.max_work_units);
        }

        let resp = BatchScanBoundsResponse {
            regions: vec![
                RegionScanBoundsEntry {
                    region_id: r0,
                    bounds: Some(RegionScanBounds {
                        max_rows: 8_192,
                        scan_cost_bytes: 65_536,
                    }),
                },
                RegionScanBoundsEntry {
                    region_id: r1,
                    bounds: None,
                },
            ],
            consumed_work_units: 12,
        };
        let frozen = fixture("response_v1.pb");
        assert_eq!(resp.encode_flight_metadata(), frozen);
        assert_eq!(
            BatchScanBoundsResponse::decode_flight_metadata(frozen).unwrap(),
            resp
        );
    }
}
