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

use api::v1::region::RegionRequestHeader;
use base64::Engine;
use datafusion_execution::TaskContext;
use datafusion_expr::Expr;
use datafusion_proto::logical_plan::DefaultLogicalExtensionCodec;
use datafusion_proto::logical_plan::from_proto::parse_expr;
use datafusion_proto::logical_plan::to_proto::serialize_expr;
use datafusion_proto::protobuf::LogicalExprNode;
use datatypes::arrow::datatypes::{Field, Schema as ArrowSchema};
use datatypes::arrow::ipc::{convert, writer};
use prost::Message;
use serde::{Deserialize, Serialize};
use store_api::region_engine::{ExpectedScanColumn, RegionScanBounds, ScanColumnBinding};
use store_api::storage::{RegionId, TableId};

use crate::request::base64_serde;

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
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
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

/// Wire payload carried inside `FlightDescriptor::cmd` for `GetFlightInfo` batch scan bounds.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchScanBoundsWireRequest {
    /// Wire format version; receivers reject unknown versions cleanly.
    pub version: u32,
    /// Optional base64-encoded prost [`RegionRequestHeader`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub header_bytes: Option<String>,
    /// Physical table identifier shared by all target regions.
    pub table_id: TableId,
    /// Target region identifiers encoded as `u64`.
    pub region_ids: Vec<u64>,
    /// Arrow IPC schema encoding the `(name, data_type, is_nullable)` of `expected_columns`.
    #[serde(with = "base64_serde::bytes")]
    pub expected_schema_ipc: Vec<u8>,
    /// Physical column bindings paired 1-to-1 with fields in `expected_schema_ipc`.
    #[serde(default)]
    pub column_bindings: Vec<ScanColumnBinding>,
    /// Base64-encoded prost [`LogicalExprNode`] messages representing top-level `AND` conjuncts.
    #[serde(default)]
    pub filter_exprs_proto: Vec<String>,
    /// Remaining planning timeout budget in microseconds.
    pub timeout_micros: u64,
    /// Optional maximum metadata work units allocated to this batch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_work_units: Option<usize>,
}

impl BatchScanBoundsWireRequest {
    /// Encodes a high-level [`BatchScanBoundsRequest`] into a versioned wire payload.
    ///
    /// Any conjunct that cannot be serialized as a [`LogicalExprNode`] is omitted from
    /// `filter_exprs_proto` (soundly widening the conjunction for upper-bound pruning).
    pub fn try_from_request(request: &BatchScanBoundsRequest) -> Result<Self, String> {
        if request.region_ids.len() > MAX_FLIGHT_SCAN_BOUNDS_REGIONS {
            return Err(format!(
                "Batch scan bounds region count {} exceeds limit {}",
                request.region_ids.len(),
                MAX_FLIGHT_SCAN_BOUNDS_REGIONS
            ));
        }

        let header_bytes = request
            .header
            .as_ref()
            .map(|header| base64::engine::general_purpose::STANDARD.encode(header.encode_to_vec()));

        let fields: Vec<Field> = request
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

        let column_bindings: Vec<ScanColumnBinding> = request
            .expected_columns
            .iter()
            .map(|col| col.binding)
            .collect();

        let codec = DefaultLogicalExtensionCodec {};
        let mut filter_exprs_proto = Vec::with_capacity(request.filters.len());
        for expr in request.filters.iter() {
            if filter_exprs_proto.len() >= MAX_FLIGHT_SCAN_BOUNDS_FILTERS {
                break;
            }
            if let Ok(proto) = serialize_expr(expr, &codec) {
                let bytes = proto.encode_to_vec();
                if bytes.len() <= MAX_FLIGHT_SCAN_BOUNDS_EXPR_BYTES {
                    filter_exprs_proto
                        .push(base64::engine::general_purpose::STANDARD.encode(bytes));
                }
            }
        }

        let remaining = request.deadline.saturating_duration_since(Instant::now());
        let timeout_micros = u64::try_from(remaining.as_micros()).unwrap_or(u64::MAX);

        Ok(Self {
            version: BATCH_SCAN_BOUNDS_WIRE_VERSION,
            header_bytes,
            table_id: request.table_id,
            region_ids: request.region_ids.iter().map(|id| id.as_u64()).collect(),
            expected_schema_ipc,
            column_bindings,
            filter_exprs_proto,
            timeout_micros,
            max_work_units: request.max_work_units,
        })
    }

    /// Serializes this wire request into JSON bytes for `FlightDescriptor::cmd`.
    pub fn to_bytes(&self) -> Result<Vec<u8>, String> {
        serde_json::to_vec(self).map_err(|err| err.to_string())
    }

    /// Deserializes and version-checks a wire request from `FlightDescriptor::cmd`.
    ///
    /// Probes the top-level `version` field before decoding the v1 schema so requests from
    /// newer protocol versions with changed fields are rejected with an unsupported-version error.
    pub fn from_slice(bytes: &[u8]) -> Result<Self, String> {
        check_wire_version(bytes, "request")?;
        serde_json::from_slice(bytes).map_err(|err| err.to_string())
    }

    /// Returns whether payload sizes fit within receiver decode budgets.
    pub fn within_decode_budget(&self) -> bool {
        self.region_ids.len() <= MAX_FLIGHT_SCAN_BOUNDS_REGIONS
            && self.expected_schema_ipc.len() <= MAX_FLIGHT_SCAN_BOUNDS_SCHEMA_BYTES
            && self.filter_exprs_proto.len() <= MAX_FLIGHT_SCAN_BOUNDS_FILTERS
            && self
                .filter_exprs_proto
                .iter()
                .all(|s| s.len() <= MAX_FLIGHT_SCAN_BOUNDS_EXPR_BYTES * 2)
    }

    /// Decodes the wire request into an in-memory [`BatchScanBoundsRequest`] anchored at `received_at`.
    pub fn into_request(self, received_at: Instant) -> Result<BatchScanBoundsRequest, String> {
        if !self.within_decode_budget() {
            return Err("Batch scan bounds wire request exceeds decode budget".to_string());
        }

        let header = match self.header_bytes.as_deref() {
            Some(encoded) => {
                let raw = base64::engine::general_purpose::STANDARD
                    .decode(encoded)
                    .map_err(|err| err.to_string())?;
                Some(RegionRequestHeader::decode(raw.as_slice()).map_err(|err| err.to_string())?)
            }
            None => None,
        };

        let schema = decode_arrow_schema_ipc(&self.expected_schema_ipc)?;
        if schema.fields().len() != self.column_bindings.len() {
            return Err(format!(
                "Expected column count mismatch: {} schema fields vs {} bindings",
                schema.fields().len(),
                self.column_bindings.len()
            ));
        }
        let expected_columns: Vec<ExpectedScanColumn> = schema
            .fields()
            .iter()
            .zip(self.column_bindings)
            .map(|(field, binding)| ExpectedScanColumn {
                name: field.name().clone(),
                binding,
                data_type: field.data_type().clone(),
                is_nullable: field.is_nullable(),
            })
            .collect();

        let task_ctx = TaskContext::default();
        let codec = DefaultLogicalExtensionCodec {};
        let mut filters = Vec::with_capacity(self.filter_exprs_proto.len());
        for encoded in &self.filter_exprs_proto {
            let raw = base64::engine::general_purpose::STANDARD
                .decode(encoded)
                .map_err(|err| err.to_string())?;
            if raw.len() > MAX_FLIGHT_SCAN_BOUNDS_EXPR_BYTES {
                return Err("Filter expression protobuf exceeds byte limit".to_string());
            }
            let proto = LogicalExprNode::decode(raw.as_slice()).map_err(|err| err.to_string())?;
            // Any expression that a newer Frontend sent which this receiver cannot decode is
            // soundly ignored by conjunction monotonicity rather than failing the batch.
            if let Ok(expr) = parse_expr(&proto, &task_ctx, &codec) {
                filters.push(expr);
            }
        }

        let timeout = Duration::from_micros(self.timeout_micros);
        let deadline = received_at
            .checked_add(timeout)
            .unwrap_or_else(|| received_at + Duration::from_secs(60));
        let region_ids = self
            .region_ids
            .into_iter()
            .map(RegionId::from_u64)
            .collect();

        Ok(BatchScanBoundsRequest {
            header,
            table_id: self.table_id,
            region_ids,
            expected_columns: Arc::from(expected_columns),
            filters: Arc::from(filters),
            deadline,
            max_work_units: self.max_work_units,
        })
    }
}

/// Wire entry for one region inside [`BatchScanBoundsWireResponse`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireRegionScanBoundsEntry {
    pub region_id: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bounds: Option<RegionScanBounds>,
}

/// Wire payload carried inside `FlightInfo::app_metadata` for batch scan-bounds responses.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchScanBoundsWireResponse {
    /// Wire format version; callers reject unknown versions cleanly.
    pub version: u32,
    /// Per-region bounds entries.
    pub regions: Vec<WireRegionScanBoundsEntry>,
    /// Total metadata work units consumed on the datanode. Required even for zero work.
    pub consumed_work_units: usize,
}

impl BatchScanBoundsWireResponse {
    /// Encodes a [`BatchScanBoundsResponse`] into a versioned wire payload.
    pub fn from_response(response: &BatchScanBoundsResponse) -> Self {
        Self {
            version: BATCH_SCAN_BOUNDS_WIRE_VERSION,
            regions: response
                .regions
                .iter()
                .map(|entry| WireRegionScanBoundsEntry {
                    region_id: entry.region_id.as_u64(),
                    bounds: entry.bounds,
                })
                .collect(),
            consumed_work_units: response.consumed_work_units,
        }
    }

    /// Serializes this wire response into JSON bytes for `FlightInfo::app_metadata`.
    pub fn to_bytes(&self) -> Result<Vec<u8>, String> {
        serde_json::to_vec(self).map_err(|err| err.to_string())
    }

    /// Deserializes and version-checks a wire response from `FlightInfo::app_metadata`.
    ///
    /// Probes the top-level `version` field before decoding the v1 schema so responses from
    /// newer protocol versions with changed fields are rejected with an unsupported-version error.
    pub fn decode_response(bytes: &[u8]) -> Result<BatchScanBoundsResponse, String> {
        check_wire_version(bytes, "response")?;
        let decoded: Self = serde_json::from_slice(bytes).map_err(|err| err.to_string())?;
        Ok(BatchScanBoundsResponse {
            regions: decoded
                .regions
                .into_iter()
                .map(|entry| RegionScanBoundsEntry {
                    region_id: RegionId::from_u64(entry.region_id),
                    bounds: entry.bounds,
                })
                .collect(),
            consumed_work_units: decoded.consumed_work_units,
        })
    }
}

#[derive(Deserialize)]
struct WireVersion {
    version: u32,
}

fn check_wire_version(bytes: &[u8], kind: &str) -> Result<(), String> {
    let header: WireVersion = serde_json::from_slice(bytes).map_err(|err| err.to_string())?;
    if header.version != BATCH_SCAN_BOUNDS_WIRE_VERSION {
        return Err(format!(
            "Unsupported batch scan bounds {kind} wire version: {}",
            header.version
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

    use api::v1::SemanticType;
    use datafusion_common::ScalarValue;
    use datafusion_expr::{col, lit};
    use datatypes::arrow::datatypes::{DataType, TimeUnit};

    use super::*;

    fn fixture_dir() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../../tests/compatibility/wire/flight_scan_bounds")
    }

    #[test]
    fn test_scan_bounds_v1_requires_consumed_work_units() {
        let bytes =
            std::fs::read(fixture_dir().join("response_v1_missing_consumed_work_units.json"))
                .unwrap();
        let err = BatchScanBoundsWireResponse::decode_response(&bytes).unwrap_err();
        assert!(err.contains("consumed_work_units"), "{err}");

        let mut reply: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        reply["consumed_work_units"] = 0.into();
        let bytes = serde_json::to_vec(&reply).unwrap();
        let response = BatchScanBoundsWireResponse::decode_response(&bytes).unwrap();
        assert_eq!(response.consumed_work_units, 0);
        assert!(response.regions[0].bounds.is_some());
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
            expected_columns: Arc::from(expected_columns.clone()),
            filters: Arc::from(filters.clone()),
            deadline: Instant::now() + Duration::from_millis(150),
            max_work_units: Some(512),
        };

        let wire_req = BatchScanBoundsWireRequest::try_from_request(&req).unwrap();
        let req_bytes = wire_req.to_bytes().unwrap();
        let decoded_wire_req = BatchScanBoundsWireRequest::from_slice(&req_bytes).unwrap();
        let decoded_req = decoded_wire_req.into_request(Instant::now()).unwrap();
        assert_eq!(decoded_req.table_id, 1024);
        assert_eq!(decoded_req.region_ids, vec![r0, r1]);
        assert_eq!(decoded_req.expected_columns.as_ref(), expected_columns);
        assert_eq!(decoded_req.filters.as_ref(), filters);
        assert_eq!(decoded_req.max_work_units, Some(512));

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
        let wire_resp = BatchScanBoundsWireResponse::from_response(&resp);
        let resp_bytes = wire_resp.to_bytes().unwrap();
        let resp_json = std::str::from_utf8(&resp_bytes).unwrap();
        assert!(resp_json.contains("\"scan_cost_bytes\":65536"));
        assert!(!resp_json.contains("max_storage_bytes"));
        let decoded_resp = BatchScanBoundsWireResponse::decode_response(&resp_bytes).unwrap();
        assert_eq!(decoded_resp, resp);

        // Reject unsupported future wire versions cleanly even when non-v1 fields change shape.
        let bad_req_version = br#"{"version":2,"future_field":true}"#;
        let bad_req_err = BatchScanBoundsWireRequest::from_slice(bad_req_version).unwrap_err();
        assert!(
            bad_req_err.contains("Unsupported batch scan bounds request wire version: 2"),
            "{bad_req_err}"
        );
        let bad_resp_version = br#"{"version":99,"future_field":true}"#;
        let bad_resp_err =
            BatchScanBoundsWireResponse::decode_response(bad_resp_version).unwrap_err();
        assert!(
            bad_resp_err.contains("Unsupported batch scan bounds response wire version: 99"),
            "{bad_resp_err}"
        );

        // Verify frozen compatibility fixtures under tests/compatibility/wire/flight_scan_bounds/.
        let dir = fixture_dir();
        let frozen_req_bytes = std::fs::read(dir.join("request_v1.json")).unwrap();
        let frozen_req = BatchScanBoundsWireRequest::from_slice(&frozen_req_bytes)
            .unwrap()
            .into_request(Instant::now())
            .unwrap();
        assert_eq!(frozen_req.table_id, 1024);
        assert_eq!(frozen_req.region_ids, vec![r0, r1]);
        assert_eq!(frozen_req.expected_columns.as_ref(), expected_columns);
        assert_eq!(frozen_req.filters.as_ref(), filters);
        assert_eq!(frozen_req.max_work_units, Some(512));

        let frozen_resp_bytes = std::fs::read(dir.join("response_v1.json")).unwrap();
        let frozen_resp = BatchScanBoundsWireResponse::decode_response(&frozen_resp_bytes).unwrap();
        assert_eq!(frozen_resp, resp);
    }
}
