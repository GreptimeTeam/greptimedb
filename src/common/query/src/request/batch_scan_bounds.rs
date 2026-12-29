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
use api::v1::region::RegionRequestHeader;
use bytes::Bytes;
use datafusion_common::ScalarValue;
use datafusion_execution::TaskContext;
use datafusion_expr::Expr;
use datafusion_proto::logical_plan::DefaultLogicalExtensionCodec;
use datafusion_proto::logical_plan::from_proto::parse_expr;
use datafusion_proto::logical_plan::to_proto::serialize_expr;
use datafusion_proto::protobuf::LogicalExprNode;
use datatypes::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use datatypes::arrow::ipc::{convert, writer};
use prost::{Message, Oneof};
use store_api::region_engine::{
    ExpectedScanColumn, FirstKeyRange, RegionScanBounds, ScanColumnBinding,
};
use store_api::storage::{RegionId, TableId};

/// Current wire version for Flight `GetFlightInfo` batch scan-bounds payloads.
pub const BATCH_SCAN_BOUNDS_WIRE_VERSION: u32 = 1;

const MAX_FLIGHT_SCAN_BOUNDS_REGIONS: usize = 4096;
const MAX_FLIGHT_SCAN_BOUNDS_SCHEMA_BYTES: usize = 128 * 1024;
const MAX_FLIGHT_SCAN_BOUNDS_FILTERS: usize = 256;
const MAX_FLIGHT_SCAN_BOUNDS_EXPR_BYTES: usize = 16 * 1024;
const MAX_FLIGHT_SCAN_BOUNDS_FIRST_KEY_BYTES: usize = 1024;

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
    /// Optional physical column ID whose [`FirstKeyRange`] the caller wants, if present.
    pub first_key_column_id: Option<u32>,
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
            .map(|col| WireColumnBinding {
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
        Ok(ScanBoundsEnvelope::encode_v1(&BatchScanBoundsWireRequest {
            header: self.header.clone(),
            table_id: Some(self.table_id),
            region_ids: self.region_ids.iter().map(|id| id.as_u64()).collect(),
            expected_schema_ipc: expected_schema_ipc.into(),
            column_bindings,
            filter_exprs_proto,
            timeout_micros: Some(u64::try_from(remaining.as_micros()).unwrap_or(u64::MAX)),
            max_work_units: self.max_work_units.map(|units| units as u64),
            first_key_column_id: self.first_key_column_id.map(u64::from),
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
            first_key_column_id: None,
            deadline: Instant::now() + timeout,
            max_work_units: Some(256),
        }
    }

    /// Returns the declared column selected by [`Self::first_key_column_id`] that a
    /// [`FirstKeyRange`] can describe, or `None` if the id is absent, undeclared or untyped.
    pub fn first_key_column(&self) -> Option<&ExpectedScanColumn> {
        let column_id = self.first_key_column_id?;
        self.expected_columns
            .iter()
            .find(|column| column.binding.column_id == column_id)
            .filter(|column| hint_data_type(&column.data_type).is_some())
    }

    /// Returns the logical type a [`FirstKeyRange`] for this request must carry, or `None`
    /// if no hint was requested for a declared column that can hold one.
    pub fn first_key_hint_data_type(&self) -> Option<DataType> {
        hint_data_type(&self.first_key_column()?.data_type)
    }
}

/// Returns the logical type a [`FirstKeyRange`] carries for `data_type`, if it can hold one.
///
/// A tag column is physically dictionary-encoded, so `Dictionary(UInt32, Utf8)` hints as
/// `Utf8`: the range holds decoded strings, never dictionary keys.
fn hint_data_type(data_type: &DataType) -> Option<DataType> {
    match data_type {
        DataType::Dictionary(_, value) if matches!(value.as_ref(), DataType::Utf8) => {
            Some(DataType::Utf8)
        }
        DataType::Utf8
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => Some(data_type.clone()),
        _ => None,
    }
}

/// Per-region scan-bound entry returned in a [`BatchScanBoundsResponse`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegionScanBoundsEntry {
    /// Target region identifier.
    pub region_id: RegionId,
    /// Conservative upper bounds for this region, or `None` if unavailable/unsupported.
    pub bounds: Option<RegionScanBounds>,
    /// Non-exhaustive first-key hint, or `None` if unavailable or unsupported.
    pub first_key_range: Option<FirstKeyRange>,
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
            .map(|entry| WireRegionScanBoundsEntry {
                region_id: Some(entry.region_id.as_u64()),
                bounds: entry.bounds.map(|bounds| WireRegionScanBounds {
                    max_rows: Some(bounds.max_rows),
                    scan_cost_bytes: Some(bounds.scan_cost_bytes),
                }),
                first_key_range: entry
                    .first_key_range
                    .as_ref()
                    .and_then(encode_first_key_range),
            })
            .collect();
        ScanBoundsEnvelope::encode_v1(&BatchScanBoundsWireResponse {
            regions,
            consumed_work_units: Some(self.consumed_work_units as u64),
        })
    }

    /// Rejects incomplete responses so missing bounds or work cannot be mistaken for zeros.
    pub fn decode_flight_metadata(metadata: Bytes) -> Result<Self, String> {
        let response: BatchScanBoundsWireResponse =
            ScanBoundsEnvelope::decode_v1(metadata, "response")?;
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
            let first_key_range = entry
                .first_key_range
                .as_ref()
                .and_then(decode_first_key_range);
            regions.push(RegionScanBoundsEntry {
                region_id,
                bounds,
                first_key_range,
            });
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
                    first_key_range: None,
                })
                .collect(),
            consumed_work_units: 0,
        }
    }

    /// Drops every hint the peer did not ask for or cannot read, keeping each entry's
    /// bounds and the batch work accounting intact.
    ///
    /// `expected` is the logical type from
    /// [`BatchScanBoundsRequest::first_key_hint_data_type`]: both ends of a kept hint must
    /// carry exactly that type.
    pub fn retain_requested_hints(&mut self, expected: Option<&DataType>) {
        for entry in &mut self.regions {
            let Some(range) = &entry.first_key_range else {
                continue;
            };
            let readable = expected.is_some_and(|data_type| {
                range.min.data_type() == *data_type && range.max.data_type() == *data_type
            });
            if !readable {
                entry.first_key_range = None;
            }
        }
    }
}

/// The v1 request inside a version-checked `FlightDescriptor::cmd`. Keeping the region IDs
/// available lets a Datanode return unknown bounds if it cannot interpret the schema or filters.
#[derive(Clone, PartialEq, Message)]
pub struct BatchScanBoundsWireRequest {
    #[prost(message, optional, tag = "1")]
    header: Option<RegionRequestHeader>,
    #[prost(uint32, optional, tag = "2")]
    table_id: Option<TableId>,
    /// Region identifiers in this peer's batch.
    #[prost(uint64, repeated, packed, tag = "3")]
    pub region_ids: Vec<u64>,
    #[prost(bytes = "bytes", tag = "4")]
    expected_schema_ipc: Bytes,
    #[prost(message, repeated, tag = "5")]
    column_bindings: Vec<WireColumnBinding>,
    #[prost(bytes = "bytes", repeated, tag = "6")]
    filter_exprs_proto: Vec<Bytes>,
    #[prost(uint64, optional, tag = "7")]
    timeout_micros: Option<u64>,
    #[prost(uint64, optional, tag = "8")]
    max_work_units: Option<u64>,
    #[prost(uint64, optional, tag = "9")]
    first_key_column_id: Option<u64>,
}

impl BatchScanBoundsWireRequest {
    /// Decodes the envelope before interpreting its version-specific request body.
    pub fn from_cmd(cmd: Bytes) -> Result<Self, String> {
        let request: Self = ScanBoundsEnvelope::decode_v1(cmd, "request")?;
        check_region_count(request.region_ids.len())?;
        Ok(request)
    }

    /// Restores column bindings and filters and anchors the remaining time at receipt.
    pub fn into_request(self, received_at: Instant) -> Result<BatchScanBoundsRequest, String> {
        let table_id = required(self.table_id, "table_id")?;
        let timeout = Duration::from_micros(required(self.timeout_micros, "timeout_micros")?);
        let deadline = received_at
            .checked_add(timeout)
            .ok_or("Invalid scan bounds timeout")?;
        let max_work_units = self
            .max_work_units
            .map(usize::try_from)
            .transpose()
            .map_err(|err| err.to_string())?;

        if self.expected_schema_ipc.len() > MAX_FLIGHT_SCAN_BOUNDS_SCHEMA_BYTES
            || self.filter_exprs_proto.len() > MAX_FLIGHT_SCAN_BOUNDS_FILTERS
            || self
                .filter_exprs_proto
                .iter()
                .any(|expr| expr.len() > MAX_FLIGHT_SCAN_BOUNDS_EXPR_BYTES)
        {
            return Err("Batch scan bounds wire request exceeds decode budget".to_string());
        }
        let schema = decode_arrow_schema_ipc(&self.expected_schema_ipc)?;
        if schema.fields().len() != self.column_bindings.len() {
            return Err(format!(
                "Expected column count mismatch: {} schema fields vs {} bindings",
                schema.fields().len(),
                self.column_bindings.len()
            ));
        }
        let mut expected_columns = Vec::with_capacity(self.column_bindings.len());
        for (field, binding) in schema.fields().iter().zip(self.column_bindings) {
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
        let mut filters = Vec::with_capacity(self.filter_exprs_proto.len());
        for bytes in self.filter_exprs_proto {
            let proto = LogicalExprNode::decode(bytes).map_err(|err| err.to_string())?;
            // Dropping an unsupported conjunct can only widen the bound.
            if let Ok(expr) = parse_expr(&proto, &task_ctx, &codec) {
                filters.push(expr);
            }
        }

        Ok(BatchScanBoundsRequest {
            header: self.header,
            table_id,
            region_ids: self
                .region_ids
                .into_iter()
                .map(RegionId::from_u64)
                .collect(),
            expected_columns: expected_columns.into(),
            filters: filters.into(),
            // An id the wire can carry but the domain cannot must not bind a neighbour column.
            first_key_column_id: self
                .first_key_column_id
                .and_then(|id| u32::try_from(id).ok()),
            deadline,
            max_work_units,
        })
    }
}

// Flight carries opaque bytes in both directions. Keep the envelope stable so even a receiver
// that cannot parse a future payload can reject its version first.
#[derive(Clone, PartialEq, Message)]
struct ScanBoundsEnvelope {
    #[prost(uint32, tag = "1")]
    version: u32,
    #[prost(bytes = "bytes", tag = "2")]
    payload: Bytes,
}

impl ScanBoundsEnvelope {
    fn encode_v1(body: &impl Message) -> Vec<u8> {
        Self {
            version: BATCH_SCAN_BOUNDS_WIRE_VERSION,
            payload: body.encode_to_vec().into(),
        }
        .encode_to_vec()
    }

    fn decode_v1<T: Message + Default>(bytes: Bytes, kind: &str) -> Result<T, String> {
        let envelope = Self::decode(bytes).map_err(|err| err.to_string())?;
        if envelope.version != BATCH_SCAN_BOUNDS_WIRE_VERSION {
            return Err(format!(
                "Unsupported batch scan bounds {kind} wire version: {}",
                envelope.version
            ));
        }
        T::decode(envelope.payload).map_err(|err| err.to_string())
    }
}

// v1 checks scalar presence explicitly. A missing ID, bound or work count must never
// acquire protobuf's implicit zero value.
#[derive(Clone, PartialEq, Message)]
struct WireColumnBinding {
    #[prost(uint32, optional, tag = "1")]
    column_id: Option<u32>,
    #[prost(enumeration = "SemanticType", optional, tag = "2")]
    semantic_type: Option<i32>,
}

#[derive(Clone, PartialEq, Message)]
struct BatchScanBoundsWireResponse {
    #[prost(message, repeated, tag = "1")]
    regions: Vec<WireRegionScanBoundsEntry>,
    #[prost(uint64, optional, tag = "2")]
    consumed_work_units: Option<u64>,
}

#[derive(Clone, PartialEq, Message)]
struct WireRegionScanBoundsEntry {
    #[prost(uint64, optional, tag = "1")]
    region_id: Option<u64>,
    #[prost(message, optional, tag = "2")]
    bounds: Option<WireRegionScanBounds>,
    #[prost(bytes = "bytes", optional, tag = "3")]
    first_key_range: Option<Bytes>,
}

#[derive(Clone, PartialEq, Message)]
struct WireRegionScanBounds {
    #[prost(uint64, optional, tag = "1")]
    max_rows: Option<u64>,
    #[prost(uint64, optional, tag = "2")]
    scan_cost_bytes: Option<u64>,
}

#[derive(Clone, PartialEq, Message)]
struct WireFirstKeyRange {
    #[prost(message, optional, tag = "1")]
    min: Option<WireHintScalar>,
    #[prost(message, optional, tag = "2")]
    max: Option<WireHintScalar>,
}

/// The integer and UTF-8 variants of the DataFusion `ScalarValue` message, whose field
/// numbers this mirrors. Every other variant stays an unknown field here, so a peer cannot
/// hand the decoder a value that the hint contract does not cover.
#[derive(Clone, PartialEq, Message)]
struct WireHintScalar {
    #[prost(oneof = "WireHintScalarValue", tags = "2, 4, 5, 6, 7, 8, 9, 10, 11")]
    value: Option<WireHintScalarValue>,
}

/// Tags 4-6 and 8-10 are carried in 64-bit fields even though the DataFusion message
/// declares `int32`/`uint32`: prost decodes those with a silent `as` cast, so an
/// out-of-range varint would be truncated before this decoder could reject it.
#[derive(Clone, PartialEq, Oneof)]
enum WireHintScalarValue {
    #[prost(string, tag = "2")]
    Utf8(String),
    #[prost(int64, tag = "4")]
    Int8(i64),
    #[prost(int64, tag = "5")]
    Int16(i64),
    #[prost(int64, tag = "6")]
    Int32(i64),
    #[prost(int64, tag = "7")]
    Int64(i64),
    #[prost(uint64, tag = "8")]
    UInt8(u64),
    #[prost(uint64, tag = "9")]
    UInt16(u64),
    #[prost(uint64, tag = "10")]
    UInt32(u64),
    #[prost(uint64, tag = "11")]
    UInt64(u64),
}

fn encode_first_key_range(range: &FirstKeyRange) -> Option<Bytes> {
    if !range.is_valid() {
        return None;
    }
    let range = WireFirstKeyRange {
        min: Some(encode_hint_scalar(&range.min)?),
        max: Some(encode_hint_scalar(&range.max)?),
    };
    Some(Bytes::from(range.encode_to_vec()))
}

fn encode_hint_scalar(value: &ScalarValue) -> Option<WireHintScalar> {
    let value = match value {
        ScalarValue::Utf8(Some(value)) => WireHintScalarValue::Utf8(value.clone()),
        ScalarValue::Int8(Some(value)) => WireHintScalarValue::Int8(i64::from(*value)),
        ScalarValue::Int16(Some(value)) => WireHintScalarValue::Int16(i64::from(*value)),
        ScalarValue::Int32(Some(value)) => WireHintScalarValue::Int32(i64::from(*value)),
        ScalarValue::Int64(Some(value)) => WireHintScalarValue::Int64(*value),
        ScalarValue::UInt8(Some(value)) => WireHintScalarValue::UInt8(u64::from(*value)),
        ScalarValue::UInt16(Some(value)) => WireHintScalarValue::UInt16(u64::from(*value)),
        ScalarValue::UInt32(Some(value)) => WireHintScalarValue::UInt32(u64::from(*value)),
        ScalarValue::UInt64(Some(value)) => WireHintScalarValue::UInt64(*value),
        _ => return None,
    };
    Some(WireHintScalar { value: Some(value) })
}

// A hint that a newer, truncated or malformed peer wrote is dropped here instead of failing
// the whole response, so the other regions keep their bounds and work accounting.
fn decode_first_key_range(bytes: &Bytes) -> Option<FirstKeyRange> {
    if bytes.len() > MAX_FLIGHT_SCAN_BOUNDS_FIRST_KEY_BYTES {
        return None;
    }
    let range = WireFirstKeyRange::decode(bytes.as_ref()).ok()?;
    let min = decode_hint_scalar(range.min.as_ref()?)?;
    let max = decode_hint_scalar(range.max.as_ref()?)?;
    FirstKeyRange::new(min, max)
}

fn decode_hint_scalar(value: &WireHintScalar) -> Option<ScalarValue> {
    Some(match value.value.as_ref()? {
        WireHintScalarValue::Utf8(value) => ScalarValue::Utf8(Some(value.clone())),
        WireHintScalarValue::Int8(value) => ScalarValue::Int8(Some(i8::try_from(*value).ok()?)),
        WireHintScalarValue::Int16(value) => ScalarValue::Int16(Some(i16::try_from(*value).ok()?)),
        WireHintScalarValue::Int32(value) => ScalarValue::Int32(Some(i32::try_from(*value).ok()?)),
        WireHintScalarValue::Int64(value) => ScalarValue::Int64(Some(*value)),
        WireHintScalarValue::UInt8(value) => ScalarValue::UInt8(Some(u8::try_from(*value).ok()?)),
        WireHintScalarValue::UInt16(value) => {
            ScalarValue::UInt16(Some(u16::try_from(*value).ok()?))
        }
        WireHintScalarValue::UInt32(value) => {
            ScalarValue::UInt32(Some(u32::try_from(*value).ok()?))
        }
        WireHintScalarValue::UInt64(value) => ScalarValue::UInt64(Some(*value)),
    })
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

    use super::WireHintScalarValue::{Int8, Int32, Int64, UInt8, UInt32, Utf8};
    use super::*;

    fn fixture(name: &str) -> Bytes {
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../../tests/compatibility/wire/flight_scan_bounds")
            .join(name);
        std::fs::read(path).unwrap().into()
    }

    fn request_v1_first_key() -> &'static [u8] {
        include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../tests/compatibility/wire/flight_scan_bounds/request_v1_first_key.pb"
        ))
    }

    fn response_v1_first_key() -> &'static [u8] {
        include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../tests/compatibility/wire/flight_scan_bounds/response_v1_first_key.pb"
        ))
    }

    fn hinted_entry(
        region_id: RegionId,
        min: ScalarValue,
        max: ScalarValue,
    ) -> RegionScanBoundsEntry {
        RegionScanBoundsEntry {
            region_id,
            bounds: Some(RegionScanBounds {
                max_rows: 64,
                scan_cost_bytes: 4_096,
            }),
            first_key_range: FirstKeyRange::new(min, max),
        }
    }

    // Both ends are `Option` so a case can omit a field, not just send a bad value.
    fn hint_scalar(value: WireHintScalarValue) -> Option<WireHintScalar> {
        Some(WireHintScalar { value: Some(value) })
    }

    fn empty_scalar() -> Option<WireHintScalar> {
        Some(WireHintScalar { value: None })
    }

    fn hint_bytes(min: Option<WireHintScalar>, max: Option<WireHintScalar>) -> Bytes {
        WireFirstKeyRange { min, max }.encode_to_vec().into()
    }

    #[test]
    fn test_scan_bounds_v1_requires_consumed_work_units() {
        let bytes = fixture("response_v1_missing_consumed_work_units.pb");
        let err = BatchScanBoundsResponse::decode_flight_metadata(bytes.clone()).unwrap_err();
        assert!(err.contains("consumed_work_units"), "{err}");

        let mut reply: BatchScanBoundsWireResponse =
            ScanBoundsEnvelope::decode_v1(bytes, "response").unwrap();
        reply.consumed_work_units = Some(0);
        let response = BatchScanBoundsResponse::decode_flight_metadata(
            ScanBoundsEnvelope::encode_v1(&reply).into(),
        )
        .unwrap();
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
                first_key_range: None,
            }],
            consumed_work_units: 0,
        };
        let bytes: Bytes = response.encode_flight_metadata().into();
        assert_eq!(
            BatchScanBoundsResponse::decode_flight_metadata(bytes.clone()).unwrap(),
            response
        );

        let wire: BatchScanBoundsWireResponse =
            ScanBoundsEnvelope::decode_v1(bytes, "response").unwrap();
        for field in ["region_id", "max_rows", "scan_cost_bytes"] {
            let mut incomplete = wire.clone();
            let entry = &mut incomplete.regions[0];
            match field {
                "region_id" => entry.region_id = None,
                "max_rows" => entry.bounds.as_mut().unwrap().max_rows = None,
                _ => entry.bounds.as_mut().unwrap().scan_cost_bytes = None,
            }
            let bytes = ScanBoundsEnvelope::encode_v1(&incomplete);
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
    fn test_scan_bounds_wire_checks_bindings_and_expression_budget() {
        let request = BatchScanBoundsWireRequest::from_cmd(fixture("request_v1.pb")).unwrap();
        for role in [None, Some(999)] {
            let mut invalid = request.clone();
            invalid.column_bindings[0].semantic_type = role;
            assert!(invalid.into_request(Instant::now()).is_err());
        }
        let mut invalid = request.clone();
        invalid.column_bindings[0].column_id = None;
        assert!(invalid.into_request(Instant::now()).is_err());
        let mut oversized = request;
        oversized.filter_exprs_proto[0] = vec![0; MAX_FLIGHT_SCAN_BOUNDS_EXPR_BYTES + 1].into();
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
            first_key_column_id: None,
            deadline: Instant::now() + Duration::from_millis(150),
            max_work_units: Some(512),
        };

        let frozen = fixture("request_v1.pb");
        let wire = BatchScanBoundsWireRequest::from_cmd(frozen.clone()).unwrap();
        assert_eq!(ScanBoundsEnvelope::encode_v1(&wire), frozen);
        let received_at = Instant::now();
        let decoded = wire.into_request(received_at).unwrap();
        assert_eq!(decoded.deadline, received_at + Duration::from_millis(150));
        assert_eq!(decoded.first_key_column_id, None);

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
            assert_eq!(actual.first_key_column_id, req.first_key_column_id);
        }

        let resp = BatchScanBoundsResponse {
            regions: vec![
                RegionScanBoundsEntry {
                    region_id: r0,
                    bounds: Some(RegionScanBounds {
                        max_rows: 8_192,
                        scan_cost_bytes: 65_536,
                    }),
                    first_key_range: None,
                },
                RegionScanBoundsEntry {
                    region_id: r1,
                    bounds: None,
                    first_key_range: None,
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

    #[test]
    fn test_scan_bounds_frozen_first_key_fixtures_stay_additive() {
        let old_request = fixture("request_v1.pb");
        let new_request = Bytes::from_static(request_v1_first_key());
        let old_wire = BatchScanBoundsWireRequest::from_cmd(old_request.clone()).unwrap();
        let new_wire = BatchScanBoundsWireRequest::from_cmd(new_request.clone()).unwrap();
        assert_eq!(new_wire.first_key_column_id, Some(1));
        assert_eq!(old_wire.first_key_column_id, None);
        assert_eq!(ScanBoundsEnvelope::encode_v1(&new_wire), new_request);
        // A peer without the field decodes the hinted body with the pre-hint schema only,
        // so rewriting what it read reproduces the old fixture byte for byte.
        let legacy: LegacyWireRequest =
            ScanBoundsEnvelope::decode_v1(new_request.clone(), "request").unwrap();
        assert_eq!(ScanBoundsEnvelope::encode_v1(&legacy), old_request);

        // The same old bytes still select the same columns and no hint on this side.
        let received_at = Instant::now();
        let replayed = old_wire.into_request(received_at).unwrap();
        assert_eq!(replayed.first_key_column_id, None);
        assert_eq!(
            replayed.expected_columns,
            new_wire
                .clone()
                .into_request(received_at)
                .unwrap()
                .expected_columns
        );

        let old_response = fixture("response_v1.pb");
        let new_response = Bytes::from_static(response_v1_first_key());
        let decoded =
            BatchScanBoundsResponse::decode_flight_metadata(new_response.clone()).unwrap();
        assert_eq!(decoded.consumed_work_units, 12);
        assert_eq!(decoded.regions[0].region_id, RegionId::new(1024, 0));
        assert_eq!(
            decoded.regions[0].first_key_range,
            FirstKeyRange::new(
                ScalarValue::Utf8(Some("a".to_string())),
                ScalarValue::Utf8(Some("m".to_string()))
            )
        );
        assert!(decoded.regions[0].bounds.is_some());
        assert_eq!(decoded.regions[1].region_id, RegionId::new(1024, 1));
        assert_eq!(decoded.regions[1].first_key_range, None);
        assert_eq!(decoded.regions[1].bounds, None);
        assert_eq!(decoded.encode_flight_metadata(), new_response);
        // The same reply read and rewritten by a pre-hint frontend is the old fixture.
        let legacy: LegacyWireResponse =
            ScanBoundsEnvelope::decode_v1(new_response.clone(), "response").unwrap();
        assert_eq!(ScanBoundsEnvelope::encode_v1(&legacy), old_response.clone());

        let old_decoded =
            BatchScanBoundsResponse::decode_flight_metadata(old_response.clone()).unwrap();
        assert!(
            old_decoded
                .regions
                .iter()
                .all(|entry| entry.first_key_range.is_none())
        );
        assert_eq!(old_decoded.encode_flight_metadata(), old_response);
    }

    #[test]
    fn test_scan_bounds_request_rejects_an_out_of_range_first_key_column_id() {
        let frozen = fixture("request_v1.pb");
        let envelope = ScanBoundsEnvelope::decode(frozen).unwrap();
        let mut payload = envelope.payload.to_vec();
        // Field 9 (varint) carrying 2^32 + 1: as `uint32` this truncates to 1, the column
        // the frozen body does declare, so the batch would ask for a hint nobody requested.
        payload.extend_from_slice(&[0x48, 0x81, 0x80, 0x80, 0x80, 0x10]);
        let raw: Bytes = ScanBoundsEnvelope {
            version: envelope.version,
            payload: payload.into(),
        }
        .encode_to_vec()
        .into();

        let wire = BatchScanBoundsWireRequest::from_cmd(raw).unwrap();
        assert_eq!(wire.first_key_column_id, Some((1u64 << 32) + 1));
        let received_at = Instant::now();
        let request = wire.into_request(received_at).unwrap();
        assert_eq!(request.first_key_column_id, None);
        assert!(request.first_key_column().is_none());
        assert!(request.first_key_hint_data_type().is_none());
        // The rest of the request is untouched by the unusable hint id.
        assert_eq!(request.table_id, 1024);
        assert_eq!(
            request.region_ids,
            vec![RegionId::new(1024, 0), RegionId::new(1024, 1)]
        );
        assert_eq!(request.expected_columns.len(), 2);
        assert_eq!(request.expected_columns[0].binding.column_id, 1);
        assert_eq!(request.filters.len(), 2);
        assert_eq!(request.max_work_units, Some(512));
        assert_eq!(request.deadline, received_at + Duration::from_millis(150));

        // The largest id the domain accepts still round-trips through the wire field.
        let mut requested = request;
        requested.first_key_column_id = Some(u32::MAX);
        requested.deadline = Instant::now() + Duration::from_millis(150);
        let cmd = requested.encode_flight_cmd().unwrap();
        let wire = BatchScanBoundsWireRequest::from_cmd(cmd.into()).unwrap();
        assert_eq!(wire.first_key_column_id, Some(u64::from(u32::MAX)));
        assert_eq!(
            wire.into_request(received_at).unwrap().first_key_column_id,
            Some(u32::MAX)
        );
    }

    #[test]
    fn test_scan_bounds_first_key_hints_roundtrip_and_drop_bad_hints() {
        let hinted = BatchScanBoundsResponse {
            regions: vec![
                hinted_entry(
                    RegionId::new(7, 0),
                    ScalarValue::Int64(Some(-3)),
                    ScalarValue::Int64(Some(3)),
                ),
                hinted_entry(
                    RegionId::new(7, 1),
                    ScalarValue::Utf8(Some("a".to_string())),
                    ScalarValue::Utf8(Some("m".to_string())),
                ),
            ],
            consumed_work_units: 3,
        };
        let bytes = hinted.encode_flight_metadata();
        let wire: BatchScanBoundsWireResponse =
            ScanBoundsEnvelope::decode_v1(bytes.clone().into(), "response").unwrap();
        assert!(
            wire.regions
                .iter()
                .all(|entry| entry.first_key_range.is_some())
        );
        assert_eq!(
            BatchScanBoundsResponse::decode_flight_metadata(bytes.into()).unwrap(),
            hinted
        );

        // Hints rejected by the contract never reach the wire.
        let mut rejected = hinted.clone();
        rejected.regions[0].first_key_range = Some(FirstKeyRange {
            min: ScalarValue::Utf8(Some("a".repeat(257))),
            max: ScalarValue::Utf8(Some("a".repeat(257))),
        });
        rejected.regions[1].first_key_range = Some(FirstKeyRange {
            min: ScalarValue::Float64(Some(1.0)),
            max: ScalarValue::Float64(Some(2.0)),
        });
        let wire: BatchScanBoundsWireResponse =
            ScanBoundsEnvelope::decode_v1(rejected.encode_flight_metadata().into(), "response")
                .unwrap();
        assert!(
            wire.regions
                .iter()
                .all(|entry| entry.first_key_range.is_none())
        );

        // Every hint a peer cannot vouch for is dropped on its own entry only.
        let too_long = Bytes::from(vec![0u8; MAX_FLIGHT_SCAN_BOUNDS_FIRST_KEY_BYTES + 1]);
        for (case, hint) in [
            (
                "narrowed int8",
                hint_bytes(hint_scalar(Int8(256)), hint_scalar(Int8(1))),
            ),
            (
                "narrowed uint8",
                hint_bytes(hint_scalar(UInt8(256)), hint_scalar(UInt8(1))),
            ),
            (
                "inverted",
                hint_bytes(hint_scalar(Int64(9)), hint_scalar(Int64(1))),
            ),
            (
                "mismatched",
                hint_bytes(hint_scalar(Int64(1)), hint_scalar(Utf8("m".to_string()))),
            ),
            ("missing max", hint_bytes(hint_scalar(Int64(1)), None)),
            (
                "empty scalar",
                hint_bytes(empty_scalar(), hint_scalar(Int64(1))),
            ),
            (
                "oversize end",
                hint_bytes(
                    hint_scalar(Utf8("a".repeat(257))),
                    hint_scalar(Utf8("m".to_string())),
                ),
            ),
            ("too long", too_long),
            (
                "truncated message",
                Bytes::from_static(&[0x0a, 0x05, 0x0a, 0x03]),
            ),
            // Unknown DataFusion variants, including the decimal ones: never converted.
            (
                "float variant",
                Bytes::from_static(&[0x0a, 0x09, 0x69, 0, 0, 0, 0, 0, 0, 0xf0, 0x3f]),
            ),
            (
                "decimal variant",
                Bytes::from_static(&[
                    0x0a, 0x09, 0xa2, 0x01, 0x07, 0x0a, 0x01, 0x01, 0x10, 0x26, 0x18, 0x02,
                ]),
            ),
            // A `string` field with invalid UTF-8 fails inside the inner message only.
            (
                "invalid utf8",
                Bytes::from_static(&[0x0a, 0x04, 0x12, 0x02, 0xff, 0xfe]),
            ),
            // `uint8_value` = 2^32 on the wire: carrying tags 8-10 as `uint32` would decode
            // it as 0 and accept 0..1 instead of dropping the hint.
            (
                "truncated uint8",
                Bytes::from_static(&[
                    0x0a, 0x06, 0x40, 0x80, 0x80, 0x80, 0x80, 0x10, 0x12, 0x02, 0x40, 0x01,
                ]),
            ),
            (
                "underflowing int8",
                hint_bytes(hint_scalar(Int8(-129)), hint_scalar(Int8(0))),
            ),
            (
                "overflowing int32",
                hint_bytes(hint_scalar(Int32(1 << 31)), hint_scalar(Int32(0))),
            ),
            (
                "overflowing uint32",
                hint_bytes(hint_scalar(UInt32(1 << 32)), hint_scalar(UInt32(0))),
            ),
        ] {
            let mut response = hinted.clone();
            response.regions[0].first_key_range = None;
            let mut wire: BatchScanBoundsWireResponse =
                ScanBoundsEnvelope::decode_v1(response.encode_flight_metadata().into(), "response")
                    .unwrap();
            wire.regions[0].first_key_range = Some(hint);
            let decoded = BatchScanBoundsResponse::decode_flight_metadata(
                ScanBoundsEnvelope::encode_v1(&wire).into(),
            )
            .unwrap();
            assert_eq!(decoded.regions[0].first_key_range, None, "{case}");
            assert_eq!(
                decoded.regions[0].bounds, response.regions[0].bounds,
                "{case}"
            );
            assert_eq!(decoded.regions[1], response.regions[1], "{case}");
            assert_eq!(decoded.consumed_work_units, 3, "{case}");
        }
    }

    #[test]
    fn test_scan_bounds_hint_scalars_roundtrip_at_every_width() {
        for (min, max) in [
            (
                ScalarValue::Int8(Some(i8::MIN)),
                ScalarValue::Int8(Some(i8::MAX)),
            ),
            (
                ScalarValue::Int16(Some(i16::MIN)),
                ScalarValue::Int16(Some(i16::MAX)),
            ),
            (
                ScalarValue::Int32(Some(i32::MIN)),
                ScalarValue::Int32(Some(i32::MAX)),
            ),
            (
                ScalarValue::Int64(Some(i64::MIN)),
                ScalarValue::Int64(Some(i64::MAX)),
            ),
            (
                ScalarValue::UInt8(Some(0)),
                ScalarValue::UInt8(Some(u8::MAX)),
            ),
            (
                ScalarValue::UInt16(Some(0)),
                ScalarValue::UInt16(Some(u16::MAX)),
            ),
            (
                ScalarValue::UInt32(Some(0)),
                ScalarValue::UInt32(Some(u32::MAX)),
            ),
            (
                ScalarValue::UInt64(Some(0)),
                ScalarValue::UInt64(Some(u64::MAX)),
            ),
        ] {
            let response = BatchScanBoundsResponse {
                regions: vec![RegionScanBoundsEntry {
                    region_id: RegionId::new(1, 0),
                    bounds: None,
                    first_key_range: FirstKeyRange::new(min.clone(), max.clone()),
                }],
                consumed_work_units: 1,
            };
            let expected = Some(FirstKeyRange { min, max });
            let decoded = BatchScanBoundsResponse::decode_flight_metadata(
                response.encode_flight_metadata().into(),
            )
            .unwrap();
            assert_eq!(decoded.regions[0].first_key_range, expected);
        }
    }

    #[test]
    fn test_scan_bounds_first_key_column_needs_a_declared_request() {
        let request =
            |columns: Vec<ExpectedScanColumn>, first_key_column_id| BatchScanBoundsRequest {
                header: None,
                table_id: 1,
                region_ids: vec![RegionId::new(1, 0)],
                expected_columns: Arc::from(columns),
                filters: Arc::default(),
                first_key_column_id,
                deadline: Instant::now(),
                max_work_units: None,
            };
        let column = |column_id: u32, data_type: DataType| ExpectedScanColumn {
            name: format!("c{column_id}"),
            binding: ScanColumnBinding {
                column_id,
                semantic_type: SemanticType::Tag,
            },
            data_type,
            is_nullable: true,
        };
        // A physically dictionary-encoded tag column still carries logical strings.
        let dictionary = DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8));
        for (data_type, expected) in [
            (dictionary, Some(1)),
            (DataType::Utf8, Some(1)),
            (DataType::Int64, Some(1)),
            (DataType::Float64, None),
            (DataType::Timestamp(TimeUnit::Millisecond, None), None),
            (
                DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Int32)),
                None,
            ),
        ] {
            let request = request(vec![column(1, data_type)], Some(1));
            assert_eq!(
                request
                    .first_key_column()
                    .map(|column| column.binding.column_id),
                expected
            );
        }

        // Asking for nothing, or for a column the request never declared, selects nothing.
        let declared = || request(vec![column(1, DataType::Utf8)], None);
        assert!(declared().first_key_column().is_none());
        let mut undeclared = request(vec![column(1, DataType::Utf8)], Some(1));
        undeclared.first_key_column_id = Some(9);
        assert!(undeclared.first_key_column().is_none());
    }

    #[test]
    fn test_scan_bounds_output_hints_follow_the_requested_column() {
        let host = ExpectedScanColumn {
            name: "host".to_string(),
            binding: ScanColumnBinding {
                column_id: 1,
                semantic_type: SemanticType::Tag,
            },
            data_type: DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)),
            is_nullable: true,
        };
        let request = |first_key_column_id| BatchScanBoundsRequest {
            header: None,
            table_id: 1,
            region_ids: vec![RegionId::new(1, 0)],
            expected_columns: Arc::from(vec![host.clone()]),
            filters: Arc::default(),
            first_key_column_id,
            deadline: Instant::now(),
            max_work_units: None,
        };
        let response = |first_key_range| BatchScanBoundsResponse {
            regions: vec![RegionScanBoundsEntry {
                region_id: RegionId::new(1, 0),
                bounds: Some(RegionScanBounds {
                    max_rows: 7,
                    scan_cost_bytes: 64,
                }),
                first_key_range,
            }],
            consumed_work_units: 2,
        };
        let utf8_hint = || {
            FirstKeyRange::new(
                ScalarValue::Utf8(Some("a".to_string())),
                ScalarValue::Utf8(Some("m".to_string())),
            )
        };
        let bounds = response(None).regions[0].bounds;

        // The dictionary-encoded tag column hints its decoded strings, so `Utf8` is accepted.
        let declared = request(Some(1));
        assert_eq!(declared.first_key_hint_data_type(), Some(DataType::Utf8));
        let mut kept = response(utf8_hint());
        kept.retain_requested_hints(declared.first_key_hint_data_type().as_ref());
        assert_eq!(kept.regions[0].first_key_range, utf8_hint());

        for (case, first_key_column_id, hint) in [
            ("unrequested", None, utf8_hint()),
            ("unbound", Some(9), utf8_hint()),
            (
                "mismatched",
                Some(1),
                FirstKeyRange::new(ScalarValue::Int64(Some(1)), ScalarValue::Int64(Some(2))),
            ),
        ] {
            let mut filtered = response(hint);
            filtered.retain_requested_hints(
                request(first_key_column_id)
                    .first_key_hint_data_type()
                    .as_ref(),
            );
            assert_eq!(filtered.regions[0].first_key_range, None, "{case}");
            assert_eq!(filtered.regions[0].bounds, bounds, "{case}");
            assert_eq!(filtered.consumed_work_units, 2, "{case}");
        }
    }

    // The pre-hint v1 schemas, used to prove a mixed-version peer drops the new tags only.
    #[derive(Clone, PartialEq, Message)]
    struct LegacyWireRequest {
        #[prost(message, optional, tag = "1")]
        header: Option<RegionRequestHeader>,
        #[prost(uint32, optional, tag = "2")]
        table_id: Option<TableId>,
        #[prost(uint64, repeated, packed, tag = "3")]
        region_ids: Vec<u64>,
        #[prost(bytes = "bytes", tag = "4")]
        expected_schema_ipc: Bytes,
        #[prost(message, repeated, tag = "5")]
        column_bindings: Vec<WireColumnBinding>,
        #[prost(bytes = "bytes", repeated, tag = "6")]
        filter_exprs_proto: Vec<Bytes>,
        #[prost(uint64, optional, tag = "7")]
        timeout_micros: Option<u64>,
        #[prost(uint64, optional, tag = "8")]
        max_work_units: Option<u64>,
    }

    #[derive(Clone, PartialEq, Message)]
    struct LegacyWireResponse {
        #[prost(message, repeated, tag = "1")]
        regions: Vec<LegacyWireRegionScanBoundsEntry>,
        #[prost(uint64, optional, tag = "2")]
        consumed_work_units: Option<u64>,
    }

    #[derive(Clone, PartialEq, Message)]
    struct LegacyWireRegionScanBoundsEntry {
        #[prost(uint64, optional, tag = "1")]
        region_id: Option<u64>,
        #[prost(message, optional, tag = "2")]
        bounds: Option<WireRegionScanBounds>,
    }
}
