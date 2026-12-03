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
use std::time::Duration;

use api::v1::region::RegionRequestHeader;
use datafusion_expr::LogicalPlan;
use datatypes::arrow::datatypes::{Schema as ArrowSchema, SchemaRef as ArrowSchemaRef};
use datatypes::arrow::ipc::{convert, writer};
use prost::Message;
use serde::{Deserialize, Serialize};
use store_api::storage::{RegionId, TableId};

use crate::request::base64_serde;

/// Current wire version for Flight `GetFlightInfo` batch scan estimation payloads.
pub const BATCH_SCAN_ESTIMATE_WIRE_VERSION: u32 = 1;

/// In-memory request to estimate expected output rows for a batch of regions of one table
/// sharing the same remote scan subplan.
#[derive(Clone, Debug)]
pub struct BatchScanEstimateRequest {
    /// Optional request header carrying query context (snapshot fences, flow extensions, etc.).
    pub header: Option<RegionRequestHeader>,
    /// Expected table id that every target region must belong to.
    pub table_id: TableId,
    /// Captured Arrow schema of the table observed by the frontend planner.
    pub table_schema: ArrowSchemaRef,
    /// Target regions on this datanode to estimate.
    pub region_ids: Vec<RegionId>,
    /// Shared remote scan logical subplan (`MergeScanLogicalPlan::input()`).
    pub plan: Arc<LogicalPlan>,
    /// Remaining planning budget timeout for this batch.
    pub timeout: Duration,
    /// Optional maximum metadata work units (SSTs / row groups) for this batch.
    pub max_work_units: Option<usize>,
}

impl BatchScanEstimateRequest {
    /// Builds a minimal empty-plan request for transport and forwarding tests.
    pub fn empty_for_test(table_id: TableId, region_ids: Vec<RegionId>, timeout: Duration) -> Self {
        Self {
            header: None,
            table_id,
            table_schema: Arc::new(ArrowSchema::empty()),
            region_ids,
            plan: Arc::new(LogicalPlan::EmptyRelation(datafusion_expr::EmptyRelation {
                produce_one_row: false,
                schema: Arc::new(datafusion_common::DFSchema::empty()),
            })),
            timeout,
            max_work_units: Some(128),
        }
    }
}

/// Wire payload carried inside `FlightDescriptor::cmd` for `GetFlightInfo` batch scan estimation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchScanEstimateWireRequest {
    /// Wire format version; receivers reject unknown versions cleanly.
    pub version: u32,
    /// Optional prost-encoded [`RegionRequestHeader`].
    #[serde(default)]
    pub header_bytes: Option<String>,
    /// Expected table id for all target regions.
    pub table_id: TableId,
    /// Arrow IPC flatbuffer schema message bytes.
    #[serde(with = "base64_serde::bytes")]
    pub schema_ipc_bytes: Vec<u8>,
    /// Target region ids encoded as `u64`.
    pub region_ids: Vec<u64>,
    /// Shared Substrait-encoded logical plan bytes.
    #[serde(with = "base64_serde::bytes")]
    pub substrait_plan: Vec<u8>,
    /// Remaining planning timeout budget in microseconds.
    pub timeout_micros: u64,
    /// Optional maximum metadata work units for this batch.
    #[serde(default)]
    pub max_work_units: Option<usize>,
}

impl BatchScanEstimateWireRequest {
    /// Builds a wire request from a [`BatchScanEstimateRequest`] and its encoded Substrait plan.
    pub fn try_new(
        request: &BatchScanEstimateRequest,
        substrait_plan: Vec<u8>,
    ) -> Result<Self, String> {
        let header_bytes = request.header.as_ref().map(|header| {
            base64::Engine::encode(
                &base64::engine::general_purpose::STANDARD,
                header.encode_to_vec(),
            )
        });
        let schema_ipc_bytes = encode_arrow_schema_ipc(request.table_schema.as_ref())?;
        let timeout_micros = u64::try_from(request.timeout.as_micros()).unwrap_or(u64::MAX);

        Ok(Self {
            version: BATCH_SCAN_ESTIMATE_WIRE_VERSION,
            header_bytes,
            table_id: request.table_id,
            schema_ipc_bytes,
            region_ids: request.region_ids.iter().map(|id| id.as_u64()).collect(),
            substrait_plan,
            timeout_micros,
            max_work_units: request.max_work_units,
        })
    }

    /// Serializes the wire request into JSON bytes for `FlightDescriptor::cmd`.
    pub fn to_bytes(&self) -> Result<Vec<u8>, String> {
        serde_json::to_vec(self).map_err(|err| err.to_string())
    }

    /// Deserializes and version-checks a wire request from `FlightDescriptor::cmd`.
    pub fn from_slice(bytes: &[u8]) -> Result<Self, String> {
        let decoded: Self = serde_json::from_slice(bytes).map_err(|err| err.to_string())?;
        if decoded.version != BATCH_SCAN_ESTIMATE_WIRE_VERSION {
            return Err(format!(
                "Unsupported batch scan estimate wire version: {}",
                decoded.version
            ));
        }
        Ok(decoded)
    }

    /// Decodes the optional [`RegionRequestHeader`] carried by this wire request.
    pub fn decode_header(&self) -> Result<Option<RegionRequestHeader>, String> {
        let Some(encoded) = self.header_bytes.as_deref() else {
            return Ok(None);
        };
        let raw = base64::Engine::decode(&base64::engine::general_purpose::STANDARD, encoded)
            .map_err(|err| err.to_string())?;
        RegionRequestHeader::decode(raw.as_slice())
            .map(Some)
            .map_err(|err| err.to_string())
    }

    /// Decodes the captured Arrow table schema carried by this wire request.
    pub fn decode_table_schema(&self) -> Result<ArrowSchemaRef, String> {
        decode_arrow_schema_ipc(&self.schema_ipc_bytes).map(Arc::new)
    }

    /// Returns the decoded [`RegionId`] list.
    pub fn decoded_region_ids(&self) -> Vec<RegionId> {
        self.region_ids
            .iter()
            .copied()
            .map(RegionId::from_u64)
            .collect()
    }

    /// Returns the remaining timeout budget carried by this wire request.
    pub fn timeout(&self) -> Duration {
        Duration::from_micros(self.timeout_micros)
    }
}

/// Wire payload carried inside `FlightInfo::app_metadata` for batch scan estimation responses.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchScanEstimateWireResponse {
    /// Wire format version; callers reject unknown versions cleanly.
    pub version: u32,
    /// Per-region estimated output row counts (`None` means unknown / unsupported).
    pub estimates: Vec<(u64, Option<u64>)>,
}

impl BatchScanEstimateWireResponse {
    /// Creates a wire response from per-region estimates.
    pub fn from_estimates(estimates: &[(RegionId, Option<u64>)]) -> Self {
        Self {
            version: BATCH_SCAN_ESTIMATE_WIRE_VERSION,
            estimates: estimates
                .iter()
                .map(|(region_id, rows)| (region_id.as_u64(), *rows))
                .collect(),
        }
    }

    /// Serializes the wire response into JSON bytes for `FlightInfo::app_metadata`.
    pub fn to_bytes(&self) -> Result<Vec<u8>, String> {
        serde_json::to_vec(self).map_err(|err| err.to_string())
    }

    /// Deserializes and version-checks a wire response from `FlightInfo::app_metadata`.
    pub fn decode_estimates(bytes: &[u8]) -> Result<Vec<(RegionId, Option<u64>)>, String> {
        let decoded: Self = serde_json::from_slice(bytes).map_err(|err| err.to_string())?;
        if decoded.version != BATCH_SCAN_ESTIMATE_WIRE_VERSION {
            return Err(format!(
                "Unsupported batch scan estimate response wire version: {}",
                decoded.version
            ));
        }
        Ok(decoded
            .estimates
            .into_iter()
            .map(|(id, rows)| (RegionId::from_u64(id), rows))
            .collect())
    }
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
    use std::collections::HashMap;

    use datafusion_expr::LogicalPlanBuilder;
    use datatypes::arrow::datatypes::{DataType, Field, TimeUnit};

    use super::*;

    #[test]
    fn wire_request_and_response_roundtrip() {
        let mut field_meta = HashMap::new();
        field_meta.insert("greptime:tag".to_string(), "true".to_string());
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("device_id", DataType::Int64, false).with_metadata(field_meta),
            Field::new(
                "host",
                DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)),
                true,
            ),
            Field::new("label", DataType::Utf8, true),
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
        ]));
        let header = RegionRequestHeader {
            dbname: "greptime-public".to_string(),
            tracing_context: HashMap::from([("traceparent".to_string(), "00-trace".to_string())]),
            query_context: None,
        };
        let req = BatchScanEstimateRequest {
            header: Some(header.clone()),
            table_id: 1024,
            table_schema: schema.clone(),
            region_ids: vec![RegionId::new(1024, 0), RegionId::new(1024, 2)],
            plan: Arc::new(LogicalPlanBuilder::empty(false).build().unwrap()),
            timeout: Duration::from_millis(25),
            max_work_units: Some(4096),
        };

        let wire = BatchScanEstimateWireRequest::try_new(&req, b"substrait-bytes".to_vec())
            .expect("wire request encode");
        let bytes = wire.to_bytes().expect("json serialize");
        let decoded = BatchScanEstimateWireRequest::from_slice(&bytes).expect("json deserialize");
        assert_eq!(decoded.table_id, 1024);
        assert_eq!(
            decoded.decoded_region_ids(),
            vec![RegionId::new(1024, 0), RegionId::new(1024, 2)]
        );
        assert_eq!(decoded.substrait_plan, b"substrait-bytes");
        assert_eq!(decoded.timeout(), Duration::from_millis(25));
        assert_eq!(decoded.max_work_units, Some(4096));
        assert_eq!(decoded.decode_header().unwrap(), Some(header));
        assert_eq!(
            decoded.decode_table_schema().unwrap().as_ref(),
            schema.as_ref()
        );

        let estimates = vec![
            (RegionId::new(1024, 0), Some(3334)),
            (RegionId::new(1024, 2), None),
        ];
        let resp_bytes = BatchScanEstimateWireResponse::from_estimates(&estimates)
            .to_bytes()
            .expect("response serialize");
        let decoded_estimates =
            BatchScanEstimateWireResponse::decode_estimates(&resp_bytes).expect("response decode");
        assert_eq!(decoded_estimates, estimates);
    }

    #[test]
    fn wire_rejects_unknown_version() {
        let bad = br#"{"version":2,"table_id":1,"schema_ipc_bytes":"","region_ids":[],"substrait_plan":"","timeout_micros":1000}"#;
        assert!(BatchScanEstimateWireRequest::from_slice(bad).is_err());

        let bad_resp = br#"{"version":99,"estimates":[]}"#;
        assert!(BatchScanEstimateWireResponse::decode_estimates(bad_resp).is_err());
    }
}
