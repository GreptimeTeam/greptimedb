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

//! Memory-only batch region `scan_bounds` handler on [`RegionServer`].

use std::sync::Arc;
use std::time::Instant;

use arrow_flight::flight_descriptor::DescriptorType;
use arrow_flight::{FlightDescriptor, FlightInfo};
use common_query::request::{
    BatchScanBoundsRequest, BatchScanBoundsResponse, BatchScanBoundsWireRequest,
    BatchScanBoundsWireResponse, RegionScanBoundsEntry,
};
use common_telemetry::debug;
use query::dist_plan::query_context_has_read_fences;
use servers_api::error::SuspendedSnafu;
use session::context::QueryContext;
use snafu::ensure;
use store_api::region_engine::RegionScanBoundsRequest;
use tonic::{Response, Result as TonicResult, Status as TonicStatus};

use crate::region_server::{RegionEngineWithStatus, RegionServer};

impl RegionServer {
    /// Inspects memory-only conservative scan upper bounds for a batch of local regions.
    ///
    /// Never acquires the query execution parallelism semaphore (`self.inner.parallelism`),
    /// never performs disk or object-store I/O, and degrades unavailable or fenced regions
    /// to `bounds = None`.
    pub async fn handle_scan_bounds(
        &self,
        request: BatchScanBoundsRequest,
    ) -> BatchScanBoundsResponse {
        let fallback = || BatchScanBoundsResponse::unknown_for_regions(&request.region_ids);
        let deadline = request.deadline;
        if self.is_suspended() || request.region_ids.is_empty() || Instant::now() >= deadline {
            return fallback();
        }

        let query_ctx = match request
            .header
            .as_ref()
            .map(QueryContext::try_from)
            .transpose()
        {
            Ok(Some(ctx)) => Arc::new(ctx),
            Ok(None) => QueryContext::arc(),
            Err(err) => {
                debug!(
                    "Batch scan_bounds rejected invalid QueryContext header: {}",
                    err
                );
                return fallback();
            }
        };

        if query_context_has_read_fences(&query_ctx) {
            return fallback();
        }

        let expected_columns = request.expected_columns.to_vec();
        let filters = request.filters.to_vec();
        let mut remaining_work_units = request.max_work_units;
        let mut total_consumed = 0usize;
        let mut regions = Vec::with_capacity(request.region_ids.len());

        for &region_id in &request.region_ids {
            if Instant::now() >= deadline {
                return BatchScanBoundsResponse {
                    regions: request
                        .region_ids
                        .iter()
                        .copied()
                        .map(|id| RegionScanBoundsEntry {
                            region_id: id,
                            bounds: None,
                        })
                        .collect(),
                    consumed_work_units: total_consumed,
                };
            }
            if region_id.table_id() != request.table_id || remaining_work_units == Some(0) {
                regions.push(RegionScanBoundsEntry {
                    region_id,
                    bounds: None,
                });
                continue;
            }

            let engine = match self.inner.region_map.get(&region_id) {
                Some(entry) => match entry.value() {
                    RegionEngineWithStatus::Ready(engine) => engine.clone(),
                    RegionEngineWithStatus::Registering(_)
                    | RegionEngineWithStatus::Deregistering(_) => {
                        regions.push(RegionScanBoundsEntry {
                            region_id,
                            bounds: None,
                        });
                        continue;
                    }
                },
                None => {
                    regions.push(RegionScanBoundsEntry {
                        region_id,
                        bounds: None,
                    });
                    continue;
                }
            };

            let engine_req = RegionScanBoundsRequest {
                expected_columns: expected_columns.clone(),
                filters: filters.clone(),
                deadline: Some(deadline),
                max_work_units: remaining_work_units,
            };
            match engine.scan_bounds(region_id, &engine_req).await {
                Ok(outcome) => {
                    total_consumed = total_consumed.saturating_add(outcome.consumed_work_units);
                    if let Some(rem) = &mut remaining_work_units {
                        *rem = rem.saturating_sub(outcome.consumed_work_units.max(1));
                    }
                    regions.push(RegionScanBoundsEntry {
                        region_id,
                        bounds: outcome.bounds,
                    });
                }
                Err(err) => {
                    debug!(
                        "Region {} scan_bounds failed, degrading to None: {}",
                        region_id, err
                    );
                    if let Some(rem) = &mut remaining_work_units {
                        *rem = rem.saturating_sub(1);
                    }
                    total_consumed = total_consumed.saturating_add(1);
                    regions.push(RegionScanBoundsEntry {
                        region_id,
                        bounds: None,
                    });
                }
            }
        }

        BatchScanBoundsResponse {
            regions,
            consumed_work_units: total_consumed,
        }
    }

    pub(crate) async fn handle_flight_scan_bounds(
        &self,
        descriptor: FlightDescriptor,
    ) -> TonicResult<Response<FlightInfo>> {
        ensure!(!self.is_suspended(), SuspendedSnafu);

        if descriptor.r#type != DescriptorType::Cmd as i32 {
            return Err(TonicStatus::invalid_argument(
                "Expected Cmd FlightDescriptor for batch scan_bounds",
            ));
        }

        let received_at = Instant::now();
        let wire_request = BatchScanBoundsWireRequest::from_slice(descriptor.cmd.as_ref())
            .map_err(TonicStatus::invalid_argument)?;
        let fallback_regions: Vec<_> = wire_request
            .region_ids
            .iter()
            .copied()
            .map(store_api::storage::RegionId::from_u64)
            .collect();
        let response = match wire_request.into_request(received_at) {
            Ok(request) => self.handle_scan_bounds(request).await,
            Err(err) => {
                debug!("Flight batch scan_bounds degraded on wire decode: {}", err);
                BatchScanBoundsResponse::unknown_for_regions(&fallback_regions)
            }
        };
        let wire_response = BatchScanBoundsWireResponse::from_response(&response);
        let metadata = wire_response.to_bytes().map_err(TonicStatus::internal)?;
        Ok(Response::new(FlightInfo::new().with_app_metadata(metadata)))
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use api::v1::Rows;
    use api::v1::helper::row;
    use api::v1::region::RegionRequestHeader;
    use api::v1::value::ValueData;
    use common_runtime::Runtime;
    use common_runtime::runtime::{BuilderBuild, RuntimeTrait};
    use mito2::config::MitoConfig;
    use mito2::test_util::{CreateRequestBuilder, TestEnv, flush_region, rows_schema};
    use servers_api::grpc::FlightCompression;
    use servers_api::grpc::flight::FlightCraft;
    use store_api::region_engine::RegionScanBounds;
    use store_api::region_request::{RegionPutRequest, RegionRequest};
    use store_api::storage::RegionId;
    use tonic::Request;

    use super::*;
    use crate::event_listener::NoopRegionServerEventListener;
    use crate::region_server::DummyTableProviderFactory;
    use crate::tests::MockQueryEngine;

    #[tokio::test]
    async fn test_flight_scan_bounds_bypasses_query_parallelism_and_honors_read_fences() {
        let mut env = TestEnv::new().await;
        let mito = env.create_engine(MitoConfig::default()).await;

        let mut server = RegionServer::with_table_provider(
            Arc::new(MockQueryEngine),
            Runtime::builder().build().unwrap(),
            Box::new(NoopRegionServerEventListener),
            Arc::new(DummyTableProviderFactory),
            1,
            Duration::from_millis(1),
            FlightCompression::default(),
        );
        server.register_engine(Arc::new(mito.clone()));

        let region_id = RegionId::new(500, 0);
        let create = CreateRequestBuilder::new()
            .insert_option("append_mode", "true")
            .build();
        let schema = rows_schema(&create);
        server
            .handle_request(region_id, RegionRequest::Create(create))
            .await
            .unwrap();
        server
            .handle_request(
                region_id,
                RegionRequest::Put(RegionPutRequest {
                    skip_wal: false,
                    rows: Rows {
                        schema,
                        rows: vec![
                            row(vec![
                                ValueData::StringValue("a".to_string()),
                                ValueData::F64Value(1.0),
                                ValueData::TimestampMillisecondValue(10),
                            ]),
                            row(vec![
                                ValueData::StringValue("b".to_string()),
                                ValueData::F64Value(2.0),
                                ValueData::TimestampMillisecondValue(20),
                            ]),
                        ],
                    },
                    hint: None,
                    partition_expr_version: None,
                }),
            )
            .await
            .unwrap();
        flush_region(&mito, region_id, Some(10)).await;

        // Exhaust all query execution parallelism permits; get_flight_info must still succeed immediately!
        let _held_permit = server
            .inner
            .parallelism
            .as_ref()
            .unwrap()
            .semaphore
            .acquire()
            .await
            .unwrap();

        let req =
            BatchScanBoundsRequest::empty_for_test(500, vec![region_id], Duration::from_secs(2));
        let wire_bytes = BatchScanBoundsWireRequest::try_from_request(&req)
            .unwrap()
            .to_bytes()
            .unwrap();
        let flight_info = server
            .get_flight_info(Request::new(FlightDescriptor::new_cmd(wire_bytes)))
            .await
            .unwrap()
            .into_inner();
        let decoded =
            BatchScanBoundsWireResponse::decode_response(&flight_info.app_metadata).unwrap();
        assert_eq!(decoded.regions.len(), 1);
        assert_eq!(decoded.regions[0].bounds.map(|b| b.max_rows), Some(2));
        assert!(decoded.regions[0].bounds.unwrap().scan_cost_bytes > 0);

        // Snapshot fence in header degrades to None bounds.
        let fenced_ctx = QueryContext::arc();
        fenced_ctx.set_snapshot(region_id.as_u64(), 1);
        let mut fenced_req =
            BatchScanBoundsRequest::empty_for_test(500, vec![region_id], Duration::from_secs(2));
        fenced_req.header = Some(RegionRequestHeader {
            tracing_context: Default::default(),
            dbname: "public".to_string(),
            query_context: Some(fenced_ctx.as_ref().clone().into()),
        });
        let fenced_resp = server.handle_scan_bounds(fenced_req).await;
        assert_eq!(fenced_resp.regions[0].bounds, None::<RegionScanBounds>);

        // Unknown request wire versions are rejected cleanly before v1 schema decoding.
        let unknown_version_err = server
            .get_flight_info(Request::new(FlightDescriptor::new_cmd(
                br#"{"version":2,"future_field":true}"#.to_vec(),
            )))
            .await
            .unwrap_err();
        assert_eq!(unknown_version_err.code(), tonic::Code::InvalidArgument);
        assert!(
            unknown_version_err
                .message()
                .contains("Unsupported batch scan bounds request wire version: 2"),
            "{}",
            unknown_version_err.message()
        );

        server.stop().await.unwrap();
    }
}
