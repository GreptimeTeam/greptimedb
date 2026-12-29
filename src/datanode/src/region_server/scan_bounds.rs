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
    RegionScanBoundsEntry,
};
use common_telemetry::debug;
use query::dist_plan::{bucket_scan_bounds_allowed, query_context_has_read_fences};
use servers_api::error::SuspendedSnafu;
use session::context::QueryContext;
use snafu::ensure;
use store_api::region_engine::{FirstKeyRange, RegionScanBoundsRequest};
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

        // A hint is only asked for a column the caller declared and can carry one.
        let first_key_column_id = request
            .first_key_column()
            .map(|column| column.binding.column_id);
        // Flow's terminal region-watermark read never changes which rows a scan reads, so a
        // hint request may pass it; every other request keeps the stricter fence gate.
        let fenced = if first_key_column_id.is_some() {
            !bucket_scan_bounds_allowed(&query_ctx)
        } else {
            query_context_has_read_fences(&query_ctx)
        };
        if fenced {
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
                            first_key_range: None,
                        })
                        .collect(),
                    consumed_work_units: total_consumed,
                };
            }
            if region_id.table_id() != request.table_id || remaining_work_units == Some(0) {
                regions.push(RegionScanBoundsEntry {
                    region_id,
                    bounds: None,
                    first_key_range: None,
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
                            first_key_range: None,
                        });
                        continue;
                    }
                },
                None => {
                    regions.push(RegionScanBoundsEntry {
                        region_id,
                        bounds: None,
                        first_key_range: None,
                    });
                    continue;
                }
            };

            let engine_req = RegionScanBoundsRequest {
                expected_columns: expected_columns.clone(),
                filters: filters.clone(),
                deadline: Some(deadline),
                max_work_units: remaining_work_units,
                first_key_column_id,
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
                        first_key_range: outcome.first_key_range.filter(FirstKeyRange::is_valid),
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
                        first_key_range: None,
                    });
                }
            }
        }

        let mut response = BatchScanBoundsResponse {
            regions,
            consumed_work_units: total_consumed,
        };
        // Validity is per entry above; whether the caller can read a hint is per batch.
        response.retain_requested_hints(request.first_key_hint_data_type().as_ref());
        response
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
        let wire_request = BatchScanBoundsWireRequest::from_cmd(descriptor.cmd)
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
        let metadata = response.encode_flight_metadata();
        Ok(Response::new(FlightInfo::new().with_app_metadata(metadata)))
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use api::v1::Rows;
    use api::v1::SemanticType;
    use api::v1::helper::row;
    use api::v1::region::RegionRequestHeader;
    use api::v1::value::ValueData;
    use common_runtime::Runtime;
    use common_runtime::runtime::{BuilderBuild, RuntimeTrait};
    use datafusion_common::ScalarValue;
    use datatypes::arrow::datatypes::DataType;
    use mito2::config::MitoConfig;
    use mito2::test_util::{CreateRequestBuilder, TestEnv, flush_region, rows_schema};
    use query::options::{
        FLOW_INCREMENTAL_AFTER_SEQS, FLOW_INCREMENTAL_MODE, FLOW_RETURN_REGION_SEQ,
        FLOW_SINK_TABLE_ID,
    };
    use servers_api::grpc::FlightCompression;
    use servers_api::grpc::flight::FlightCraft;
    use store_api::region_engine::{ExpectedScanColumn, RegionScanBounds, ScanColumnBinding};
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

        let fetch = async |req: &BatchScanBoundsRequest| {
            let cmd = req.encode_flight_cmd().unwrap();
            let info = server
                .get_flight_info(Request::new(FlightDescriptor::new_cmd(cmd)))
                .await
                .unwrap()
                .into_inner();
            BatchScanBoundsResponse::decode_flight_metadata(info.app_metadata).unwrap()
        };
        let mut req =
            BatchScanBoundsRequest::empty_for_test(500, vec![region_id], Duration::from_secs(2));
        let decoded = fetch(&req).await;
        assert_eq!(decoded.regions.len(), 1);
        assert_eq!(decoded.regions[0].bounds.map(|b| b.max_rows), Some(2));
        assert!(decoded.regions[0].bounds.unwrap().scan_cost_bytes > 0);

        // A hinted column that the request never declared yields no hint and keeps the bound.
        req.first_key_column_id = Some(1);
        let hinted = fetch(&req).await;
        assert_eq!(hinted.regions[0].bounds, decoded.regions[0].bounds);
        assert_eq!(hinted.regions[0].first_key_range, None);

        // The snapshot fence must survive the Flight command round trip.
        let fenced_ctx = QueryContext::arc();
        fenced_ctx.set_snapshot(region_id.as_u64(), 1);
        req.header = Some(RegionRequestHeader {
            tracing_context: Default::default(),
            dbname: "public".to_string(),
            query_context: Some(fenced_ctx.as_ref().into()),
        });
        let fenced_resp = fetch(&req).await;
        assert_eq!(fenced_resp.regions[0].bounds, None::<RegionScanBounds>);

        // Unknown request wire versions are rejected cleanly before v1 schema decoding.
        let unknown_version_err = server
            .get_flight_info(Request::new(FlightDescriptor::new_cmd(
                // version = 2, payload = [0xff] (invalid in v1).
                vec![0x08, 0x02, 0x12, 0x01, 0xff],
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

    const TAG_COLUMN_ID: u32 = 0;

    fn tag_column() -> ExpectedScanColumn {
        ExpectedScanColumn {
            name: "tag_0".to_string(),
            binding: ScanColumnBinding {
                column_id: TAG_COLUMN_ID,
                semantic_type: SemanticType::Tag,
            },
            data_type: DataType::Utf8,
            is_nullable: true,
        }
    }

    fn utf8(text: &str) -> ScalarValue {
        ScalarValue::Utf8(Some(text.to_string()))
    }

    fn scan_bounds_header(ctx: &QueryContext) -> RegionRequestHeader {
        RegionRequestHeader {
            tracing_context: Default::default(),
            dbname: "public".to_string(),
            query_context: Some(ctx.into()),
        }
    }

    /// Flow's full-snapshot rounds send `flow.return_region_seq=true` and ask for bucket hints,
    /// so only a request binding a first key column may pass that terminal watermark.
    #[tokio::test]
    async fn test_flight_scan_bounds_admits_flow_terminal_watermark_only_with_a_bound_first_key() {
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

        let table_id = 501;
        let region_id = RegionId::new(table_id, 0);
        let create = CreateRequestBuilder::new()
            .table_dir("flow_terminal_hint")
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

        let fetch = async |request: &BatchScanBoundsRequest| {
            let cmd = request.encode_flight_cmd().unwrap();
            let info = server
                .get_flight_info(Request::new(FlightDescriptor::new_cmd(cmd)))
                .await
                .unwrap()
                .into_inner();
            BatchScanBoundsResponse::decode_flight_metadata(info.app_metadata).unwrap()
        };
        let header = |extensions: &[(&str, &str)]| {
            let mut ctx = QueryContext::arc().as_ref().clone();
            for (key, value) in extensions {
                ctx.set_extension(*key, *value);
            }
            scan_bounds_header(&ctx)
        };
        let hint_request = |header: RegionRequestHeader, first_key_column_id: Option<u32>| {
            let mut request = BatchScanBoundsRequest::empty_for_test(
                table_id,
                vec![region_id],
                Duration::from_secs(2),
            );
            request.header = Some(header);
            request.expected_columns = Arc::from(vec![tag_column()].into_boxed_slice());
            request.first_key_column_id = first_key_column_id;
            request
        };

        // Baseline: a request binding the tag as first key gets row bounds and its hint.
        let plain = fetch(&hint_request(header(&[]), Some(TAG_COLUMN_ID))).await;
        assert_eq!(
            plain.regions[0].bounds.map(|bounds| bounds.max_rows),
            Some(2)
        );
        assert_eq!(
            plain.regions[0].first_key_range,
            FirstKeyRange::new(utf8("a"), utf8("b"))
        );

        // Flow's terminal region-watermark read is not a read fence for that request.
        let terminal = fetch(&hint_request(
            header(&[(FLOW_RETURN_REGION_SEQ, "true")]),
            Some(TAG_COLUMN_ID),
        ))
        .await;
        assert_eq!(terminal.regions[0].bounds, plain.regions[0].bounds);
        assert_eq!(
            terminal.regions[0].first_key_range,
            plain.regions[0].first_key_range
        );

        // Without a valid first key column the terminal watermark keeps the old rejection.
        for first_key_column_id in [None, Some(TAG_COLUMN_ID + 1)] {
            let rejected = fetch(&hint_request(
                header(&[(FLOW_RETURN_REGION_SEQ, "true")]),
                first_key_column_id,
            ))
            .await;
            assert_eq!(
                rejected.regions[0].bounds, None::<RegionScanBounds>,
                "{first_key_column_id:?}"
            );
            assert_eq!(
                rejected.regions[0].first_key_range, None,
                "{first_key_column_id:?}"
            );
        }

        // Every other Flow context blocks even with a valid first key.
        for extensions in [
            vec![
                (FLOW_RETURN_REGION_SEQ, "true"),
                (FLOW_INCREMENTAL_MODE, "memtable_only"),
                (FLOW_INCREMENTAL_AFTER_SEQS, r#"{"501":7}"#),
            ],
            vec![
                (FLOW_RETURN_REGION_SEQ, "true"),
                (FLOW_SINK_TABLE_ID, "501"),
            ],
            vec![
                (FLOW_RETURN_REGION_SEQ, "true"),
                (FLOW_INCREMENTAL_MODE, "not_a_flow_mode"),
            ],
            vec![(FLOW_RETURN_REGION_SEQ, "false")],
        ] {
            let rejected = fetch(&hint_request(header(&extensions), Some(TAG_COLUMN_ID))).await;
            assert_eq!(
                rejected.regions[0].bounds, None::<RegionScanBounds>,
                "{extensions:?}"
            );
            assert_eq!(rejected.regions[0].first_key_range, None, "{extensions:?}");
        }

        // A snapshot fence stays a read fence even with a valid first key.
        let snap_ctx = QueryContext::arc().as_ref().clone();
        snap_ctx.set_snapshot(region_id.as_u64(), 1);
        let snapshotted = fetch(&hint_request(
            scan_bounds_header(&snap_ctx),
            Some(TAG_COLUMN_ID),
        ))
        .await;
        assert_eq!(snapshotted.regions[0].bounds, None::<RegionScanBounds>);
        assert_eq!(snapshotted.regions[0].first_key_range, None);

        server.stop().await.unwrap();
    }
}
