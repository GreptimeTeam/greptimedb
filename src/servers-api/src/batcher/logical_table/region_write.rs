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

use std::collections::HashMap;
use std::sync::Arc;

use api::v1::region::{
    BulkInsertRequest, RegionRequest, RegionRequestHeader, bulk_insert_request, region_request,
};
use api::v1::{ArrowIpc, PartitionExprVersion};
use arrow::array::UInt64Array;
use arrow::compute;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use catalog::CatalogManagerRef;
use common_grpc::error::Error as GrpcError;
use common_grpc::flight;
use common_query::WriteProgress;
use common_telemetry::tracing_context::TracingContext;
use operator::write_dispatcher::TrackedWrite;
use operator::write_dispatcher::WriteDispatcherRef;
use partition::manager::PartitionRuleManagerRef;
use partition::partition::PartitionRuleRef;
use snafu::ResultExt;
use store_api::metric_engine_consts::DATA_SCHEMA_TSID_COLUMN_NAME;
use store_api::storage::RegionId;
use table::metadata::{TableId, TableInfo, TableInfoRef};

use crate::error;
use crate::error::{Error, Result};
use crate::metrics;

#[derive(Clone)]
pub struct PhysicalTableMetadata {
    pub table_info: TableInfoRef,
    /// Mapping from column name to column id
    pub col_name_to_ids: Option<HashMap<String, u32>>,
}

#[async_trait]
pub trait PhysicalFlushCatalogProvider: Send + Sync {
    async fn physical_table(
        &self,
        catalog: &str,
        schema: &str,
        table_name: &str,
        query_ctx: &session::context::QueryContext,
    ) -> catalog::error::Result<Option<PhysicalTableMetadata>>;
}

/// Loads the physical partition rule and its expression versions.
#[async_trait]
pub trait PhysicalFlushPartitionProvider: Send + Sync {
    /// Loads a routing snapshot for the physical table.
    async fn find_table_partition_rule(
        &self,
        table_info: &TableInfo,
    ) -> partition::error::Result<(PartitionRuleRef, HashMap<u32, Option<u64>>)>;
}

/// Dispatches the region requests produced by a physical flush.
#[async_trait]
pub trait PhysicalFlushWriteDispatcher: Send + Sync {
    /// Dispatches one physical flush together, sharing routing refreshes across its writes,
    /// and reports the progress of each of the `inputs` requests that own the writes.
    ///
    /// Returns exactly `inputs` entries indexed by owner, with `WriteProgress::default()` for
    /// an owner that has no writes; the caller indexes the result by owner.
    async fn dispatch_tracked(
        &self,
        requests: Vec<TrackedWrite>,
        inputs: usize,
    ) -> Vec<WriteProgress>;
}

#[derive(Clone)]
pub(in crate::batcher::logical_table) struct CatalogManagerPhysicalFlushAdapter {
    pub(in crate::batcher::logical_table) catalog_manager: CatalogManagerRef,
}

#[async_trait]
impl PhysicalFlushCatalogProvider for CatalogManagerPhysicalFlushAdapter {
    async fn physical_table(
        &self,
        catalog: &str,
        schema: &str,
        table_name: &str,
        query_ctx: &session::context::QueryContext,
    ) -> catalog::error::Result<Option<PhysicalTableMetadata>> {
        self.catalog_manager
            .table(catalog, schema, table_name, Some(query_ctx))
            .await
            .map(|table| {
                table.map(|table| {
                    let table_info = table.table_info();
                    let name_to_ids = table_info.name_to_ids();
                    PhysicalTableMetadata {
                        table_info,
                        col_name_to_ids: name_to_ids,
                    }
                })
            })
    }
}

#[derive(Clone)]
pub(in crate::batcher::logical_table) struct PartitionManagerPhysicalFlushAdapter {
    pub(in crate::batcher::logical_table) partition_manager: PartitionRuleManagerRef,
}

#[async_trait]
impl PhysicalFlushPartitionProvider for PartitionManagerPhysicalFlushAdapter {
    async fn find_table_partition_rule(
        &self,
        table_info: &TableInfo,
    ) -> partition::error::Result<(PartitionRuleRef, HashMap<u32, Option<u64>>)> {
        self.partition_manager
            .find_table_partition_rule(table_info)
            .await
    }
}

/// Sends a physical flush through the shared write dispatcher.
#[derive(Clone)]
pub(crate) struct WriteDispatcherPhysicalFlushAdapter {
    pub(crate) write_dispatcher: WriteDispatcherRef,
}

#[async_trait]
impl PhysicalFlushWriteDispatcher for WriteDispatcherPhysicalFlushAdapter {
    async fn dispatch_tracked(
        &self,
        requests: Vec<TrackedWrite>,
        inputs: usize,
    ) -> Vec<WriteProgress> {
        self.write_dispatcher
            .dispatch_tracked(
                requests,
                inputs,
                Some(
                    &metrics::PENDING_ROWS_BATCH_FLUSH_STAGE_ELAPSED
                        .with_label_values(&["flush_write_region"]),
                ),
            )
            .await
    }
}

/// Arrow rows selected for one physical region.
pub(crate) struct PlannedRegionBatch {
    pub(crate) region_id: RegionId,
    pub(crate) batch: RecordBatch,
}

pub(in crate::batcher::logical_table) fn split_combined_batch_by_region(
    combined_batch: &RecordBatch,
    routing_tsids: Option<UInt64Array>,
    partition_rule: &dyn partition::partition::PartitionRule,
) -> Result<HashMap<u32, partition::partition::RegionMask>> {
    let _timer = metrics::PENDING_ROWS_BATCH_FLUSH_STAGE_ELAPSED
        .with_label_values(&["flush_physical_split_record_batch"])
        .start_timer();
    // The RPC payload already carries the TSIDs in its sparse keys. Only the
    // partition expressions need a separate column for the initial split.
    let routing_batch;
    let batch = if let Some(tsids) = routing_tsids {
        let mut fields = combined_batch.schema().fields().to_vec();
        fields.push(Arc::new(Field::new(
            DATA_SCHEMA_TSID_COLUMN_NAME,
            DataType::UInt64,
            false,
        )));
        let mut columns = combined_batch.columns().to_vec();
        columns.push(Arc::new(tsids));
        routing_batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
            .context(error::ArrowSnafu)?;
        &routing_batch
    } else {
        combined_batch
    };
    let map = partition_rule.split_record_batch(batch)?;
    Ok(map)
}

/// Selects the rows assigned to one physical region.
pub(crate) fn plan_region_batch(
    combined_batch: &RecordBatch,
    physical_table_id: TableId,
    region_number: u32,
    mask: &partition::partition::RegionMask,
) -> Result<Option<PlannedRegionBatch>> {
    if mask.select_none() {
        return Ok(None);
    }

    let region_batch = if mask.select_all() {
        combined_batch.clone()
    } else {
        let _timer = metrics::PENDING_ROWS_BATCH_FLUSH_STAGE_ELAPSED
            .with_label_values(&["flush_physical_filter_record_batch"])
            .start_timer();
        compute::filter_record_batch(combined_batch, mask.array()).context(error::ArrowSnafu)?
    };

    let row_count = region_batch.num_rows();
    if row_count == 0 {
        return Ok(None);
    }

    Ok(Some(PlannedRegionBatch {
        region_id: RegionId::new(physical_table_id, region_number),
        batch: region_batch,
    }))
}

/// Encodes a region batch with the partition version used to select its rows.
pub(crate) fn encode_region_write_request(
    planned: PlannedRegionBatch,
    skip_wal: bool,
    partition_versions: &HashMap<u32, Option<u64>>,
) -> Result<RegionRequest> {
    let region_id = planned.region_id;
    let (schema_bytes, data_header, payload) = {
        let _timer = metrics::PENDING_ROWS_BATCH_FLUSH_STAGE_ELAPSED
            .with_label_values(&["flush_physical_encode_ipc"])
            .start_timer();
        flight::record_batch_to_ipc(planned.batch).map_err(map_ipc_error)?
    };

    Ok(RegionRequest {
        header: Some(RegionRequestHeader {
            tracing_context: TracingContext::from_current_span().to_w3c(),
            ..Default::default()
        }),
        body: Some(region_request::Body::BulkInsert(BulkInsertRequest {
            skip_wal,
            region_id: region_id.as_u64(),
            partition_expr_version: partition_versions
                .get(&region_id.region_number())
                .copied()
                .flatten()
                .map(|value| PartitionExprVersion { value }),
            // Set aligned_schema_version to None so that datanode will check the batch schema again to see if any
            // column is missing.
            aligned_schema_version: None,
            body: Some(bulk_insert_request::Body::ArrowIpc(ArrowIpc {
                schema: schema_bytes,
                data_header,
                payload,
            })),
        })),
    })
}

pub(in crate::batcher::logical_table) fn map_ipc_error(error: GrpcError) -> Error {
    match error {
        GrpcError::NotSupported { feat } => Error::NotSupported { feat },
        GrpcError::InvalidFlightData { reason, .. } => Error::Internal { err_msg: reason },
        error => Error::Internal {
            err_msg: error.to_string(),
        },
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use api::region::RegionResponse;
    use api::v1::PartitionExprVersion;
    use api::v1::region::{InsertRequest, InsertRequests, RegionRequest, region_request};
    use arrow::array::{BinaryArray, TimestampMillisecondArray};
    use arrow::datatypes::{DataType as ArrowDataType, Field, Schema as ArrowSchema};
    use arrow::record_batch::RecordBatch;
    use common_meta::ddl::test_util::datanode_handler::DatanodeWatcher;
    use common_meta::test_util::MockDatanodeManager;
    use operator::test_util::{create_partition_rule_manager, prepare_mocked_backend};
    use operator::write_dispatcher::{TrackedWrite, WriteDispatcher};
    use store_api::storage::RegionId;

    use crate::batcher::logical_table::region_write::{
        PhysicalFlushWriteDispatcher, PlannedRegionBatch, WriteDispatcherPhysicalFlushAdapter,
        encode_region_write_request,
    };
    use crate::metrics;

    #[tokio::test]
    async fn test_tracked_dispatch_records_flush_write_region_metric() {
        let partitions = create_partition_rule_manager(prepare_mocked_backend().await).await;
        let (sender, _receiver) = tokio::sync::mpsc::channel(1);
        let handler = DatanodeWatcher::new(sender).with_handler(|_, _| Ok(RegionResponse::new(1)));
        let dispatcher = WriteDispatcherPhysicalFlushAdapter {
            write_dispatcher: Arc::new(WriteDispatcher::new(
                Arc::new(MockDatanodeManager::new(handler)),
                partitions,
            )),
        };
        let histogram = metrics::PENDING_ROWS_BATCH_FLUSH_STAGE_ELAPSED
            .with_label_values(&["flush_write_region"]);
        let before = histogram.get_sample_count();
        let progress = dispatcher
            .dispatch_tracked(
                vec![TrackedWrite {
                    request: RegionRequest {
                        body: Some(region_request::Body::Inserts(InsertRequests {
                            requests: vec![InsertRequest {
                                region_id: RegionId::new(1, 1).as_u64(),
                                ..Default::default()
                            }],
                        })),
                        ..Default::default()
                    },
                    owners: vec![0],
                }],
                1,
            )
            .await;

        assert_eq!(progress[0].affected_rows, 1);
        assert!(progress[0].error.is_none());
        assert_eq!(histogram.get_sample_count(), before + 1);
    }

    #[test]
    fn test_encode_region_write_request_builds_bulk_insert_request() {
        check_encode_region_write_request(false);
        check_encode_region_write_request(true);
    }

    fn check_encode_region_write_request(skip_wal: bool) {
        let planned_batch = PlannedRegionBatch {
            region_id: RegionId::new(1024, 1),
            batch: RecordBatch::try_new(
                Arc::new(ArrowSchema::new(vec![
                    Field::new("__primary_key", ArrowDataType::Binary, false),
                    Field::new(
                        "greptime_timestamp",
                        ArrowDataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, None),
                        false,
                    ),
                    Field::new("greptime_value", ArrowDataType::Float64, true),
                ])),
                vec![
                    Arc::new(BinaryArray::from(vec![b"k1".as_slice()])),
                    Arc::new(TimestampMillisecondArray::from(vec![1000_i64])),
                    Arc::new(arrow::array::Float64Array::from(vec![1.0_f64])),
                ],
            )
            .unwrap(),
        };
        let write =
            encode_region_write_request(planned_batch, skip_wal, &HashMap::from([(1, Some(7))]))
                .unwrap();

        let Some(region_request::Body::BulkInsert(request)) = &write.body else {
            panic!("expected bulk insert request");
        };
        assert_eq!(RegionId::new(1024, 1).as_u64(), request.region_id);
        assert_eq!(skip_wal, request.skip_wal);
        assert_eq!(
            Some(PartitionExprVersion { value: 7 }),
            request.partition_expr_version
        );
    }
}
