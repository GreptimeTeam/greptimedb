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

use std::sync::{Arc, Weak};

pub use catalog_api::information_schema::flow_statistics::{
    EXECUTION_COUNT, FAILURE_COUNT, FALLBACK_COUNT, FLOW_ID, FLOW_NAME, LAST_AFFECTED_ROWS,
    LAST_DURATION_MS, LAST_ERROR_CODE, LAST_ERROR_MESSAGE, LAST_ERROR_STAGE, LAST_ERROR_TIME,
    LAST_EXECUTION_TIME, LAST_FINISH_TIME, LAST_SCHEDULED_TIME, LAST_START_TIME, LAST_SUCCESS_TIME,
    SKIPPED_COUNT, START_TIME, STATE_SIZE, STATUS, SUCCESS_COUNT, TRIGGER_TYPE, UPTIME_SECONDS,
};
use common_catalog::consts::INFORMATION_SCHEMA_FLOW_STATISTICS_TABLE_ID;
use common_error::ext::BoxedError;
use common_meta::key::FlowId;
use common_meta::key::flow::FlowMetadataManager;
use common_meta::key::flow::flow_state::{FlowExecutionStat, FlowStat};
use common_recordbatch::adapter::RecordBatchStreamAdapter;
use common_recordbatch::{DfSendableRecordBatchStream, RecordBatch, SendableRecordBatchStream};
use common_time::util::current_time_millis;
use datafusion::execution::TaskContext;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter as DfRecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::PartitionStream as DfPartitionStream;
use datatypes::prelude::ConcreteDataType as CDT;
use datatypes::scalars::ScalarVectorBuilder;
use datatypes::schema::{ColumnSchema, Schema, SchemaRef};
use datatypes::timestamp::TimestampMillisecond;
use datatypes::value::Value;
use datatypes::vectors::{
    Int64VectorBuilder, StringVectorBuilder, TimestampMillisecondVectorBuilder,
    UInt32VectorBuilder, UInt64VectorBuilder, VectorRef,
};
use futures::TryStreamExt;
use snafu::ResultExt;
use store_api::storage::{ScanRequest, TableId};

use crate::CatalogManager;
use crate::error::{CreateRecordBatchSnafu, InternalSnafu, ListFlowsSnafu, Result};
use crate::information_schema::{FLOW_STATISTICS, Predicates};
use crate::system_schema::SystemTable;
use crate::system_schema::information_schema::{InformationSchemaTableScope, InformationTable};
use crate::system_schema::utils;

const INIT_CAPACITY: usize = 42;

/// The status reported for a flow that has not reported an execution summary
/// yet.
const UNKNOWN_STATUS: &str = "UNKNOWN";

/// The `information_schema.flow_statistics` provides runtime statistics about flows.
#[derive(Debug)]
pub(super) struct InformationSchemaFlowStatistics {
    schema: SchemaRef,
    catalog_name: String,
    catalog_manager: Weak<dyn CatalogManager>,
    flow_metadata_manager: Arc<FlowMetadataManager>,
}

impl InformationSchemaFlowStatistics {
    pub(super) fn new(
        catalog_name: String,
        catalog_manager: Weak<dyn CatalogManager>,
        flow_metadata_manager: Arc<FlowMetadataManager>,
    ) -> Self {
        Self {
            schema: Self::schema(),
            catalog_name,
            catalog_manager,
            flow_metadata_manager,
        }
    }

    pub(crate) fn schema() -> SchemaRef {
        Arc::new(Schema::new(
            vec![
                (FLOW_ID, CDT::uint32_datatype(), false),
                (FLOW_NAME, CDT::string_datatype(), false),
                (START_TIME, CDT::timestamp_millisecond_datatype(), true),
                (
                    LAST_EXECUTION_TIME,
                    CDT::timestamp_millisecond_datatype(),
                    true,
                ),
                (UPTIME_SECONDS, CDT::int64_datatype(), true),
                (STATE_SIZE, CDT::uint64_datatype(), true),
                (STATUS, CDT::string_datatype(), false),
                (TRIGGER_TYPE, CDT::string_datatype(), true),
                (
                    LAST_SCHEDULED_TIME,
                    CDT::timestamp_millisecond_datatype(),
                    true,
                ),
                (LAST_START_TIME, CDT::timestamp_millisecond_datatype(), true),
                (
                    LAST_FINISH_TIME,
                    CDT::timestamp_millisecond_datatype(),
                    true,
                ),
                (
                    LAST_SUCCESS_TIME,
                    CDT::timestamp_millisecond_datatype(),
                    true,
                ),
                (LAST_ERROR_TIME, CDT::timestamp_millisecond_datatype(), true),
                (LAST_DURATION_MS, CDT::uint64_datatype(), true),
                (LAST_AFFECTED_ROWS, CDT::uint64_datatype(), true),
                (LAST_ERROR_CODE, CDT::uint32_datatype(), true),
                (LAST_ERROR_STAGE, CDT::string_datatype(), true),
                (LAST_ERROR_MESSAGE, CDT::string_datatype(), true),
                (EXECUTION_COUNT, CDT::uint64_datatype(), true),
                (SUCCESS_COUNT, CDT::uint64_datatype(), true),
                (FAILURE_COUNT, CDT::uint64_datatype(), true),
                (SKIPPED_COUNT, CDT::uint64_datatype(), true),
                (FALLBACK_COUNT, CDT::uint64_datatype(), true),
            ]
            .into_iter()
            .map(|(name, ty, nullable)| ColumnSchema::new(name, ty, nullable))
            .collect(),
        ))
    }

    fn builder(&self) -> InformationSchemaFlowStatisticsBuilder {
        InformationSchemaFlowStatisticsBuilder::new(
            self.schema.clone(),
            self.catalog_name.clone(),
            self.catalog_manager.clone(),
            &self.flow_metadata_manager,
        )
    }
}

impl InformationTable for InformationSchemaFlowStatistics {
    fn scope(&self) -> InformationSchemaTableScope {
        InformationSchemaTableScope::Catalog
    }
}

impl SystemTable for InformationSchemaFlowStatistics {
    fn table_id(&self) -> TableId {
        INFORMATION_SCHEMA_FLOW_STATISTICS_TABLE_ID
    }

    fn table_name(&self) -> &'static str {
        FLOW_STATISTICS
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn to_stream(&self, request: ScanRequest) -> Result<SendableRecordBatchStream> {
        let schema = self.schema.arrow_schema().clone();
        let mut builder = self.builder();
        let stream = Box::pin(DfRecordBatchStreamAdapter::new(
            schema,
            futures::stream::once(async move {
                builder
                    .make_flow_statistics(Some(request))
                    .await
                    .map(|x| x.into_df_record_batch())
                    .map_err(|err| datafusion::error::DataFusionError::External(Box::new(err)))
            }),
        ));
        Ok(Box::pin(
            RecordBatchStreamAdapter::try_new(stream)
                .map_err(BoxedError::new)
                .context(InternalSnafu)?,
        ))
    }
}

/// Builds the `information_schema.flow_statistics` table row by row.
struct InformationSchemaFlowStatisticsBuilder {
    schema: SchemaRef,
    catalog_name: String,
    catalog_manager: Weak<dyn CatalogManager>,
    flow_metadata_manager: Arc<FlowMetadataManager>,

    flow_ids: UInt32VectorBuilder,
    flow_names: StringVectorBuilder,
    start_times: TimestampMillisecondVectorBuilder,
    last_execution_times: TimestampMillisecondVectorBuilder,
    uptime_seconds: Int64VectorBuilder,
    state_sizes: UInt64VectorBuilder,
    statuses: StringVectorBuilder,
    trigger_types: StringVectorBuilder,
    last_scheduled_times: TimestampMillisecondVectorBuilder,
    last_start_times: TimestampMillisecondVectorBuilder,
    last_finish_times: TimestampMillisecondVectorBuilder,
    last_success_times: TimestampMillisecondVectorBuilder,
    last_error_times: TimestampMillisecondVectorBuilder,
    last_duration_ms: UInt64VectorBuilder,
    last_affected_rows: UInt64VectorBuilder,
    last_error_codes: UInt32VectorBuilder,
    last_error_stages: StringVectorBuilder,
    last_error_messages: StringVectorBuilder,
    execution_counts: UInt64VectorBuilder,
    success_counts: UInt64VectorBuilder,
    failure_counts: UInt64VectorBuilder,
    skipped_counts: UInt64VectorBuilder,
    fallback_counts: UInt64VectorBuilder,
}

impl InformationSchemaFlowStatisticsBuilder {
    fn new(
        schema: SchemaRef,
        catalog_name: String,
        catalog_manager: Weak<dyn CatalogManager>,
        flow_metadata_manager: &Arc<FlowMetadataManager>,
    ) -> Self {
        Self {
            schema,
            catalog_name,
            catalog_manager,
            flow_metadata_manager: flow_metadata_manager.clone(),

            flow_ids: UInt32VectorBuilder::with_capacity(INIT_CAPACITY),
            flow_names: StringVectorBuilder::with_capacity(INIT_CAPACITY),
            start_times: TimestampMillisecondVectorBuilder::with_capacity(INIT_CAPACITY),
            last_execution_times: TimestampMillisecondVectorBuilder::with_capacity(INIT_CAPACITY),
            uptime_seconds: Int64VectorBuilder::with_capacity(INIT_CAPACITY),
            state_sizes: UInt64VectorBuilder::with_capacity(INIT_CAPACITY),
            statuses: StringVectorBuilder::with_capacity(INIT_CAPACITY),
            trigger_types: StringVectorBuilder::with_capacity(INIT_CAPACITY),
            last_scheduled_times: TimestampMillisecondVectorBuilder::with_capacity(INIT_CAPACITY),
            last_start_times: TimestampMillisecondVectorBuilder::with_capacity(INIT_CAPACITY),
            last_finish_times: TimestampMillisecondVectorBuilder::with_capacity(INIT_CAPACITY),
            last_success_times: TimestampMillisecondVectorBuilder::with_capacity(INIT_CAPACITY),
            last_error_times: TimestampMillisecondVectorBuilder::with_capacity(INIT_CAPACITY),
            last_duration_ms: UInt64VectorBuilder::with_capacity(INIT_CAPACITY),
            last_affected_rows: UInt64VectorBuilder::with_capacity(INIT_CAPACITY),
            last_error_codes: UInt32VectorBuilder::with_capacity(INIT_CAPACITY),
            last_error_stages: StringVectorBuilder::with_capacity(INIT_CAPACITY),
            last_error_messages: StringVectorBuilder::with_capacity(INIT_CAPACITY),
            execution_counts: UInt64VectorBuilder::with_capacity(INIT_CAPACITY),
            success_counts: UInt64VectorBuilder::with_capacity(INIT_CAPACITY),
            failure_counts: UInt64VectorBuilder::with_capacity(INIT_CAPACITY),
            skipped_counts: UInt64VectorBuilder::with_capacity(INIT_CAPACITY),
            fallback_counts: UInt64VectorBuilder::with_capacity(INIT_CAPACITY),
        }
    }

    /// Construct the `information_schema.flow_statistics` virtual table.
    async fn make_flow_statistics(&mut self, request: Option<ScanRequest>) -> Result<RecordBatch> {
        let catalog_name = self.catalog_name.clone();
        let predicates = Predicates::from_scan_request(&request);

        let flow_info_manager = self.flow_metadata_manager.clone();

        let mut stream = flow_info_manager
            .flow_name_manager()
            .flow_names(&catalog_name)
            .await;

        let flow_stat = {
            let information_extension = utils::information_extension(&self.catalog_manager)?;
            information_extension.flow_stats().await?
        };

        let now = current_time_millis();

        while let Some((flow_name, flow_id)) = stream
            .try_next()
            .await
            .map_err(BoxedError::new)
            .context(ListFlowsSnafu {
                catalog: &catalog_name,
            })?
        {
            self.add_flow_statistic(&predicates, flow_id.flow_id(), &flow_name, &flow_stat, now);
        }

        self.finish()
    }

    fn add_flow_statistic(
        &mut self,
        predicates: &Predicates,
        flow_id: FlowId,
        flow_name: &str,
        flow_stat: &Option<FlowStat>,
        now: i64,
    ) {
        let row = [
            (FLOW_ID, &Value::from(flow_id)),
            (FLOW_NAME, &Value::from(flow_name.to_string())),
        ];
        if !predicates.eval(&row) {
            return;
        }

        let start_time = flow_stat
            .as_ref()
            .and_then(|stat| stat.start_time_map.get(&flow_id).copied());

        self.flow_ids.push(Some(flow_id));
        self.flow_names.push(Some(flow_name));
        self.start_times
            .push(start_time.map(TimestampMillisecond::new));
        self.last_execution_times
            .push(flow_stat.as_ref().and_then(|stat| {
                stat.last_exec_time_map
                    .get(&flow_id)
                    .map(|v| TimestampMillisecond::new(*v))
            }));
        self.uptime_seconds
            .push(start_time.map(|start| ((now - start) / 1000).max(0)));
        self.state_sizes.push(
            flow_stat
                .as_ref()
                .and_then(|stat| stat.state_size.get(&flow_id).map(|v| *v as u64)),
        );
        self.push_execution(
            flow_stat
                .as_ref()
                .and_then(|stat| stat.execution.get(&flow_id)),
        );
    }

    /// Appends the runtime execution diagnostics of one flow.
    ///
    /// A flow that has not reported an execution summary reports `UNKNOWN` as
    /// its status and `NULL` in every other diagnostic column, so a missing
    /// summary stays distinguishable from zero counters.
    fn push_execution(&mut self, execution: Option<&FlowExecutionStat>) {
        self.statuses.push(Some(
            execution.map_or(UNKNOWN_STATUS, |exec| exec.status.as_str()),
        ));
        self.trigger_types
            .push(execution.and_then(|exec| exec.trigger_type.as_deref()));
        push_timestamp_ms(
            &mut self.last_scheduled_times,
            execution.and_then(|exec| exec.last_scheduled_time),
        );
        push_timestamp_ms(
            &mut self.last_start_times,
            execution.and_then(|exec| exec.last_start_time),
        );
        push_timestamp_ms(
            &mut self.last_finish_times,
            execution.and_then(|exec| exec.last_finish_time),
        );
        push_timestamp_ms(
            &mut self.last_success_times,
            execution.and_then(|exec| exec.last_success_time),
        );
        push_timestamp_ms(
            &mut self.last_error_times,
            execution.and_then(|exec| exec.last_error_time),
        );
        self.last_duration_ms
            .push(execution.and_then(|exec| exec.last_duration_ms));
        self.last_affected_rows
            .push(execution.and_then(|exec| exec.last_affected_rows));
        self.last_error_codes
            .push(execution.and_then(|exec| exec.last_error_code));
        self.last_error_stages
            .push(execution.and_then(|exec| exec.last_error_stage.as_deref()));
        self.last_error_messages
            .push(execution.and_then(|exec| exec.last_error_message.as_deref()));
        self.execution_counts
            .push(execution.map(|exec| exec.execution_count));
        self.success_counts
            .push(execution.map(|exec| exec.success_count));
        self.failure_counts
            .push(execution.map(|exec| exec.failure_count));
        self.skipped_counts
            .push(execution.map(|exec| exec.skipped_count));
        self.fallback_counts
            .push(execution.map(|exec| exec.fallback_count));
    }

    fn finish(&mut self) -> Result<RecordBatch> {
        let columns: Vec<VectorRef> = vec![
            Arc::new(self.flow_ids.finish()),
            Arc::new(self.flow_names.finish()),
            Arc::new(self.start_times.finish()),
            Arc::new(self.last_execution_times.finish()),
            Arc::new(self.uptime_seconds.finish()),
            Arc::new(self.state_sizes.finish()),
            Arc::new(self.statuses.finish()),
            Arc::new(self.trigger_types.finish()),
            Arc::new(self.last_scheduled_times.finish()),
            Arc::new(self.last_start_times.finish()),
            Arc::new(self.last_finish_times.finish()),
            Arc::new(self.last_success_times.finish()),
            Arc::new(self.last_error_times.finish()),
            Arc::new(self.last_duration_ms.finish()),
            Arc::new(self.last_affected_rows.finish()),
            Arc::new(self.last_error_codes.finish()),
            Arc::new(self.last_error_stages.finish()),
            Arc::new(self.last_error_messages.finish()),
            Arc::new(self.execution_counts.finish()),
            Arc::new(self.success_counts.finish()),
            Arc::new(self.failure_counts.finish()),
            Arc::new(self.skipped_counts.finish()),
            Arc::new(self.fallback_counts.finish()),
        ];
        RecordBatch::new(self.schema.clone(), columns).context(CreateRecordBatchSnafu)
    }
}

/// Pushes a Unix millisecond timestamp into a timestamp vector builder.
fn push_timestamp_ms(builder: &mut TimestampMillisecondVectorBuilder, millis: Option<i64>) {
    builder.push(millis.map(TimestampMillisecond::new));
}

impl DfPartitionStream for InformationSchemaFlowStatistics {
    fn schema(&self) -> &arrow_schema::SchemaRef {
        self.schema.arrow_schema()
    }

    fn execute(&self, _: Arc<TaskContext>) -> DfSendableRecordBatchStream {
        let schema: Arc<arrow_schema::Schema> = self.schema.arrow_schema().clone();
        let mut builder = self.builder();
        Box::pin(DfRecordBatchStreamAdapter::new(
            schema,
            futures::stream::once(async move {
                builder
                    .make_flow_statistics(None)
                    .await
                    .map(|x| x.into_df_record_batch())
                    .map_err(Into::into)
            }),
        ))
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{Array, ArrayRef};
    use common_meta::kv_backend::{KvBackendRef, memory::MemoryKvBackend};
    use datatypes::arrow_array::{
        int_array_value_at_index, string_array_value_at_index, timestamp_array_value,
    };

    use super::*;
    use crate::memory::MemoryCatalogManager;

    const NOW: i64 = 1_700_000_100_000;

    fn column_of<'a>(batch: &'a RecordBatch, name: &str) -> &'a ArrayRef {
        let index = batch
            .schema
            .column_schemas()
            .iter()
            .position(|column| column.name == name)
            .unwrap_or_else(|| panic!("column {name} not found"));
        batch.column(index)
    }

    fn text<'a>(batch: &'a RecordBatch, row: usize, name: &str) -> Option<&'a str> {
        string_array_value_at_index(column_of(batch, name), row)
    }

    fn number(batch: &RecordBatch, row: usize, name: &str) -> Option<i64> {
        int_array_value_at_index(column_of(batch, name), row)
    }

    fn millis(batch: &RecordBatch, row: usize, name: &str) -> Option<i64> {
        let array = column_of(batch, name);
        (!array.is_null(row)).then(|| timestamp_array_value(array, row).value())
    }

    #[test]
    fn test_rows_report_execution_summary_or_unknown() {
        let mut flow_stat = FlowStat::default();
        flow_stat.execution.insert(
            1,
            FlowExecutionStat {
                status: "FAILED".to_string(),
                running_until_ms: None,
                trigger_type: Some("SCHEDULED".to_string()),
                last_scheduled_time: Some(1_700_000_000_000),
                last_start_time: Some(1_700_000_000_100),
                last_finish_time: Some(1_700_000_001_300),
                last_success_time: Some(1_699_999_999_000),
                last_error_time: Some(1_700_000_001_300),
                last_duration_ms: Some(1_200),
                last_affected_rows: None,
                last_error_code: Some(7),
                last_error_stage: Some("execute".to_string()),
                last_error_message: Some("boom".to_string()),
                execution_count: 10,
                success_count: 7,
                failure_count: 1,
                skipped_count: 2,
                fallback_count: 3,
            },
        );

        let kv_backend: KvBackendRef = Arc::new(MemoryKvBackend::default());
        let catalog_manager: Arc<dyn CatalogManager> = MemoryCatalogManager::with_default_setup();
        let mut builder = InformationSchemaFlowStatistics::new(
            "greptime".to_string(),
            Arc::downgrade(&catalog_manager),
            Arc::new(FlowMetadataManager::new(kv_backend)),
        )
        .builder();
        let predicates = Predicates::from_scan_request(&None);
        builder.add_flow_statistic(&predicates, 1, "reported", &Some(flow_stat), NOW);
        builder.add_flow_statistic(&predicates, 2, "silent", &None, NOW);
        let batch = builder.finish().unwrap();

        // A flow that reported an execution summary.
        assert_eq!(Some("FAILED"), text(&batch, 0, STATUS));
        assert_eq!(Some("SCHEDULED"), text(&batch, 0, TRIGGER_TYPE));
        assert_eq!(
            Some(1_700_000_000_000),
            millis(&batch, 0, LAST_SCHEDULED_TIME)
        );
        assert_eq!(
            Some(1_699_999_999_000),
            millis(&batch, 0, LAST_SUCCESS_TIME)
        );
        assert_eq!(Some(1_700_000_001_300), millis(&batch, 0, LAST_ERROR_TIME));
        assert_eq!(Some(1_200), number(&batch, 0, LAST_DURATION_MS));
        assert_eq!(None, number(&batch, 0, LAST_AFFECTED_ROWS));
        assert_eq!(Some(7), number(&batch, 0, LAST_ERROR_CODE));
        assert_eq!(Some("execute"), text(&batch, 0, LAST_ERROR_STAGE));
        assert_eq!(Some("boom"), text(&batch, 0, LAST_ERROR_MESSAGE));
        assert_eq!(Some(10), number(&batch, 0, EXECUTION_COUNT));
        assert_eq!(Some(1), number(&batch, 0, FAILURE_COUNT));
        assert_eq!(Some(3), number(&batch, 0, FALLBACK_COUNT));

        // A flow without a summary is `UNKNOWN` with NULL diagnostics, so an
        // absent summary never looks like zero counters.
        assert_eq!(Some(UNKNOWN_STATUS), text(&batch, 1, STATUS));
        for name in [
            LAST_SCHEDULED_TIME,
            LAST_START_TIME,
            LAST_FINISH_TIME,
            LAST_SUCCESS_TIME,
            LAST_ERROR_TIME,
        ] {
            assert_eq!(None, millis(&batch, 1, name), "column {name}");
        }
        for name in [
            TRIGGER_TYPE,
            LAST_DURATION_MS,
            LAST_AFFECTED_ROWS,
            LAST_ERROR_CODE,
            LAST_ERROR_STAGE,
            LAST_ERROR_MESSAGE,
            EXECUTION_COUNT,
            SUCCESS_COUNT,
            FAILURE_COUNT,
            SKIPPED_COUNT,
            FALLBACK_COUNT,
        ] {
            assert!(
                column_of(&batch, name).is_null(1),
                "column {name} should be NULL"
            );
        }
    }
}
