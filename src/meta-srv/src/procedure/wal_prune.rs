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

pub(crate) mod manager;
#[cfg(test)]
mod test_util;
pub(crate) mod utils;

use std::sync::Arc;

use common_error::ext::BoxedError;
use common_meta::key::TableMetadataManagerRef;
use common_meta::lock_key::RemoteWalLock;
use common_meta::region_registry::LeaderRegionRegistryRef;
use common_procedure::error::ToJsonSnafu;
use common_procedure::{
    Context as ProcedureContext, Error as ProcedureError, EventContext, EventTrigger, LockKey,
    Procedure, ProcedureState, Result as ProcedureResult, Status, StringKey,
};
use common_telemetry::{info, warn};
use manager::{WalPruneProcedureGuard, WalPruneProcedureTracker};
use rskafka::client::Client;
use serde::{Deserialize, Serialize};
use snafu::ResultExt;
use store_api::logstore::EntryId;

use crate::Result;
use crate::error::{self};
use crate::event::wal_prune::{WAL_PRUNE_EVENT_TYPE, WalPruneEvent};
use crate::procedure::wal_prune::utils::{
    delete_records, get_offsets_for_topic, get_partition_client, update_pruned_entry_id,
};

pub type KafkaClientRef = Arc<Client>;

#[derive(Clone)]
pub struct Context {
    /// The Kafka client.
    pub client: KafkaClientRef,
    /// The table metadata manager.
    pub table_metadata_manager: TableMetadataManagerRef,
    /// The leader region registry.
    pub leader_region_registry: LeaderRegionRegistryRef,
}

/// The data of WAL pruning.
#[derive(Serialize, Deserialize)]
pub struct WalPruneData {
    /// The topic name to prune.
    pub topic: String,
    /// The minimum flush entry id for topic, which is used to prune the WAL.
    pub prunable_entry_id: EntryId,
    /// Whether pruning only updates metadata and skips Kafka DeleteRecords.
    #[serde(default)]
    pub logical_delete: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct WalPruneOutcome;

/// The procedure to prune WAL.
pub struct WalPruneProcedure {
    pub data: WalPruneData,
    pub context: Context,
    /// The latest offset observed during the current execution attempt.
    observed_latest_offset: Option<u64>,
    pub _guard: Option<WalPruneProcedureGuard>,
}

impl WalPruneProcedure {
    const TYPE_NAME: &'static str = "metasrv-procedure::WalPrune";

    pub fn new(
        context: Context,
        guard: Option<WalPruneProcedureGuard>,
        topic: String,
        prunable_entry_id: u64,
        logical_delete: bool,
    ) -> Self {
        Self {
            data: WalPruneData {
                topic,
                prunable_entry_id,
                logical_delete,
            },
            context,
            observed_latest_offset: None,
            _guard: guard,
        }
    }

    pub fn from_json(
        json: &str,
        context: &Context,
        tracker: WalPruneProcedureTracker,
    ) -> ProcedureResult<Self> {
        let data: WalPruneData = serde_json::from_str(json).context(ToJsonSnafu)?;
        let guard = tracker.insert_running_procedure(data.topic.clone());
        Ok(Self {
            data,
            context: context.clone(),
            observed_latest_offset: None,
            _guard: guard,
        })
    }

    /// Prune the WAL and persist the minimum prunable entry id.
    ///
    /// Retry:
    /// - Kafka client errors that have exhausted rskafka's internal retry.
    /// - Failed to update the pruned entry id in the table metadata manager.
    ///
    /// WAL prune event delivery is best effort. A physical prune that completes before a process
    /// restart can recover as a no-op and emit no `Succeeded` event.
    pub async fn on_prune(&mut self) -> Result<Status> {
        self.observed_latest_offset = None;
        let partition_client = get_partition_client(&self.context.client, &self.data.topic).await?;
        let (earliest_offset, latest_offset) =
            get_offsets_for_topic(&partition_client, &self.data.topic).await?;
        self.observed_latest_offset = Some(latest_offset);
        if self.data.prunable_entry_id <= earliest_offset {
            warn!(
                "The prunable entry id is less or equal to the earliest offset, topic: {}, prunable entry id: {}, earliest offset: {}, latest offset: {}",
                self.data.topic, self.data.prunable_entry_id, earliest_offset, latest_offset
            );
            // A previous attempt may have deleted the records and then failed, or crashed, before
            // persisting the pruned entry id.
            self.persist_pruned_entry_id().await?;
            return Ok(Status::done());
        }

        if self.data.logical_delete {
            info!(
                "Skipping physical deletion of records for logical WAL pruning, topic: {}, prunable entry id: {}",
                self.data.topic, self.data.prunable_entry_id
            );
        } else {
            // Delete records.
            delete_records(
                &partition_client,
                &self.data.topic,
                self.data.prunable_entry_id,
            )
            .await?;
        }

        self.persist_pruned_entry_id().await?;

        info!(
            "Successfully pruned WAL for topic: {}, prunable entry id: {}, latest offset: {}",
            self.data.topic, self.data.prunable_entry_id, latest_offset
        );
        Ok(Status::done_with_output(WalPruneOutcome))
    }

    async fn persist_pruned_entry_id(&self) -> Result<()> {
        update_pruned_entry_id(
            &self.context.table_metadata_manager,
            &self.data.topic,
            self.data.prunable_entry_id,
        )
        .await
        .map_err(BoxedError::new)
        .with_context(|_| error::RetryLaterWithSourceSnafu {
            reason: format!(
                "Failed to update pruned entry id for topic: {}",
                self.data.topic
            ),
        })
    }
}

#[async_trait::async_trait]
impl Procedure for WalPruneProcedure {
    fn type_name(&self) -> &str {
        Self::TYPE_NAME
    }

    fn rollback_supported(&self) -> bool {
        false
    }

    async fn execute(&mut self, ctx: &ProcedureContext) -> ProcedureResult<Status> {
        let _guard = ctx
            .provider
            .acquire_lock(&(RemoteWalLock::Write(self.data.topic.clone()).into()))
            .await;

        self.on_prune().await.map_err(|e| {
            if e.is_retryable() {
                ProcedureError::retry_later(e)
            } else {
                ProcedureError::external(e)
            }
        })
    }

    fn dump(&self) -> ProcedureResult<String> {
        serde_json::to_string(&self.data).context(ToJsonSnafu)
    }

    /// WAL prune procedure will read the topic-region map from the table metadata manager,
    /// which are modified by `DROP [TABLE|DATABASE]` and `CREATE [TABLE]` operations.
    /// But the modifications are atomic, so it does not conflict with the procedure.
    /// It only abort the procedure sometimes since the `check_heartbeat_collected_region_ids` fails.
    fn lock_key(&self) -> LockKey {
        let lock_key: StringKey = RemoteWalLock::Write(self.data.topic.clone()).into();
        LockKey::new(vec![lock_key])
    }

    fn event(&self, ctx: &EventContext<'_>) -> Option<Box<dyn common_event_recorder::Event>> {
        if !ctx.event_type_filter.allows(WAL_PRUNE_EVENT_TYPE) {
            return None;
        }

        if matches!(&ctx.trigger, EventTrigger::Succeeded) {
            let ProcedureState::Done {
                output: Some(output),
            } = ctx.lifecycle_state
            else {
                return None;
            };
            output.downcast_ref::<WalPruneOutcome>()?;
        // `Submitted` and `Recovered` are intentionally omitted. `RollingBack` and
        // `ChildSubmitted` cannot occur because WAL pruning neither supports rollback nor submits
        // child procedures.
        } else if !matches!(
            &ctx.trigger,
            EventTrigger::Retrying { .. } | EventTrigger::Failed | EventTrigger::Poisoned
        ) {
            return None;
        }

        Some(Box::new(WalPruneEvent::new(
            &self.data.topic,
            self.data.prunable_entry_id,
            self.observed_latest_offset,
            self.data.logical_delete,
        )))
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;
    use std::collections::HashSet;

    use common_event_recorder::EventTypeFilter;
    use common_meta::key::topic_name::TopicNameKey;
    use common_procedure::{Output, ProcedureId};
    use common_wal::maybe_skip_kafka_integration_test;
    use common_wal::test_util::get_kafka_endpoints;
    use rskafka::client::partition::{FetchResult, UnknownTopicHandling};
    use rskafka::record::Record;

    use super::*;
    use crate::procedure::test_util::new_wal_prune_metadata;
    // Fix this import to correctly point to the test_util module
    use crate::procedure::wal_prune::test_util::TestEnv;

    /// Mock a test env for testing.
    /// Including:
    /// 1. Prepare some data in the table metadata manager and in-memory kv backend.
    /// 2. Return the procedure, the minimum last entry id to prune and the regions to flush.
    async fn mock_test_data(context: Context, topic: &str) -> u64 {
        let n_region = 10;
        let n_table = 5;
        // 5 entries per region.
        let offsets = mock_wal_entries(
            context.client.clone(),
            topic,
            (n_region * n_table * 5) as usize,
        )
        .await;

        new_wal_prune_metadata(
            context.table_metadata_manager.clone(),
            context.leader_region_registry.clone(),
            n_region,
            n_table,
            &offsets[1..],
            topic.to_string(),
        )
        .await
    }

    fn record(i: usize) -> Record {
        let key = format!("key_{i}");
        let value = format!("value_{i}");
        Record {
            key: Some(key.into()),
            value: Some(value.into()),
            timestamp: chrono::Utc::now(),
            headers: Default::default(),
        }
    }

    async fn mock_wal_entries(
        client: KafkaClientRef,
        topic_name: &str,
        n_entries: usize,
    ) -> Vec<i64> {
        let controller_client = client.controller_client().unwrap();
        let _ = controller_client
            .create_topic(topic_name, 1, 1, 5_000)
            .await;
        let partition_client = client
            .partition_client(topic_name, 0, UnknownTopicHandling::Retry)
            .await
            .unwrap();
        let mut offsets = Vec::with_capacity(n_entries);
        for i in 0..n_entries {
            let record = vec![record(i)];
            let offset = partition_client
                .produce(
                    record,
                    rskafka::client::partition::Compression::NoCompression,
                )
                .await
                .unwrap()
                .offsets;
            offsets.extend(offset);
        }
        offsets
    }

    async fn check_entry_id_existence(
        client: KafkaClientRef,
        topic_name: &str,
        entry_id: i64,
        expect_success: bool,
    ) {
        let partition_client = client
            .partition_client(topic_name, 0, UnknownTopicHandling::Retry)
            .await
            .unwrap();
        let res = partition_client
            .fetch_records(entry_id, 0..10001, 5_000)
            .await;
        if expect_success {
            assert!(res.is_ok());
            let FetchResult { records, .. } = res.unwrap();
            assert!(!records.is_empty());
        } else {
            let err = res.unwrap_err();
            // The error is in a private module so we check it through `to_string()`.
            assert!(err.to_string().contains("OffsetOutOfRange"));
        }
    }

    async fn delete_topic(client: KafkaClientRef, topic_name: &str) {
        let controller_client = client.controller_client().unwrap();
        controller_client
            .delete_topic(topic_name, 5_000)
            .await
            .unwrap();
    }

    #[test]
    fn test_wal_prune_data_backward_compatibility() {
        let data: WalPruneData =
            serde_json::from_str(r#"{"topic":"test_topic","prunable_entry_id":42}"#).unwrap();

        assert_eq!(data.topic, "test_topic");
        assert_eq!(data.prunable_entry_id, 42);
        assert!(!data.logical_delete);
    }

    #[tokio::test]
    async fn test_procedure_execution() {
        maybe_skip_kafka_integration_test!();
        let broker_endpoints = get_kafka_endpoints();

        common_telemetry::init_default_ut_logging();
        let mut topic_name = uuid::Uuid::new_v4().to_string();
        // Topic should start with a letter.
        topic_name = format!("test_procedure_execution-{}", topic_name);
        let env = TestEnv::new();
        let context = env.build_wal_prune_context(broker_endpoints).await;
        // Prepare the topic.
        TestEnv::prepare_topic(&context.client, &topic_name).await;

        // Mock the test data.
        let prunable_entry_id = mock_test_data(context.clone(), &topic_name).await;
        let mut procedure = WalPruneProcedure::new(
            context.clone(),
            None,
            topic_name.clone(),
            prunable_entry_id,
            false,
        );
        let status = procedure.on_prune().await.unwrap();
        assert_eq!(
            status.downcast_output_ref::<WalPruneOutcome>(),
            Some(&WalPruneOutcome)
        );
        // Check if the entry ids after(include) `prunable_entry_id` still exist.
        check_entry_id_existence(
            procedure.context.client.clone(),
            &topic_name,
            procedure.data.prunable_entry_id as i64,
            true,
        )
        .await;
        // Check if the entry ids before `prunable_entry_id` are deleted.
        check_entry_id_existence(
            procedure.context.client.clone(),
            &topic_name,
            procedure.data.prunable_entry_id as i64 - 1,
            false,
        )
        .await;

        let value = env
            .table_metadata_manager
            .topic_name_manager()
            .get(&topic_name)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(value.pruned_entry_id, procedure.data.prunable_entry_id);
        // Clean up the topic.
        delete_topic(procedure.context.client, &topic_name).await;
    }

    #[tokio::test]
    async fn test_procedure_execution_with_logical_delete() {
        maybe_skip_kafka_integration_test!();
        let broker_endpoints = get_kafka_endpoints();

        common_telemetry::init_default_ut_logging();
        let mut topic_name = uuid::Uuid::new_v4().to_string();
        // Topic should start with a letter.
        topic_name = format!("test_procedure_execution_with_logical_delete-{topic_name}");
        let env = TestEnv::new();
        let context = env.build_wal_prune_context(broker_endpoints).await;
        // Prepare the topic.
        TestEnv::prepare_topic(&context.client, &topic_name).await;

        // Mock the test data.
        let prunable_entry_id = mock_test_data(context.clone(), &topic_name).await;
        let mut procedure = WalPruneProcedure::new(
            context.clone(),
            None,
            topic_name.clone(),
            prunable_entry_id,
            true,
        );
        let status = procedure.on_prune().await.unwrap();
        assert_eq!(
            status.downcast_output_ref::<WalPruneOutcome>(),
            Some(&WalPruneOutcome)
        );
        // Logical delete should keep the entry ids before `prunable_entry_id`.
        check_entry_id_existence(
            procedure.context.client.clone(),
            &topic_name,
            procedure.data.prunable_entry_id as i64 - 1,
            true,
        )
        .await;

        let value = env
            .table_metadata_manager
            .topic_name_manager()
            .get(&topic_name)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(value.pruned_entry_id, procedure.data.prunable_entry_id);
        // Clean up the topic.
        delete_topic(procedure.context.client, &topic_name).await;
    }

    #[tokio::test]
    async fn test_procedure_persists_pruned_entry_id_after_records_deleted() {
        maybe_skip_kafka_integration_test!();
        let topic_name = format!(
            "test_procedure_persists_pruned_entry_id_after_records_deleted-{}",
            uuid::Uuid::new_v4()
        );
        let env = TestEnv::new();
        let context = env.build_wal_prune_context(get_kafka_endpoints()).await;
        TestEnv::prepare_topic(&context.client, &topic_name).await;
        mock_wal_entries(context.client.clone(), &topic_name, 10).await;
        let topic_name_manager = env.table_metadata_manager.topic_name_manager();
        topic_name_manager
            .batch_put(vec![TopicNameKey::new(&topic_name)])
            .await
            .unwrap();
        // An earlier attempt deleted the records but failed before persisting the pruned entry id.
        let prunable_entry_id = 5;
        let partition_client = get_partition_client(&context.client, &topic_name)
            .await
            .unwrap();
        delete_records(&partition_client, &topic_name, prunable_entry_id)
            .await
            .unwrap();

        let mut procedure = WalPruneProcedure::new(
            context.clone(),
            None,
            topic_name.clone(),
            prunable_entry_id,
            false,
        );
        procedure.on_prune().await.unwrap();
        let value = topic_name_manager.get(&topic_name).await.unwrap().unwrap();
        assert_eq!(value.pruned_entry_id, prunable_entry_id);

        let prev = topic_name_manager.get(&topic_name).await.unwrap();
        topic_name_manager
            .update(&topic_name, prunable_entry_id + 3, prev)
            .await
            .unwrap();
        procedure.on_prune().await.unwrap();
        let value = topic_name_manager.get(&topic_name).await.unwrap().unwrap();
        assert_eq!(value.pruned_entry_id, prunable_entry_id + 3);

        delete_topic(context.client, &topic_name).await;
    }

    #[tokio::test]
    async fn test_procedure_noop_has_no_output() {
        maybe_skip_kafka_integration_test!();
        let broker_endpoints = get_kafka_endpoints();
        let topic_name = format!("test_procedure_noop_has_no_output-{}", uuid::Uuid::new_v4());
        let env = TestEnv::new();
        let context = env.build_wal_prune_context(broker_endpoints).await;
        TestEnv::prepare_topic(&context.client, &topic_name).await;
        let mut procedure =
            WalPruneProcedure::new(context.clone(), None, topic_name.clone(), 0, false);

        let status = procedure.on_prune().await.unwrap();

        assert_matches!(status, Status::Done { output: None });
        assert_eq!(procedure.observed_latest_offset, Some(0));
        delete_topic(context.client, &topic_name).await;
    }

    #[tokio::test]
    async fn test_wal_prune_event_trigger_selection() {
        maybe_skip_kafka_integration_test!();
        let context = TestEnv::new()
            .build_wal_prune_context(get_kafka_endpoints())
            .await;
        let mut procedure =
            WalPruneProcedure::new(context, None, "test_topic".to_string(), 42, false);
        let running = ProcedureState::Running;
        let runtime_context = |trigger, lifecycle_state, event_type_filter| EventContext {
            procedure_id: ProcedureId::random(),
            lifecycle_state,
            trigger,
            event_type_filter: Arc::new(event_type_filter),
            event_context: None,
        };

        for trigger in [EventTrigger::Submitted, EventTrigger::Recovered] {
            assert!(
                procedure
                    .event(&runtime_context(trigger, &running, EventTypeFilter::All))
                    .is_none()
            );
        }

        let retrying_event = procedure
            .event(&runtime_context(
                EventTrigger::Retrying {
                    phase: common_procedure::RetryPhase::Execute,
                    attempt: 1,
                },
                &running,
                EventTypeFilter::All,
            ))
            .unwrap();
        assert!(
            retrying_event.extra_rows().unwrap()[0].values[2]
                .value_data
                .is_none()
        );

        procedure.observed_latest_offset = Some(100);
        for trigger in [EventTrigger::Failed, EventTrigger::Poisoned] {
            let event = procedure
                .event(&runtime_context(trigger, &running, EventTypeFilter::All))
                .unwrap();
            assert_eq!(
                event.extra_rows().unwrap()[0].values[2].value_data,
                Some(api::v1::value::ValueData::U64Value(100))
            );
        }

        let done_without_output = ProcedureState::Done { output: None };
        assert!(
            procedure
                .event(&runtime_context(
                    EventTrigger::Succeeded,
                    &done_without_output,
                    EventTypeFilter::All,
                ))
                .is_none()
        );
        let done_with_wrong_output = ProcedureState::Done {
            output: Some(Arc::new(42_u64) as Output),
        };
        assert!(
            procedure
                .event(&runtime_context(
                    EventTrigger::Succeeded,
                    &done_with_wrong_output,
                    EventTypeFilter::All,
                ))
                .is_none()
        );

        let done = ProcedureState::Done {
            output: Some(Arc::new(WalPruneOutcome) as Output),
        };
        let event = procedure
            .event(&runtime_context(
                EventTrigger::Succeeded,
                &done,
                EventTypeFilter::All,
            ))
            .unwrap();
        assert_eq!(event.event_type(), WAL_PRUNE_EVENT_TYPE);
        assert_eq!(
            event.json_payload().unwrap(),
            serde_json::json!({
                "version": 1,
                "logical_delete": false,
            })
        );

        assert!(
            procedure
                .event(&runtime_context(
                    EventTrigger::Succeeded,
                    &done,
                    EventTypeFilter::Only(HashSet::new()),
                ))
                .is_none()
        );
    }
}
