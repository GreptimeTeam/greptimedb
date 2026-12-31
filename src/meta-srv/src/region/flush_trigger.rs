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

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use api::v1::meta::MailboxMessage;
use common_base::readable_size::ReadableSize;
use common_meta::instruction::{FlushRegions, Instruction};
use common_meta::key::TableMetadataManagerRef;
use common_meta::key::topic_region::{ReplayCheckpoint, TopicRegionKey, TopicRegionValue};
use common_meta::peer::Peer;
use common_meta::region_registry::{LeaderRegion, LeaderRegionRegistryRef};
use common_meta::stats::topic::TopicStatsRegistryRef;
use common_telemetry::tracing_context::TracingContext;
use common_telemetry::{debug, error, info, warn};
use common_time::util::current_time_millis;
use common_wal::config::kafka::common::{
    DEFAULT_CHECKPOINT_TRIGGER_SIZE, DEFAULT_FLUSH_TRIGGER_SIZE,
    DEFAULT_PERIODIC_CHECKPOINT_PERSIST_INTERVAL, DEFAULT_REGION_FLUSH_TRIGGER_INTERVAL,
};
use snafu::{OptionExt, ResultExt};
use store_api::region_request::RegionFlushReason;
use store_api::storage::RegionId;
use tokio::sync::mpsc::{Receiver, Sender};

use crate::error::{self, Result};
use crate::service::mailbox::{Channel, MailboxRef};
use crate::{define_ticker, metrics};

/// The duration of the recent period.
const RECENT_DURATION: Duration = Duration::from_secs(300);

/// [`Event`] represents various types of events that can be processed by the region flush ticker.
///
/// Variants:
/// - `Tick`: This event is used to trigger region flush trigger periodically.
pub enum Event {
    Tick,
}

pub(crate) type RegionFlushTickerRef = Arc<RegionFlushTicker>;

define_ticker!(
    /// [RegionFlushTicker] is used to trigger region flush trigger periodically.
    RegionFlushTicker,
    event_type = Event,
    event_value = Event::Tick
);

/// [`RegionFlushTrigger`] is used to ensure that the estimated WAL replay size
/// stays below a certain threshold by triggering a region flush when the estimated
/// WAL replay size exceeds that threshold. This helps improve datanode startup
/// speed and reduce the overall startup time.
///
/// The estimated WAL replay size is calculated as:
/// `(latest_entry_id - flushed_entry_id) * avg_record_size`
pub struct RegionFlushTrigger {
    /// The metadata manager.
    table_metadata_manager: TableMetadataManagerRef,
    /// The leader region registry.
    leader_region_registry: LeaderRegionRegistryRef,
    /// The topic stats registry.
    topic_stats_registry: TopicStatsRegistryRef,
    /// The mailbox to send messages.
    mailbox: MailboxRef,
    /// The server address.
    server_addr: String,
    /// The flush trigger size.
    flush_trigger_size: ReadableSize,
    /// The checkpoint trigger size.
    checkpoint_trigger_size: ReadableSize,
    /// The interval of the region flush trigger.
    region_flush_trigger_interval: Duration,
    /// The interval to periodically persist region checkpoints regardless of replay size.
    periodic_checkpoint_persist_interval: Duration,
    /// The last timestamp in milliseconds when a region checkpoint was persisted.
    last_checkpoint_persist_millis_by_region: HashMap<RegionId, i64>,
    /// The receiver of events.
    receiver: Receiver<Event>,
}

impl RegionFlushTrigger {
    /// Creates a new [`RegionFlushTrigger`].
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        table_metadata_manager: TableMetadataManagerRef,
        leader_region_registry: LeaderRegionRegistryRef,
        topic_stats_registry: TopicStatsRegistryRef,
        mailbox: MailboxRef,
        server_addr: String,
        mut flush_trigger_size: ReadableSize,
        mut checkpoint_trigger_size: ReadableSize,
        mut region_flush_trigger_interval: Duration,
        mut periodic_checkpoint_persist_interval: Duration,
    ) -> (Self, RegionFlushTicker) {
        if flush_trigger_size.as_bytes() == 0 {
            flush_trigger_size = DEFAULT_FLUSH_TRIGGER_SIZE;
            warn!(
                "flush_trigger_size is not set, using default value: {}",
                flush_trigger_size
            );
        }
        if checkpoint_trigger_size.as_bytes() == 0 {
            checkpoint_trigger_size = DEFAULT_CHECKPOINT_TRIGGER_SIZE;
            warn!(
                "checkpoint_trigger_size is not set, using default value: {}",
                checkpoint_trigger_size
            );
        }
        if region_flush_trigger_interval.is_zero() {
            region_flush_trigger_interval = DEFAULT_REGION_FLUSH_TRIGGER_INTERVAL;
            warn!(
                "region_flush_trigger_interval is not set, using default value: {:?}",
                region_flush_trigger_interval
            );
        }
        if periodic_checkpoint_persist_interval.is_zero() {
            periodic_checkpoint_persist_interval = DEFAULT_PERIODIC_CHECKPOINT_PERSIST_INTERVAL;
            warn!(
                "periodic_checkpoint_persist_interval is not set, using default value: {:?}",
                periodic_checkpoint_persist_interval
            );
        }
        let (tx, rx) = Self::channel();
        let region_flush_ticker = RegionFlushTicker::new(region_flush_trigger_interval, tx);
        let region_flush_trigger = Self {
            table_metadata_manager,
            leader_region_registry,
            topic_stats_registry,
            mailbox,
            server_addr,
            flush_trigger_size,
            checkpoint_trigger_size,
            region_flush_trigger_interval,
            periodic_checkpoint_persist_interval,
            last_checkpoint_persist_millis_by_region: HashMap::new(),
            receiver: rx,
        };
        (region_flush_trigger, region_flush_ticker)
    }

    fn channel() -> (Sender<Event>, Receiver<Event>) {
        tokio::sync::mpsc::channel(8)
    }

    /// Starts the region flush trigger.
    pub fn try_start(mut self) -> Result<()> {
        common_runtime::spawn_global(async move { self.run().await });
        info!("Region flush trigger started");
        Ok(())
    }

    async fn run(&mut self) {
        while let Some(event) = self.receiver.recv().await {
            match event {
                Event::Tick => self.handle_tick().await,
            }
        }
    }

    async fn handle_tick(&mut self) {
        if let Err(e) = self.trigger_flush().await {
            error!(e; "Failed to trigger flush");
        }
    }

    async fn trigger_flush(&mut self) -> Result<()> {
        let now = Instant::now();
        let now_millis = current_time_millis();
        let topics = self
            .table_metadata_manager
            .topic_name_manager()
            .range()
            .await
            .context(error::TableMetadataManagerSnafu)?;

        let mut active_region_ids = HashSet::new();
        for topic in &topics {
            if let Err(e) = self
                .handle_topic(topic, now_millis, &mut active_region_ids)
                .await
            {
                error!(e; "Failed to handle regions in topic: {}", topic);
            }
        }
        retain_checkpoint_persist_records(
            &mut self.last_checkpoint_persist_millis_by_region,
            &active_region_ids,
        );

        debug!(
            "Triggered flush for {} topics in {:?}",
            topics.len(),
            now.elapsed()
        );
        Ok(())
    }

    async fn handle_topic(
        &mut self,
        topic: &str,
        now_millis: i64,
        active_region_ids: &mut HashSet<RegionId>,
    ) -> Result<()> {
        let topic_regions = self
            .table_metadata_manager
            .topic_region_manager()
            .regions(topic)
            .await
            .context(error::TableMetadataManagerSnafu)?;

        if topic_regions.is_empty() {
            debug!("No regions found for topic: {}", topic);
            return Ok(());
        }
        active_region_ids.extend(topic_regions.keys().copied());

        let topic_stat = self.retrieve_topic_stat(topic);
        let size_based_regions = topic_stat
            .map(|(latest_entry_id, avg_record_size)| {
                filter_regions_by_replay_size(
                    topic,
                    topic_regions.iter().map(|(region_id, value)| {
                        (*region_id, value.min_entry_id().unwrap_or_default())
                    }),
                    avg_record_size as u64,
                    latest_entry_id,
                    self.checkpoint_trigger_size,
                )
            })
            .unwrap_or_default();
        // Periodic checkpoint persistence is intentionally independent of topic stats freshness:
        // Kafka retention can advance even when recent write stats are unavailable.
        let periodic_regions = filter_regions_for_periodic_checkpoint(
            topic_regions.keys().copied(),
            &self.last_checkpoint_persist_millis_by_region,
            now_millis,
            self.periodic_checkpoint_persist_interval,
        );
        let regions_to_persist = merge_region_ids(size_based_regions, periodic_regions);
        let region_manifests = self
            .leader_region_registry
            .batch_get(topic_regions.keys().cloned());

        let pruned_entry_id = self
            .table_metadata_manager
            .topic_name_manager()
            .get(topic)
            .await
            .context(error::TableMetadataManagerSnafu)?
            .map(|v| v.into_inner().pruned_entry_id);
        debug!("Topic: {}, pruned entry id: {:?}", topic, pruned_entry_id);

        match self
            .persist_region_checkpoints(
                topic,
                &regions_to_persist,
                &topic_regions,
                &region_manifests,
            )
            .await
        {
            // Only mark regions that were actually written to KV. If the checkpoint is stale,
            // already persisted, or the write fails, the next tick should retry.
            Ok(region_ids) => mark_checkpoint_persisted(
                &mut self.last_checkpoint_persist_millis_by_region,
                &region_ids,
                now_millis,
            ),
            Err(err) => error!(err; "Failed to persist region checkpoints for topic: {}", topic),
        }

        self.flush_regions_in_topic(topic, topic_stat, pruned_entry_id, region_manifests)
            .await?;

        Ok(())
    }

    /// Retrieves the latest entry id and average record size of a topic.
    ///
    /// Returns `None` if the topic is not found or the latest entry id is not recent.
    fn retrieve_topic_stat(&self, topic: &str) -> Option<(u64, usize)> {
        let Some((latest_entry_id, timestamp)) =
            self.topic_stats_registry.get_latest_entry_id(topic)
        else {
            debug!("No latest entry id found for topic: {}", topic);
            return None;
        };

        let Some(stat) = self
            .topic_stats_registry
            .get_calculated_topic_stat(topic, self.region_flush_trigger_interval)
        else {
            debug!("No topic stat found for topic: {}", topic);
            return None;
        };

        let now = current_time_millis();
        if !is_recent(timestamp, now, RECENT_DURATION) {
            debug!(
                "Latest entry id of topic '{}': is not recent (now: {}, stat timestamp: {})",
                topic, timestamp, now
            );
            return None;
        }
        if !is_recent(stat.end_ts, now, RECENT_DURATION) {
            debug!(
                "Calculated stat of topic '{}': is not recent (now: {}, stat timestamp: {})",
                topic, stat.end_ts, now
            );
            return None;
        }

        Some((latest_entry_id, stat.avg_record_size))
    }

    async fn persist_region_checkpoints(
        &self,
        topic: &str,
        region_ids: &[RegionId],
        topic_regions: &HashMap<RegionId, TopicRegionValue>,
        leader_regions: &HashMap<RegionId, LeaderRegion>,
    ) -> Result<Vec<RegionId>> {
        let regions = region_ids
            .iter()
            .flat_map(|region_id| match leader_regions.get(region_id) {
                Some(leader_region) => should_persist_region_checkpoint(
                    leader_region,
                    topic_regions
                        .get(region_id)
                        .cloned()
                        .and_then(|value| value.checkpoint),
                )
                .map(|checkpoint| (*region_id, TopicRegionValue::new(Some(checkpoint)))),
                None => None,
            })
            .collect::<Vec<_>>();

        // `chunks` will panic if chunk size is zero, so return early if there are no regions to persist.
        if regions.is_empty() {
            return Ok(Vec::new());
        }

        // Each checkpoint takes a compare and a put of the transaction budget.
        let max_txn_ops = self
            .table_metadata_manager
            .max_txn_ops()
            .context(error::TableMetadataManagerSnafu)?;
        let batch_size = (max_txn_ops / 2).max(1).min(regions.len());
        debug!(
            "persisting {} region checkpoints for topic '{}', regions: {:?}",
            regions.len(),
            topic,
            regions,
        );
        let mut written_region_ids = Vec::with_capacity(regions.len());
        for batch in regions.chunks(batch_size) {
            let values = batch
                .iter()
                .map(|(region_id, value)| (TopicRegionKey::new(*region_id, topic), *value))
                .collect::<Vec<_>>();
            // A DROP TABLE may delete a key after `topic_regions` was read. Recreating it would leave
            // a region without a leader in the topic forever and block WAL pruning of the topic.
            // A failed batch is skipped; its live regions are retried on the next tick.
            let written = self
                .table_metadata_manager
                .topic_region_manager()
                .batch_update_existing(&values)
                .await
                .context(error::TableMetadataManagerSnafu)?;
            if written {
                written_region_ids.extend(batch.iter().map(|(region_id, _)| *region_id));
            } else {
                debug!(
                    "Skipped persisting region checkpoints for topic '{}' because some topic-region keys no longer exist, regions: {:?}",
                    topic, batch
                );
            }
        }

        metrics::METRIC_META_TRIGGERED_REGION_CHECKPOINT_TOTAL
            .with_label_values(&[topic])
            .inc_by(written_region_ids.len() as u64);

        Ok(written_region_ids)
    }

    async fn flush_regions_in_topic(
        &self,
        topic: &str,
        topic_stat: Option<(u64, usize)>,
        topic_pruned_entry_id: Option<u64>,
        region_manifests: HashMap<RegionId, LeaderRegion>,
    ) -> Result<()> {
        let regions = region_manifests
            .into_iter()
            .map(|(region_id, region)| (region_id, region.manifest.prunable_entry_id()))
            .collect::<Vec<_>>();

        let regions_to_flush = if let Some((latest_entry_id, avg_record_size)) = topic_stat {
            let min_entry_id = regions.iter().min_by_key(|(_, entry_id)| *entry_id);
            if let Some((_, min_entry_id)) = min_entry_id {
                let replay_size = (latest_entry_id.saturating_sub(*min_entry_id))
                    .saturating_mul(avg_record_size as u64);
                metrics::METRIC_META_TOPIC_ESTIMATED_REPLAY_SIZE
                    .with_label_values(&[topic])
                    .set(replay_size as i64);
            }

            // Selects regions to flush from the set of active regions.
            filter_regions_by_replay_size(
                topic,
                regions.iter().copied(),
                avg_record_size as u64,
                latest_entry_id,
                self.flush_trigger_size,
            )
        } else {
            Vec::new()
        };
        let pruned_regions_to_flush = filter_regions_below_topic_pruned_entry_id(
            topic,
            regions.into_iter(),
            topic_pruned_entry_id,
        );
        let regions_to_flush = merge_region_ids(regions_to_flush, pruned_regions_to_flush);

        // Sends flush instructions to datanodes.
        if !regions_to_flush.is_empty() {
            self.send_flush_instructions(&regions_to_flush).await?;
            debug!(
                "Sent {} flush instructions to datanodes for topic: '{}', regions: {:?}",
                regions_to_flush.len(),
                topic,
                regions_to_flush,
            );
        }

        metrics::METRIC_META_TRIGGERED_REGION_FLUSH_TOTAL
            .with_label_values(&[topic])
            .inc_by(regions_to_flush.len() as u64);

        Ok(())
    }

    async fn send_flush_instructions(&self, regions_to_flush: &[RegionId]) -> Result<()> {
        let leader_to_region_ids =
            group_regions_by_leader(&self.table_metadata_manager, regions_to_flush).await?;
        let flush_instructions = leader_to_region_ids
            .into_iter()
            .map(|(leader, region_ids)| {
                let flush_instruction = Instruction::FlushRegions(
                    FlushRegions::async_batch(region_ids)
                        .with_reason(RegionFlushReason::RemoteWalPrune),
                );
                (leader, flush_instruction)
            });

        let tracing_ctx = TracingContext::from_current_span();
        let tracing_header = tracing_ctx.to_w3c();
        for (peer, flush_instruction) in flush_instructions {
            let msg = MailboxMessage::json_message(
                &format!("Flush regions: {}", flush_instruction),
                &format!("Metasrv@{}", self.server_addr),
                &format!("Datanode-{}@{}", peer.id, peer.addr),
                common_time::util::current_time_millis(),
                &flush_instruction,
                Some(tracing_header.clone()),
            )
            .with_context(|_| error::SerializeToJsonSnafu {
                input: flush_instruction.to_string(),
            })?;
            if let Err(e) = self
                .mailbox
                .send_oneway(&Channel::Datanode(peer.id), msg)
                .await
            {
                error!(e; "Failed to send flush instruction to datanode {}", peer);
            }
        }

        Ok(())
    }
}

/// Determines whether a region checkpoint should be persisted based on current and persisted state.
fn should_persist_region_checkpoint(
    current: &LeaderRegion,
    persisted: Option<ReplayCheckpoint>,
) -> Option<ReplayCheckpoint> {
    let new_checkpoint = ReplayCheckpoint::new(
        current.manifest.replay_entry_id(),
        current.manifest.metadata_replay_entry_id(),
    );

    let Some(persisted) = persisted else {
        return Some(new_checkpoint);
    };

    if new_checkpoint > persisted {
        return Some(new_checkpoint);
    }
    None
}

/// Filter regions based on the estimated replay size.
///
/// Returns the regions if its estimated replay size exceeds the given threshold.
/// The estimated replay size is calculated as:
/// `(latest_entry_id - prunable_entry_id) * avg_record_size`
fn filter_regions_by_replay_size<I: Iterator<Item = (RegionId, u64)>>(
    topic: &str,
    regions: I,
    avg_record_size: u64,
    latest_entry_id: u64,
    threshold: ReadableSize,
) -> Vec<RegionId> {
    let mut regions_to_flush = Vec::new();
    for (region_id, entry_id) in regions {
        if entry_id < latest_entry_id {
            let replay_size = (latest_entry_id - entry_id).saturating_mul(avg_record_size);
            if replay_size > threshold.as_bytes() {
                debug!(
                    "Region {}: estimated replay size {} exceeds threshold {}, entry id: {}, topic latest entry id: {}, topic: '{}'",
                    region_id,
                    ReadableSize(replay_size),
                    threshold,
                    entry_id,
                    latest_entry_id,
                    topic
                );
                regions_to_flush.push(region_id);
            }
        }
    }

    regions_to_flush
}

/// Filters regions whose prunable entry id is behind the topic pruned entry id.
fn filter_regions_below_topic_pruned_entry_id<I: Iterator<Item = (RegionId, u64)>>(
    topic: &str,
    regions: I,
    topic_pruned_entry_id: Option<u64>,
) -> Vec<RegionId> {
    let Some(topic_pruned_entry_id) = topic_pruned_entry_id else {
        return Vec::new();
    };

    let mut regions_to_flush = Vec::new();
    for (region_id, prunable_entry_id) in regions {
        if prunable_entry_id < topic_pruned_entry_id {
            debug!(
                "Region {}: prunable entry id {} is below topic pruned entry id {}, topic: '{}'",
                region_id, prunable_entry_id, topic_pruned_entry_id, topic,
            );
            regions_to_flush.push(region_id);
        }
    }

    regions_to_flush
}

/// Filters regions that need periodic checkpoint persistence.
fn filter_regions_for_periodic_checkpoint<I>(
    regions: I,
    last_persisted: &HashMap<RegionId, i64>,
    now_millis: i64,
    interval: Duration,
) -> Vec<RegionId>
where
    I: Iterator<Item = RegionId>,
{
    let interval_millis = interval.as_millis() as i64;
    regions
        .filter(|region_id| {
            last_persisted
                .get(region_id)
                .is_none_or(|last_persist_millis| {
                    now_millis.saturating_sub(*last_persist_millis) >= interval_millis
                })
        })
        .collect()
}

/// Merges two region id lists and removes duplicates.
fn merge_region_ids(left: Vec<RegionId>, right: Vec<RegionId>) -> Vec<RegionId> {
    left.into_iter()
        .chain(right)
        .collect::<HashSet<_>>()
        .into_iter()
        .collect()
}

/// Marks checkpoint persistence timestamps for regions.
fn mark_checkpoint_persisted(
    last_persisted: &mut HashMap<RegionId, i64>,
    region_ids: &[RegionId],
    now_millis: i64,
) {
    for region_id in region_ids {
        last_persisted.insert(*region_id, now_millis);
    }
}

/// Retains checkpoint persistence records for active regions.
fn retain_checkpoint_persist_records(
    last_persisted: &mut HashMap<RegionId, i64>,
    active_region_ids: &HashSet<RegionId>,
) {
    last_persisted.retain(|region_id, _| active_region_ids.contains(region_id));
}

/// Group regions by leader.
///
/// The regions are grouped by the leader of the region.
async fn group_regions_by_leader(
    table_metadata_manager: &TableMetadataManagerRef,
    regions_to_flush: &[RegionId],
) -> Result<HashMap<Peer, Vec<RegionId>>> {
    let table_ids = regions_to_flush
        .iter()
        .map(|region_id| region_id.table_id())
        .collect::<HashSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    let table_ids_table_routes = table_metadata_manager
        .table_route_manager()
        .batch_get_physical_table_routes(&table_ids)
        .await
        .context(error::TableMetadataManagerSnafu)?;

    let mut peer_region_ids_map: HashMap<Peer, Vec<RegionId>> = HashMap::new();
    for region_id in regions_to_flush {
        let table_id = region_id.table_id();
        let table_route = table_ids_table_routes
            .get(&table_id)
            .context(error::TableRouteNotFoundSnafu { table_id })?;
        let Some(region_route) = table_route
            .region_routes
            .iter()
            .find(|r| r.region.id == *region_id)
        else {
            continue;
        };
        let Some(peer) = &region_route.leader_peer else {
            continue;
        };

        match peer_region_ids_map.get_mut(peer) {
            Some(region_ids) => {
                region_ids.push(*region_id);
            }
            None => {
                peer_region_ids_map.insert(peer.clone(), vec![*region_id]);
            }
        }
    }
    Ok(peer_region_ids_map)
}

/// Check if the timestamp is recent.
///
/// The timestamp is recent if the difference between the current time and the timestamp is less than the duration.
fn is_recent(timestamp: i64, now: i64, duration: Duration) -> bool {
    let duration = duration.as_millis() as i64;
    now.saturating_sub(timestamp) < duration
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use common_base::readable_size::ReadableSize;
    use common_meta::instruction::FlushStrategy;
    use common_meta::key::TableMetadataManager;
    use common_meta::kv_backend::KvBackendRef;
    use common_meta::kv_backend::memory::MemoryKvBackend;
    use common_meta::kv_backend::test_util::TxnOpLimitKvBackend;
    use common_meta::region_registry::{LeaderRegionManifestInfo, LeaderRegionRegistry};
    use common_meta::sequence::SequenceBuilder;
    use common_meta::stats::topic::TopicStatsRegistry;
    use store_api::storage::RegionId;

    use super::*;
    use crate::handler::HeartbeatMailbox;
    use crate::procedure::test_util::{MailboxContext, new_wal_prune_metadata};

    #[test]
    fn test_is_recent() {
        let now = current_time_millis();
        assert!(is_recent(now - 999, now, Duration::from_secs(1)));
        assert!(!is_recent(now - 1001, now, Duration::from_secs(1)));
    }

    #[test]
    fn test_filter_regions_for_periodic_checkpoint() {
        let now_millis = 10_000;
        let interval = Duration::from_secs(5);
        let regions = vec![region_id(1, 1), region_id(1, 2), region_id(1, 3)];
        let last_persisted = HashMap::from([
            (region_id(1, 1), now_millis - 4_000),
            (region_id(1, 2), now_millis - 5_000),
        ]);

        let result = filter_regions_for_periodic_checkpoint(
            regions.into_iter(),
            &last_persisted,
            now_millis,
            interval,
        );

        assert_eq!(result, vec![region_id(1, 2), region_id(1, 3)]);
    }

    #[test]
    fn test_merge_region_ids() {
        let merged = merge_region_ids(
            vec![region_id(1, 1), region_id(1, 2)],
            vec![region_id(1, 2), region_id(1, 3)],
        );
        let merged = merged.into_iter().collect::<HashSet<_>>();

        assert_eq!(
            merged,
            HashSet::from([region_id(1, 1), region_id(1, 2), region_id(1, 3)])
        );
    }

    #[test]
    fn test_mark_checkpoint_persisted() {
        let now_millis = 10_000;
        let mut last_persisted = HashMap::from([(region_id(1, 1), 1_000)]);

        mark_checkpoint_persisted(
            &mut last_persisted,
            &[region_id(1, 1), region_id(1, 2)],
            now_millis,
        );

        assert_eq!(last_persisted.get(&region_id(1, 1)), Some(&now_millis));
        assert_eq!(last_persisted.get(&region_id(1, 2)), Some(&now_millis));
    }

    #[test]
    fn test_retain_checkpoint_persist_records() {
        let mut last_persisted = HashMap::from([
            (region_id(1, 1), 1_000),
            (region_id(1, 2), 2_000),
            (region_id(1, 3), 3_000),
        ]);
        let active_regions = HashSet::from([region_id(1, 1), region_id(1, 3)]);

        retain_checkpoint_persist_records(&mut last_persisted, &active_regions);

        assert_eq!(last_persisted.len(), 2);
        assert!(last_persisted.contains_key(&region_id(1, 1)));
        assert!(last_persisted.contains_key(&region_id(1, 3)));
    }

    fn region_id(table: u32, region: u32) -> RegionId {
        RegionId::new(table, region)
    }

    #[test]
    fn test_no_regions_to_flush_when_none_exceed_threshold() {
        let topic = "test_topic";
        let avg_record_size = 10;
        let latest_entry_id = 100;
        let flush_trigger_size = ReadableSize(1000); // 1000 bytes

        // All regions have prunable_entry_id close to latest_entry_id, so replay_size is small
        let regions = vec![
            (region_id(1, 1), 99), // replay_size = (100-99)*10 = 10
            (region_id(1, 2), 98), // replay_size = 20
            (region_id(1, 3), 95), // replay_size = 50
        ];

        let result = filter_regions_by_replay_size(
            topic,
            regions.into_iter(),
            avg_record_size,
            latest_entry_id,
            flush_trigger_size,
        );
        assert!(result.is_empty());
    }

    #[test]
    fn test_regions_to_flush_when_some_exceed_threshold() {
        let topic = "test_topic";
        let avg_record_size = 10;
        let latest_entry_id = 100;
        let flush_trigger_size = ReadableSize(50); // 50 bytes

        // Only region 1,3 will exceed threshold: (100-90)*10 = 100 > 50
        let regions = vec![
            (region_id(1, 1), 99), // replay_size = 10
            (region_id(1, 2), 98), // replay_size = 20
            (region_id(1, 3), 90), // replay_size = 100
        ];

        let result = filter_regions_by_replay_size(
            topic,
            regions.into_iter(),
            avg_record_size,
            latest_entry_id,
            flush_trigger_size,
        );
        assert_eq!(result, vec![region_id(1, 3)]);
    }

    #[test]
    fn test_regions_to_flush_with_zero_avg_record_size() {
        let topic = "test_topic";
        let avg_record_size = 0;
        let latest_entry_id = 100;
        let flush_trigger_size = ReadableSize(1);

        let regions = vec![(region_id(1, 1), 50), (region_id(1, 2), 10)];

        // replay_size will always be 0, so none should be flushed
        let result = filter_regions_by_replay_size(
            topic,
            regions.into_iter(),
            avg_record_size,
            latest_entry_id,
            flush_trigger_size,
        );
        assert!(result.is_empty());
    }

    #[test]
    fn test_regions_to_flush_with_prunable_entry_id_equal_latest() {
        let topic = "test_topic";
        let avg_record_size = 10;
        let latest_entry_id = 100;
        let flush_trigger_size = ReadableSize(10);

        let regions = vec![
            (region_id(1, 1), 100), // prunable_entry_id == latest_entry_id, should not be flushed
            (region_id(1, 2), 99),  // replay_size = 10
        ];

        let result = filter_regions_by_replay_size(
            topic,
            regions.into_iter(),
            avg_record_size,
            latest_entry_id,
            flush_trigger_size,
        );
        // Only region 1,2 should be flushed if replay_size > 10
        assert!(result.is_empty());
    }

    #[test]
    fn test_multiple_regions_to_flush() {
        let topic = "test_topic";
        let avg_record_size = 5;
        let latest_entry_id = 200;
        let flush_trigger_size = ReadableSize(20);

        let regions = vec![
            (region_id(1, 1), 190), // replay_size = 50
            (region_id(1, 2), 180), // replay_size = 100
            (region_id(1, 3), 199), // replay_size = 5
            (region_id(1, 4), 200), // replay_size = 0
        ];

        let result = filter_regions_by_replay_size(
            topic,
            regions.into_iter(),
            avg_record_size,
            latest_entry_id,
            flush_trigger_size,
        );
        // Only regions 1,1 and 1,2 should be flushed
        assert_eq!(result, vec![region_id(1, 1), region_id(1, 2)]);
    }

    #[test]
    fn test_filter_regions_below_topic_pruned_entry_id_none() {
        let topic = "test_topic";
        let regions = vec![(region_id(1, 1), 90), (region_id(1, 2), 100)];

        let result = filter_regions_below_topic_pruned_entry_id(topic, regions.into_iter(), None);

        assert!(result.is_empty());
    }

    #[test]
    fn test_filter_regions_below_topic_pruned_entry_id() {
        let topic = "test_topic";
        let regions = vec![
            (region_id(1, 1), 99),  // below the topic pruned entry id
            (region_id(1, 2), 100), // equal to the topic pruned entry id
            (region_id(1, 3), 101), // above the topic pruned entry id
            (region_id(1, 4), 80),  // below the topic pruned entry id
        ];

        let result =
            filter_regions_below_topic_pruned_entry_id(topic, regions.into_iter(), Some(100));

        assert_eq!(result, vec![region_id(1, 1), region_id(1, 4)]);
    }

    fn metric_leader_region(replay_entry_id: u64, metadata_replay_entry_id: u64) -> LeaderRegion {
        LeaderRegion {
            datanode_id: 1,
            manifest: LeaderRegionManifestInfo::Metric {
                data_manifest_version: 1,
                data_flushed_entry_id: replay_entry_id,
                data_topic_latest_entry_id: 0,
                metadata_manifest_version: 1,
                metadata_flushed_entry_id: metadata_replay_entry_id,
                metadata_topic_latest_entry_id: 0,
            },
            has_pending_tails: false,
        }
    }

    fn mito_leader_region(replay_entry_id: u64) -> LeaderRegion {
        LeaderRegion {
            datanode_id: 1,
            manifest: LeaderRegionManifestInfo::Mito {
                manifest_version: 1,
                flushed_entry_id: replay_entry_id,
                topic_latest_entry_id: 0,
            },
            has_pending_tails: false,
        }
    }

    #[test]
    fn test_should_persist_region_checkpoint() {
        // `persisted` is none
        let current = metric_leader_region(100, 10);
        let result = should_persist_region_checkpoint(&current, None).unwrap();
        assert_eq!(result, ReplayCheckpoint::new(100, Some(10)));

        // `persisted.entry_id` is less than `current.manifest.replay_entry_id()`
        let current = mito_leader_region(100);
        let result =
            should_persist_region_checkpoint(&current, Some(ReplayCheckpoint::new(90, None)))
                .unwrap();
        assert_eq!(result, ReplayCheckpoint::new(100, None));

        let current = metric_leader_region(100, 10);
        let result =
            should_persist_region_checkpoint(&current, Some(ReplayCheckpoint::new(90, Some(10))))
                .unwrap();
        assert_eq!(result, ReplayCheckpoint::new(100, Some(10)));

        // `persisted.metadata_entry_id` is less than `current.manifest.metadata_replay_entry_id()`
        let current = metric_leader_region(100, 10);
        let result =
            should_persist_region_checkpoint(&current, Some(ReplayCheckpoint::new(100, Some(8))))
                .unwrap();
        assert_eq!(result, ReplayCheckpoint::new(100, Some(10)));

        // `persisted.metadata_entry_id` is none
        let current = metric_leader_region(100, 10);
        let result =
            should_persist_region_checkpoint(&current, Some(ReplayCheckpoint::new(100, None)))
                .unwrap();
        assert_eq!(result, ReplayCheckpoint::new(100, Some(10)));

        // `current.manifest.metadata_replay_entry_id()` is none
        let current = mito_leader_region(100);
        let result =
            should_persist_region_checkpoint(&current, Some(ReplayCheckpoint::new(100, Some(8))))
                .is_none();
        assert!(result);

        // `persisted.entry_id` is equal to `current.manifest.replay_entry_id()`
        let current = metric_leader_region(100, 10);
        let result =
            should_persist_region_checkpoint(&current, Some(ReplayCheckpoint::new(100, Some(10))));
        assert!(result.is_none());
        let current = mito_leader_region(100);
        let result =
            should_persist_region_checkpoint(&current, Some(ReplayCheckpoint::new(100, None)));
        assert!(result.is_none());

        // `persisted.entry_id` is less than `current.manifest.replay_entry_id()`
        // `persisted.metadata_entry_id` is greater than `current.manifest.metadata_replay_entry_id()`
        let current = metric_leader_region(80, 11);
        let result =
            should_persist_region_checkpoint(&current, Some(ReplayCheckpoint::new(90, Some(10))));
        assert!(result.is_none());
        let current = mito_leader_region(80);
        let result =
            should_persist_region_checkpoint(&current, Some(ReplayCheckpoint::new(90, Some(10))));
        assert!(result.is_none());
    }

    fn new_checkpoint_test_trigger() -> (RegionFlushTrigger, TableMetadataManagerRef) {
        new_checkpoint_test_trigger_with(Arc::new(MemoryKvBackend::new()))
    }

    fn new_checkpoint_test_trigger_with(
        kv_backend: KvBackendRef,
    ) -> (RegionFlushTrigger, TableMetadataManagerRef) {
        let table_metadata_manager = Arc::new(TableMetadataManager::new(kv_backend.clone()));
        let mailbox_sequence =
            SequenceBuilder::new("test_persist_region_checkpoints", kv_backend).build();
        let mailbox_ctx = MailboxContext::new(mailbox_sequence);

        let (trigger, _ticker) = RegionFlushTrigger::new(
            table_metadata_manager.clone(),
            Arc::new(LeaderRegionRegistry::new()),
            Arc::new(TopicStatsRegistry::default()),
            mailbox_ctx.mailbox().clone(),
            "127.0.0.1:3002".to_string(),
            ReadableSize(1),
            ReadableSize(1),
            DEFAULT_REGION_FLUSH_TRIGGER_INTERVAL,
            DEFAULT_PERIODIC_CHECKPOINT_PERSIST_INTERVAL,
        );
        (trigger, table_metadata_manager)
    }

    #[tokio::test]
    async fn test_persist_region_checkpoints_fits_transaction_budget() {
        let kv_backend = Arc::new(TxnOpLimitKvBackend {
            inner: Arc::new(MemoryKvBackend::new()),
            max_txn_ops: 4,
            txn_op_counts: Mutex::new(Vec::new()),
        });
        let (trigger, table_metadata_manager) =
            new_checkpoint_test_trigger_with(kv_backend.clone());
        let topic = "test_topic";
        let regions = (1..=3).map(|n| region_id(1, n)).collect::<Vec<_>>();
        for region in &regions {
            table_metadata_manager
                .topic_region_manager()
                .put(TopicRegionKey::new(*region, topic))
                .await
                .unwrap();
        }
        let topic_regions = regions
            .iter()
            .map(|region| (*region, TopicRegionValue::new(None)))
            .collect::<HashMap<_, _>>();
        let leader_regions = regions
            .iter()
            .map(|region| (*region, mito_leader_region(100)))
            .collect::<HashMap<_, _>>();
        kv_backend.txn_op_counts.lock().unwrap().clear();

        let written_region_ids = trigger
            .persist_region_checkpoints(topic, &regions, &topic_regions, &leader_regions)
            .await
            .unwrap();

        assert_eq!(written_region_ids.len(), regions.len());
        assert_eq!(*kv_backend.txn_op_counts.lock().unwrap(), vec![4, 2]);
    }

    #[tokio::test]
    async fn test_persist_region_checkpoints_returns_written_region_ids() {
        let (trigger, table_metadata_manager) = new_checkpoint_test_trigger();
        let topic = "test_topic";
        let region_to_write = region_id(1, 1);
        table_metadata_manager
            .topic_region_manager()
            .put(TopicRegionKey::new(region_to_write, topic))
            .await
            .unwrap();
        let region_already_persisted = region_id(1, 2);
        let region_without_leader = region_id(1, 3);
        let topic_regions = HashMap::from([
            (region_to_write, TopicRegionValue::new(None)),
            (
                region_already_persisted,
                TopicRegionValue::new(Some(ReplayCheckpoint::new(100, None))),
            ),
            (region_without_leader, TopicRegionValue::new(None)),
        ]);
        let leader_regions = HashMap::from([
            (region_to_write, mito_leader_region(100)),
            (region_already_persisted, mito_leader_region(100)),
        ]);

        let written_region_ids = trigger
            .persist_region_checkpoints(
                topic,
                &[
                    region_to_write,
                    region_already_persisted,
                    region_without_leader,
                ],
                &topic_regions,
                &leader_regions,
            )
            .await
            .unwrap();

        assert_eq!(written_region_ids, vec![region_to_write]);
        let persisted = table_metadata_manager
            .topic_region_manager()
            .get(TopicRegionKey::new(region_to_write, topic))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(persisted.checkpoint, Some(ReplayCheckpoint::new(100, None)));
        let skipped = table_metadata_manager
            .topic_region_manager()
            .get(TopicRegionKey::new(region_already_persisted, topic))
            .await
            .unwrap();
        assert!(skipped.is_none());
    }

    #[tokio::test]
    async fn test_persist_region_checkpoints_does_not_recreate_dropped_keys() {
        let (trigger, table_metadata_manager) = new_checkpoint_test_trigger();
        let topic = "test_topic";
        let live_region = region_id(1, 1);
        let dropped_region = region_id(2, 1);
        table_metadata_manager
            .topic_region_manager()
            .put(TopicRegionKey::new(live_region, topic))
            .await
            .unwrap();
        // Both regions were read from KV before a DROP TABLE deleted `dropped_region`'s key.
        let topic_regions = HashMap::from([
            (live_region, TopicRegionValue::new(None)),
            (dropped_region, TopicRegionValue::new(None)),
        ]);
        let leader_regions = HashMap::from([
            (live_region, mito_leader_region(100)),
            (dropped_region, mito_leader_region(100)),
        ]);

        let written_region_ids = trigger
            .persist_region_checkpoints(
                topic,
                &[live_region, dropped_region],
                &topic_regions,
                &leader_regions,
            )
            .await
            .unwrap();

        assert!(written_region_ids.is_empty());
        let regions = table_metadata_manager
            .topic_region_manager()
            .regions(topic)
            .await
            .unwrap();
        assert_eq!(regions.len(), 1);
        assert!(regions[&live_region].checkpoint.is_none());
    }

    #[tokio::test]
    async fn test_send_flush_instructions_payload_includes_remote_wal_prune_reason() {
        let kv_backend = Arc::new(MemoryKvBackend::new());
        let table_metadata_manager = Arc::new(TableMetadataManager::new(kv_backend.clone()));
        let leader_region_registry = Arc::new(LeaderRegionRegistry::new());
        let topic_stats_registry = Arc::new(TopicStatsRegistry::default());
        let mailbox_sequence =
            SequenceBuilder::new("test_remote_wal_prune_flush_reason", kv_backend).build();
        let mut mailbox_ctx = MailboxContext::new(mailbox_sequence);

        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        mailbox_ctx
            .insert_heartbeat_response_receiver(Channel::Datanode(1), tx)
            .await;

        let (trigger, _ticker) = RegionFlushTrigger::new(
            table_metadata_manager.clone(),
            leader_region_registry.clone(),
            topic_stats_registry,
            mailbox_ctx.mailbox().clone(),
            "127.0.0.1:3002".to_string(),
            ReadableSize(1),
            ReadableSize(1),
            DEFAULT_REGION_FLUSH_TRIGGER_INTERVAL,
            DEFAULT_PERIODIC_CHECKPOINT_PERSIST_INTERVAL,
        );

        let topic = "test_topic".to_string();
        new_wal_prune_metadata(
            table_metadata_manager,
            leader_region_registry,
            1,
            1,
            &[0],
            topic,
        )
        .await;

        let region_id = RegionId::new(0, 0);
        trigger.send_flush_instructions(&[region_id]).await.unwrap();

        let response = rx.recv().await.unwrap().unwrap();
        let msg = response.mailbox_message.unwrap();
        let instruction = HeartbeatMailbox::json_instruction(&msg).unwrap();
        let Instruction::FlushRegions(flush_regions) = instruction else {
            panic!("Expected FlushRegions instruction");
        };

        assert_eq!(flush_regions.region_ids, vec![region_id]);
        assert_eq!(flush_regions.strategy, FlushStrategy::Async);
        assert_eq!(
            flush_regions.reason,
            Some(RegionFlushReason::RemoteWalPrune)
        );
    }
}
