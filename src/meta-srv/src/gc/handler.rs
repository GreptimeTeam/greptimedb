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
use std::time::Instant;

use common_catalog::consts::MITO_ENGINE;
use common_meta::datanode::{RegionManifestInfo, RegionStat};
use common_meta::peer::Peer;
use common_procedure::ProcedureContext;
use common_telemetry::tracing::Instrument as _;
use common_telemetry::{debug, error, info, warn};
use futures::StreamExt;
use itertools::Itertools;
use ordered_float::OrderedFloat;
use snafu::OptionExt;
use store_api::region_engine::RegionRole;
use store_api::storage::{GcReport, RegionId};
use table::metadata::TableId;

use crate::error::Result;
use crate::gc::Region2Peers;
use crate::gc::candidate::GcCandidate;
use crate::gc::dropped::DroppedRegionCollector;
use crate::gc::scheduler::{GcJobReport, GcScheduler};
use crate::gc::tracker::RegionGcInfo;
use crate::metrics::METRIC_META_GC_CANDIDATE_REGIONS;

/// The regions the table routes can dispatch to, with each region's leader peer.
struct DispatchableRegions {
    table_to_region_stats: HashMap<TableId, Vec<RegionStat>>,
    /// Leader peer of every retained region, keyed by region id.
    region_peers: HashMap<RegionId, Peer>,
}

impl GcScheduler {
    pub(crate) async fn trigger_gc(
        &self,
        procedure_context: ProcedureContext,
    ) -> Result<GcJobReport> {
        let start_time = Instant::now();
        info!("Starting GC cycle");

        // limit gc region scope to regions whose datanode have reported stats(by heartbeat)
        let table_to_region_stats = self
            .ctx
            .get_table_to_region_stats()
            .instrument(common_telemetry::tracing::info_span!(
                "meta_gc_get_region_stats"
            ))
            .await?;
        info!(
            "Fetched region stats for {} tables",
            table_to_region_stats.len()
        );

        // Only regions the table routes can dispatch to may enter the candidate pool,
        // so a region that cannot be dispatched cannot hold a candidate slot either.
        let DispatchableRegions {
            table_to_region_stats,
            region_peers,
        } = self
            .restrict_to_dispatchable_regions(table_to_region_stats)
            .instrument(common_telemetry::tracing::info_span!(
                "meta_gc_filter_dispatchable_regions"
            ))
            .await;

        let per_table_candidates = self
            .select_gc_candidates(&table_to_region_stats)
            .instrument(common_telemetry::tracing::info_span!(
                "meta_gc_select_candidates"
            ))
            .await?;

        let table_reparts = self
            .ctx
            .get_table_reparts()
            .instrument(common_telemetry::tracing::info_span!(
                "meta_gc_get_table_reparts"
            ))
            .await?;
        let dropped_collector =
            DroppedRegionCollector::new(self.ctx.as_ref(), &self.config, &self.region_gc_tracker);
        let dropped_assignment = dropped_collector
            .collect_and_assign(&table_reparts)
            .instrument(common_telemetry::tracing::info_span!(
                "meta_gc_collect_dropped_regions"
            ))
            .await?;
        let candidate_count: usize = per_table_candidates.values().map(|c| c.len()).sum();
        let dropped_count: usize = dropped_assignment
            .regions_by_peer
            .values()
            .map(|regions| regions.len())
            .sum();
        METRIC_META_GC_CANDIDATE_REGIONS.set((candidate_count + dropped_count) as i64);

        if per_table_candidates.is_empty() && dropped_assignment.regions_by_peer.is_empty() {
            info!("No GC candidates found, skipping GC cycle");
            return Ok(Default::default());
        }

        let mut datanode_to_candidates = common_telemetry::tracing::info_span!(
            "meta_gc_aggregate_by_datanode"
        )
        .in_scope(|| self.aggregate_candidates_by_datanode(per_table_candidates, &region_peers))?;

        self.merge_dropped_regions(&mut datanode_to_candidates, &dropped_assignment);

        if datanode_to_candidates.is_empty() {
            info!("No valid datanode candidates found, skipping GC cycle");
            return Ok(Default::default());
        }

        let report = self
            .parallel_process_datanodes(
                datanode_to_candidates,
                dropped_assignment.force_full_listing,
                dropped_assignment.region_routes_override,
                procedure_context,
            )
            .instrument(common_telemetry::tracing::info_span!(
                "meta_gc_dispatch_to_datanodes"
            ))
            .await;

        let duration = start_time.elapsed();
        match &report {
            GcJobReport::PerDatanode {
                per_datanode_reports,
                failed_datanodes,
            } => {
                info!(
                    "Finished GC cycle. Processed {} datanodes ({} failed). Duration: {:?}",
                    per_datanode_reports.len(),
                    failed_datanodes.len(),
                    duration
                );
            }
            GcJobReport::Combined { report } => {
                info!(
                    "Finished GC cycle with combined report. Deleted files: {}, deleted indexes: {}. Duration: {:?}",
                    report.deleted_files.len(),
                    report.deleted_indexes.len(),
                    duration
                );
            }
        }
        debug!("Detailed GC Job Report: {report:#?}");

        Ok(report)
    }

    /// Keeps only the regions the current table routes can dispatch to, i.e. those whose
    /// route entry carries a leader peer, together with those leader peers.
    ///
    /// A candidate must be dispatchable: age resets only when a region is dispatched, so a
    /// region the route cannot reach keeps the age it grew and holds a seat on every tick.
    /// A table whose route cannot be read is skipped for this tick.
    async fn restrict_to_dispatchable_regions(
        &self,
        table_to_region_stats: HashMap<TableId, Vec<RegionStat>>,
    ) -> DispatchableRegions {
        let mut dispatchable = HashMap::with_capacity(table_to_region_stats.len());
        let mut region_peers = HashMap::new();

        for (table_id, region_stats) in table_to_region_stats {
            // The table may have been dropped after its regions last reported stats.
            let (physical_table_id, table_route) = match self.ctx.get_table_route(table_id).await {
                Ok(route) => route,
                Err(e) => {
                    warn!(e; "Skipping GC for table {table_id}: failed to get table route");
                    continue;
                }
            };

            // Skip logical tables.
            if physical_table_id != table_id {
                continue;
            }

            region_peers.extend(
                table_route
                    .region_routes
                    .into_iter()
                    .filter_map(|region_route| {
                        let region_id = region_route.region.id;
                        region_route.leader_peer.map(|peer| (region_id, peer))
                    }),
            );

            let mut kept = Vec::with_capacity(region_stats.len());
            for region_stat in region_stats {
                if region_peers.contains_key(&region_stat.id) {
                    kept.push(region_stat);
                } else {
                    debug!(
                        "Skipping region {} of table {}: no leader peer in the table route",
                        region_stat.id, table_id
                    );
                }
            }
            if !kept.is_empty() {
                dispatchable.insert(table_id, kept);
            }
        }

        DispatchableRegions {
            table_to_region_stats: dispatchable,
            region_peers,
        }
    }

    fn merge_dropped_regions(
        &self,
        datanode_to_candidates: &mut HashMap<Peer, Vec<(TableId, GcCandidate)>>,
        assignment: &crate::gc::dropped::DroppedRegionAssignment,
    ) {
        for (peer, dropped_infos) in &assignment.regions_by_peer {
            let entry = datanode_to_candidates.entry(peer.clone()).or_default();
            for info in dropped_infos {
                entry.push((info.table_id, dropped_candidate(info.region_id)));
            }
        }
    }

    pub(crate) fn aggregate_candidates_by_datanode(
        &self,
        per_table_candidates: HashMap<TableId, Vec<GcCandidate>>,
        region_peers: &HashMap<RegionId, Peer>,
    ) -> Result<HashMap<Peer, Vec<(TableId, GcCandidate)>>> {
        let mut datanode_to_candidates: HashMap<Peer, Vec<(TableId, GcCandidate)>> = HashMap::new();

        for (table_id, candidates) in per_table_candidates {
            for candidate in candidates {
                let peer = region_peers.get(&candidate.region_id).with_context(|| {
                    crate::error::UnexpectedSnafu {
                        violated: format!(
                            "GC candidate region {} of table {table_id} has no leader peer",
                            candidate.region_id
                        ),
                    }
                })?;
                datanode_to_candidates
                    .entry(peer.clone())
                    .or_default()
                    .push((table_id, candidate));
            }
        }

        info!(
            "Aggregated GC candidates for {} datanodes",
            datanode_to_candidates.len()
        );
        Ok(datanode_to_candidates)
    }

    /// Process multiple datanodes concurrently with limited parallelism.
    pub(crate) async fn parallel_process_datanodes(
        &self,
        datanode_to_candidates: HashMap<Peer, Vec<(TableId, GcCandidate)>>,
        force_full_listing_by_peer: HashMap<Peer, HashSet<RegionId>>,
        region_routes_override_by_peer: HashMap<Peer, Region2Peers>,
        procedure_context: ProcedureContext,
    ) -> GcJobReport {
        let mut per_datanode_reports = HashMap::new();
        let mut failed_datanodes: HashMap<_, Vec<_>> = HashMap::new();

        // Create a stream of datanode GC tasks with limited concurrency
        let results: Vec<_> = futures::stream::iter(
            datanode_to_candidates
                .into_iter()
                .filter(|(_, candidates)| !candidates.is_empty()),
        )
        .map(|(peer, candidates)| {
            let scheduler = self;
            let peer_clone = peer.clone();
            let force_full_listing = force_full_listing_by_peer
                .get(&peer)
                .cloned()
                .unwrap_or_default();
            let region_routes_override = region_routes_override_by_peer
                .get(&peer)
                .cloned()
                .unwrap_or_default();
            let procedure_context = procedure_context.clone();
            async move {
                (
                    peer,
                    scheduler
                        .process_datanode_gc(
                            peer_clone,
                            candidates,
                            force_full_listing,
                            region_routes_override,
                            procedure_context,
                        )
                        .await,
                )
            }
        })
        .buffer_unordered(self.config.effective_max_concurrent_datanodes())
        .collect()
        .await;

        // Process all datanode GC results and collect regions that need retry from table reports
        for (peer, result) in results {
            match result {
                Ok(dn_report) => {
                    per_datanode_reports.insert(peer.id, dn_report);
                }
                Err(e) => {
                    error!(e; "Failed to process datanode GC for peer {}", peer);
                    // Note: We don't have a direct way to map peer to table_id here,
                    // so we just log the error. The table_reports will contain individual region failures.
                    failed_datanodes.entry(peer.id).or_default().push(e);
                }
            }
        }

        GcJobReport::PerDatanode {
            per_datanode_reports,
            failed_datanodes,
        }
    }

    /// Process GC for a single datanode with all its candidate regions.
    /// Returns the table reports for this datanode.
    pub(crate) async fn process_datanode_gc(
        &self,
        peer: Peer,
        candidates: Vec<(TableId, GcCandidate)>,
        force_full_listing: HashSet<RegionId>,
        mut region_routes_override: Region2Peers,
        procedure_context: ProcedureContext,
    ) -> Result<GcReport> {
        info!(
            "Starting GC for datanode {} with {} candidate regions",
            peer,
            candidates.len()
        );

        if candidates.is_empty() {
            return Ok(Default::default());
        }

        let all_region_ids: Vec<RegionId> = candidates.iter().map(|(_, c)| c.region_id).collect();
        let batch_full_listing_decisions = self
            .batch_should_use_full_listing(&all_region_ids, &force_full_listing)
            .await;

        let mut combined_report = GcReport::default();

        for full_file_listing in [false, true] {
            let chunks = split_regions_by_table_chunk(
                &batch_full_listing_decisions,
                full_file_listing,
                self.config.max_concurrent_tables,
            );
            for chunk_regions in chunks {
                let mut chunk_overrides = Region2Peers::new();
                for region_id in &chunk_regions {
                    if let Some(route) = region_routes_override.remove(region_id) {
                        chunk_overrides.insert(*region_id, route);
                    }
                }

                let mode = if full_file_listing { "full" } else { "fast" };
                match self
                    .ctx
                    .gc_regions(
                        &chunk_regions,
                        full_file_listing,
                        self.config.mailbox_timeout,
                        chunk_overrides,
                        procedure_context.clone(),
                    )
                    .instrument(common_telemetry::tracing::info_span!(
                        "meta_gc_call_datanode",
                        peer = %peer,
                        mode = mode,
                        region_count = chunk_regions.len()
                    ))
                    .await
                {
                    Ok(report) => combined_report.merge(report),
                    Err(e) => {
                        error!(
                            e; "Failed to GC regions {:?} on datanode {}",
                            chunk_regions, peer,
                        );

                        combined_report.need_retry_regions.extend(chunk_regions);
                    }
                }
            }
        }

        for (region_id, need_full) in batch_full_listing_decisions {
            let did_full = need_full
                && combined_report.processed_regions.contains(&region_id)
                && !combined_report.need_retry_regions.contains(&region_id);
            self.update_full_listing_time(region_id, did_full).await;
        }

        info!(
            "Completed GC for datanode {}: {} regions processed",
            peer,
            all_region_ids.len()
        );

        Ok(combined_report)
    }

    async fn batch_should_use_full_listing(
        &self,
        region_ids: &[RegionId],
        force_full_listing: &HashSet<RegionId>,
    ) -> HashMap<RegionId, bool> {
        let mut result = HashMap::new();
        let mut gc_tracker = self.region_gc_tracker.lock().await;
        let now = Instant::now();
        for &region_id in region_ids {
            if force_full_listing.contains(&region_id) {
                gc_tracker
                    .entry(region_id)
                    .and_modify(|info| {
                        info.last_full_listing_time = Some(now);
                        info.last_gc_time = now;
                    })
                    .or_insert_with(|| RegionGcInfo {
                        last_gc_time: now,
                        last_full_listing_time: Some(now),
                    });
                result.insert(region_id, true);
                continue;
            }
            let use_full_listing = {
                if let Some(gc_info) = gc_tracker.get(&region_id) {
                    if let Some(last_full_listing) = gc_info.last_full_listing_time {
                        // check if pass cooling down interval after last full listing
                        let elapsed = now.saturating_duration_since(last_full_listing);
                        elapsed >= self.config.full_file_listing_interval
                    } else {
                        // Never did full listing for this region, do it now
                        true
                    }
                } else {
                    // First time GC for this region, skip doing full listing, for this time
                    gc_tracker.insert(
                        region_id,
                        RegionGcInfo {
                            last_gc_time: now,
                            last_full_listing_time: Some(now),
                        },
                    );
                    false
                }
            };
            result.insert(region_id, use_full_listing);
        }
        result
    }
}

fn split_regions_by_table_chunk(
    full_listing_decisions: &HashMap<RegionId, bool>,
    full_file_listing: bool,
    max_tables: usize,
) -> Vec<Vec<RegionId>> {
    let max_tables = max_tables.max(1);
    let mut table_groups: Vec<Vec<RegionId>> = full_listing_decisions
        .iter()
        .filter_map(|(&region_id, &use_full_listing)| {
            (use_full_listing == full_file_listing).then_some(region_id)
        })
        .into_group_map_by(|region_id| region_id.table_id())
        .into_values()
        .collect();
    table_groups.sort_by_key(|regions| regions[0].table_id());
    table_groups
        .chunks(max_tables)
        .map(|chunk| chunk.iter().flatten().copied().collect())
        .collect()
}

fn dropped_candidate(region_id: RegionId) -> GcCandidate {
    GcCandidate {
        region_id,
        score: OrderedFloat(0.0),
        region_stat: dropped_region_stat(region_id),
    }
}

fn dropped_region_stat(region_id: RegionId) -> RegionStat {
    RegionStat {
        id: region_id,
        rcus: 0,
        wcus: 0,
        approximate_bytes: 0,
        engine: MITO_ENGINE.to_string(),
        role: RegionRole::Leader,
        num_rows: 0,
        memtable_size: 0,
        manifest_size: 0,
        sst_size: 0,
        sst_num: 0,
        index_size: 0,
        region_manifest: RegionManifestInfo::Mito {
            manifest_version: 0,
            flushed_entry_id: 0,
            file_removed_cnt: 0,
        },
        written_bytes: 0,
        ingested_parquet_bytes: 0,
        query_cpu_time: 0,
        query_scanned_bytes: 0,
        data_topic_latest_entry_id: 0,
        metadata_topic_latest_entry_id: 0,
        min_timestamp: None,
        max_timestamp: None,
        has_pending_tails: false,
        compaction_progress: None,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::Arc;
    use std::time::Duration;

    use common_meta::key::table_repart::TableRepartValue;
    use tokio::sync::Semaphore;

    use super::*;
    use crate::gc::GcSchedulerOptions;
    use crate::gc::mock::{
        TEST_REGION_SIZE_200MB, TestEnv, mock_region_stat, new_empty_report_with,
    };

    async fn process_regions(env: &TestEnv, regions: &[RegionId]) -> GcReport {
        env.scheduler
            .process_datanode_gc(
                Peer::new(1, ""),
                regions
                    .iter()
                    .map(|&region| (region.table_id(), dropped_candidate(region)))
                    .collect(),
                HashSet::new(),
                HashMap::new(),
                ProcedureContext::default(),
            )
            .await
            .unwrap()
    }

    fn repart(src: RegionId, dst: RegionId) -> TableRepartValue {
        let mut value = TableRepartValue::new();
        value.src_to_dst.insert(src, BTreeSet::from([dst]));
        value
    }

    #[tokio::test]
    async fn test_gc_skipped_full_listing_does_not_reset_timer() {
        let mut env = TestEnv::new();
        env.scheduler.config.full_file_listing_interval = Duration::ZERO;
        let region = RegionId::new(1, 1);
        let old = Instant::now();
        env.scheduler.region_gc_tracker.lock().await.insert(
            region,
            RegionGcInfo {
                last_gc_time: old,
                last_full_listing_time: Some(old),
            },
        );
        // A skipped region can still have an empty deleted-files entry, but is not processed.
        env.ctx.gc_reports.lock().unwrap().insert(
            region,
            GcReport {
                deleted_files: HashMap::from([(region, vec![])]),
                ..Default::default()
            },
        );

        let report = process_regions(&env, &[region]).await;
        assert!(!report.processed_regions.contains(&region));
        assert!(!report.need_retry_regions.contains(&region));
        let tracker = env.scheduler.region_gc_tracker.lock().await;
        assert_eq!(tracker[&region].last_full_listing_time, Some(old));
        assert!(tracker[&region].last_gc_time > old);
    }

    /// Only a full listing that is processed *and* does not need retry advances the
    /// full-listing timer; fast listings never touch it.
    #[tokio::test]
    async fn test_gc_full_listing_timer_only_advances_when_fully_listed() {
        let mut env = TestEnv::new();
        env.scheduler.config.full_file_listing_interval = Duration::from_secs(3600);
        let full = RegionId::new(1, 1);
        let retry = RegionId::new(1, 2);
        let fast = RegionId::new(1, 3);
        // Past the interval, so both regions are listed fully without forcing.
        let due = Instant::now() - Duration::from_secs(7200);
        let recent = Instant::now();
        {
            let mut tracker = env.scheduler.region_gc_tracker.lock().await;
            tracker.insert(
                full,
                RegionGcInfo {
                    last_gc_time: due,
                    last_full_listing_time: Some(due),
                },
            );
            tracker.insert(
                retry,
                RegionGcInfo {
                    last_gc_time: due,
                    last_full_listing_time: Some(due),
                },
            );
            // Full listed recently, so it is fast listed this round.
            tracker.insert(
                fast,
                RegionGcInfo {
                    last_gc_time: recent,
                    last_full_listing_time: Some(recent),
                },
            );
        }
        {
            let mut reports = env.ctx.gc_reports.lock().unwrap();
            reports.insert(full, new_empty_report_with([full]));
            reports.insert(
                retry,
                GcReport {
                    processed_regions: HashSet::from([retry]),
                    need_retry_regions: HashSet::from([retry]),
                    ..Default::default()
                },
            );
            reports.insert(fast, new_empty_report_with([fast]));
        }

        let report = process_regions(&env, &[full, retry, fast]).await;
        assert_eq!(report.processed_regions, HashSet::from([full, retry, fast]));
        assert_eq!(report.need_retry_regions, HashSet::from([retry]));
        // One fast batch and one full batch.
        assert_eq!(*env.ctx.gc_regions_calls.lock().unwrap(), 2);
        {
            let tracker = env.scheduler.region_gc_tracker.lock().await;
            assert!(tracker[&full].last_full_listing_time.unwrap() > due);
            assert_eq!(tracker[&retry].last_full_listing_time, Some(due));
            assert_eq!(tracker[&fast].last_full_listing_time, Some(recent));
        }

        // The next ordinary round repeats the full listing only where it did not complete.
        let next_full_listing = env
            .scheduler
            .batch_should_use_full_listing(&[full, retry, fast], &HashSet::new())
            .await;
        assert!(!next_full_listing[&full]);
        assert!(next_full_listing[&retry]);
        assert!(!next_full_listing[&fast]);
    }

    #[tokio::test]
    async fn test_trigger_gc_batches_datanode_regions_by_table_chunks() {
        let peer = Peer::new(1, "");
        let table_regions: HashMap<TableId, Vec<RegionId>> = HashMap::from([
            (1, vec![RegionId::new(1, 1), RegionId::new(1, 2)]),
            (2, vec![RegionId::new(2, 1)]),
            (3, vec![RegionId::new(3, 1)]),
            (4, vec![RegionId::new(4, 1)]),
        ]);
        let dropped_regions = [
            RegionId::new(1, 99),
            RegionId::new(3, 99),
            RegionId::new(4, 99),
        ];

        let table_to_region_stats: HashMap<TableId, Vec<RegionStat>> = table_regions
            .iter()
            .map(|(table_id, regions)| {
                (
                    *table_id,
                    regions
                        .iter()
                        .map(|&region_id| {
                            mock_region_stat(
                                region_id,
                                RegionRole::Leader,
                                TEST_REGION_SIZE_200MB,
                                10,
                            )
                        })
                        .collect(),
                )
            })
            .collect();
        let table_routes: HashMap<TableId, (TableId, Vec<(RegionId, Peer)>)> = table_regions
            .iter()
            .map(|(table_id, regions)| {
                (
                    *table_id,
                    (
                        *table_id,
                        regions.iter().map(|&r| (r, peer.clone())).collect(),
                    ),
                )
            })
            .collect();
        let table_reparts: HashMap<TableId, TableRepartValue> = HashMap::from([
            (1, repart(dropped_regions[0], RegionId::new(1, 1))),
            (3, repart(dropped_regions[1], RegionId::new(3, 1))),
            (4, repart(dropped_regions[2], RegionId::new(4, 1))),
        ]);
        let gc_reports: HashMap<RegionId, GcReport> = table_regions
            .values()
            .flatten()
            .copied()
            .chain(dropped_regions.iter().copied())
            .map(|region_id| (region_id, new_empty_report_with([region_id])))
            .collect();

        let mut env = TestEnv::new().with_table_routes(table_routes);
        *env.ctx.table_to_region_stats.lock().unwrap() = Some(table_to_region_stats);
        *env.ctx.table_reparts.lock().unwrap() = table_reparts;
        *env.ctx.gc_reports.lock().unwrap() = gc_reports;
        env.scheduler.config = GcSchedulerOptions {
            max_concurrent_tables: 2,
            mailbox_timeout: Duration::from_secs(9),
            ..Default::default()
        };
        let report = env
            .scheduler
            .trigger_gc(ProcedureContext::default())
            .await
            .unwrap();

        let GcJobReport::PerDatanode {
            per_datanode_reports,
            failed_datanodes,
        } = report
        else {
            panic!("expected per-datanode report");
        };
        assert!(failed_datanodes.is_empty());
        let dn_report = per_datanode_reports.get(&peer.id).unwrap();
        let expected_all: HashSet<RegionId> = table_regions
            .values()
            .flatten()
            .copied()
            .chain(dropped_regions.iter().copied())
            .collect();
        assert_eq!(dn_report.processed_regions, expected_all);
        assert!(dn_report.need_retry_regions.is_empty());

        let calls = env.ctx.dispatch_log.lock().unwrap().clone();
        let sorted_calls: Vec<(bool, Vec<RegionId>, Vec<RegionId>)> = calls
            .iter()
            .map(|call| {
                let mut overrides: Vec<RegionId> =
                    call.region_routes_override.keys().copied().collect();
                overrides.sort_unstable();
                (call.full, call.region_ids.clone(), overrides)
            })
            .collect();
        let expected_calls: Vec<(bool, Vec<RegionId>, Vec<RegionId>)> = vec![
            (
                false,
                vec![
                    RegionId::new(1, 1),
                    RegionId::new(1, 2),
                    RegionId::new(2, 1),
                ],
                vec![],
            ),
            (
                false,
                vec![RegionId::new(3, 1), RegionId::new(4, 1)],
                vec![],
            ),
            (
                true,
                vec![RegionId::new(1, 99), RegionId::new(3, 99)],
                vec![RegionId::new(1, 99), RegionId::new(3, 99)],
            ),
            (true, vec![RegionId::new(4, 99)], vec![RegionId::new(4, 99)]),
        ];
        assert_eq!(sorted_calls, expected_calls);
        for call in &calls {
            assert_eq!(call.timeout, Duration::from_secs(9));
            assert!(
                call.region_routes_override
                    .values()
                    .all(|(leader, _)| leader == &peer)
            );
        }

        let tracker = env.scheduler.region_gc_tracker.lock().await;
        for region_id in &expected_all {
            assert!(tracker.contains_key(region_id));
            assert!(tracker[region_id].last_full_listing_time.is_some());
        }
    }

    #[tokio::test]
    async fn test_process_datanode_gc_chunk_failure_retries_whole_chunk_and_continues() {
        let mut env = TestEnv::new();
        let peer = Peer::new(1, "");
        let fast_regions = [
            RegionId::new(1, 1),
            RegionId::new(1, 2),
            RegionId::new(2, 1),
            RegionId::new(3, 1),
            RegionId::new(4, 1),
        ];
        let dropped = RegionId::new(5, 99);
        let mut candidates: Vec<(TableId, GcCandidate)> = fast_regions
            .iter()
            .map(|&region_id| (region_id.table_id(), dropped_candidate(region_id)))
            .collect();
        candidates.push((dropped.table_id(), dropped_candidate(dropped)));

        let gc_reports: HashMap<RegionId, GcReport> = fast_regions
            .iter()
            .copied()
            .chain(std::iter::once(dropped))
            .map(|region_id| (region_id, new_empty_report_with([region_id])))
            .collect();
        *env.ctx.gc_reports.lock().unwrap() = gc_reports;
        env.ctx.gc_regions_per_region_errors.lock().unwrap().insert(
            fast_regions[0],
            crate::error::UnexpectedSnafu {
                violated: "simulated chunk failure".to_string(),
            }
            .build(),
        );
        env.scheduler.config.max_concurrent_tables = 2;
        env.scheduler.config.mailbox_timeout = Duration::from_secs(7);

        let mut overrides = Region2Peers::new();
        overrides.insert(dropped, (peer.clone(), Vec::new()));
        let report = env
            .scheduler
            .process_datanode_gc(
                peer,
                candidates,
                HashSet::from([dropped]),
                overrides,
                ProcedureContext::default(),
            )
            .await
            .unwrap();

        let failed_chunk = HashSet::from([
            RegionId::new(1, 1),
            RegionId::new(1, 2),
            RegionId::new(2, 1),
        ]);
        let later_successes = HashSet::from([RegionId::new(3, 1), RegionId::new(4, 1), dropped]);
        assert_eq!(report.need_retry_regions, failed_chunk);
        assert_eq!(report.processed_regions, later_successes);
        assert_eq!(
            report.deleted_files.keys().copied().collect::<HashSet<_>>(),
            later_successes
        );

        let calls = env.ctx.dispatch_log.lock().unwrap().clone();
        assert_eq!(calls.len(), 3);
        assert!(!calls[0].full);
        assert!(!calls[1].full);
        assert!(calls[2].full);
        assert_eq!(
            calls[0].region_ids.iter().copied().collect::<HashSet<_>>(),
            failed_chunk
        );
        assert!(
            calls[0].region_ids.len() > 1
                && calls[0]
                    .region_ids
                    .iter()
                    .all(|region_id| report.need_retry_regions.contains(region_id)),
            "a failed chunk must retry every region it contains"
        );
        assert_eq!(
            calls[1].region_ids.iter().copied().collect::<HashSet<_>>(),
            HashSet::from([RegionId::new(3, 1), RegionId::new(4, 1)])
        );
        assert_eq!(calls[2].region_ids, vec![dropped]);
        assert!(calls[0].region_routes_override.is_empty());
        assert!(calls[1].region_routes_override.is_empty());
        assert_eq!(
            calls[2]
                .region_routes_override
                .keys()
                .copied()
                .collect::<HashSet<_>>(),
            HashSet::from([dropped])
        );
        for call in &calls {
            assert_eq!(call.timeout, Duration::from_secs(7));
        }
        let dispatched: Vec<RegionId> = calls
            .iter()
            .flat_map(|call| call.region_ids.iter().copied())
            .collect();
        assert_eq!(
            dispatched.iter().copied().collect::<HashSet<_>>(),
            failed_chunk
                .union(&later_successes)
                .copied()
                .collect::<HashSet<_>>()
        );
        assert_eq!(dispatched.len(), failed_chunk.len() + later_successes.len());
    }

    #[tokio::test]
    async fn test_parallel_process_datanodes_uses_datanode_concurrency_limit() {
        let mut env = TestEnv::new();
        env.scheduler.config = GcSchedulerOptions {
            max_concurrent_tables: 10,
            max_concurrent_datanodes: Some(4),
            ..Default::default()
        };
        let peers: Vec<Peer> = (1..=6).map(|id| Peer::new(id, "")).collect();
        let mut datanode_to_candidates = HashMap::new();
        let mut gc_reports = HashMap::new();
        let mut expected_regions = HashSet::new();
        for (idx, peer) in peers.iter().enumerate() {
            let table_id = (idx + 1) as TableId;
            let region_id = RegionId::new(table_id, 1);
            datanode_to_candidates
                .insert(peer.clone(), vec![(table_id, dropped_candidate(region_id))]);
            gc_reports.insert(region_id, new_empty_report_with([region_id]));
            expected_regions.insert(region_id);
        }
        *env.ctx.gc_reports.lock().unwrap() = gc_reports;
        let release = Arc::new(Semaphore::new(0));
        *env.ctx.gc_regions_gate.lock().unwrap() = Some(release.clone());

        let ctx = env.ctx.clone();
        let gc = env.scheduler.parallel_process_datanodes(
            datanode_to_candidates,
            HashMap::new(),
            HashMap::new(),
            ProcedureContext::default(),
        );
        tokio::pin!(gc);
        assert!(futures::poll!(gc.as_mut()).is_pending());
        assert_eq!(ctx.dispatch_log.lock().unwrap().len(), 4);

        release.add_permits(6);
        let report = gc.await;
        let GcJobReport::PerDatanode {
            per_datanode_reports,
            failed_datanodes,
        } = report
        else {
            panic!("expected per-datanode report");
        };
        assert!(failed_datanodes.is_empty());
        assert_eq!(per_datanode_reports.len(), peers.len());
        let processed: HashSet<RegionId> = per_datanode_reports
            .values()
            .flat_map(|report| report.processed_regions.iter().copied())
            .collect();
        assert_eq!(processed, expected_regions);
        let calls = ctx.dispatch_log.lock().unwrap();
        assert_eq!(calls.len(), 6);
        let called: HashSet<RegionId> = calls
            .iter()
            .flat_map(|call| call.region_ids.iter().copied())
            .collect();
        assert_eq!(called, expected_regions);
    }
}
