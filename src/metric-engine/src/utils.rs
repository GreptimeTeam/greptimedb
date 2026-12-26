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
use std::sync::{Arc, Mutex, Weak};

use common_telemetry::{info, warn};
use mito2::engine::MitoEngine;
use snafu::ResultExt;
use store_api::metric_engine_consts::{
    MANIFEST_INFO_EXTENSION_KEY, METRIC_DATA_REGION_GROUP, METRIC_METADATA_REGION_GROUP,
};
use store_api::region_engine::{RegionEngine, RegionManifestInfo, RegionStatistic};
use store_api::storage::RegionId;

use crate::error::{Result, SerializeRegionManifestInfoSnafu};

/// Change the given [RegionId]'s region group to [METRIC_METADATA_REGION_GROUP].
pub fn to_metadata_region_id(region_id: RegionId) -> RegionId {
    let table_id = region_id.table_id();
    let region_sequence = region_id.region_sequence();
    RegionId::with_group_and_seq(table_id, METRIC_METADATA_REGION_GROUP, region_sequence)
}

/// Change the given [RegionId]'s region group to [METRIC_DATA_REGION_GROUP].
pub fn to_data_region_id(region_id: RegionId) -> RegionId {
    let table_id = region_id.table_id();
    let region_sequence = region_id.region_sequence();
    RegionId::with_group_and_seq(table_id, METRIC_DATA_REGION_GROUP, region_sequence)
}

/// Retrieves the region statistics for the given [RegionId].
pub fn get_region_statistic(mito: &MitoEngine, region_id: RegionId) -> Option<RegionStatistic> {
    get_region_statistic_with(region_id, |id| mito.region_statistic(id))
}

/// Looks up the data and metadata halves of a physical region and merges their statistics
/// when both are present.
pub(crate) fn get_region_statistic_with(
    region_id: RegionId,
    lookup: impl Fn(RegionId) -> Option<RegionStatistic>,
) -> Option<RegionStatistic> {
    let metadata_region_id = to_metadata_region_id(region_id);
    let data_region_id = to_data_region_id(region_id);

    let metadata_stat = lookup(metadata_region_id);
    let data_stat = lookup(data_region_id);

    match (&metadata_stat, &data_stat) {
        (Some(metadata_stat), Some(data_stat)) => {
            Some(merge_region_statistic(metadata_stat, data_stat))
        }
        _ => {
            warn!(
                "Failed to get region statistic for region {}, metadata_stat: {:?}, data_stat: {:?}",
                region_id, metadata_stat, data_stat
            );
            None
        }
    }
}

fn merge_region_statistic(
    metadata_stat: &RegionStatistic,
    data_stat: &RegionStatistic,
) -> RegionStatistic {
    RegionStatistic {
        num_rows: metadata_stat.num_rows + data_stat.num_rows,
        memtable_size: metadata_stat.memtable_size + data_stat.memtable_size,
        wal_size: metadata_stat.wal_size + data_stat.wal_size,
        manifest_size: metadata_stat.manifest_size + data_stat.manifest_size,
        sst_size: metadata_stat.sst_size + data_stat.sst_size,
        sst_num: metadata_stat.sst_num + data_stat.sst_num,
        index_size: metadata_stat.index_size + data_stat.index_size,
        manifest: RegionManifestInfo::Metric {
            data_flushed_entry_id: data_stat.manifest.data_flushed_entry_id(),
            data_manifest_version: data_stat.manifest.data_manifest_version(),
            metadata_flushed_entry_id: metadata_stat.manifest.data_flushed_entry_id(),
            metadata_manifest_version: metadata_stat.manifest.data_manifest_version(),
        },
        written_bytes: metadata_stat.written_bytes + data_stat.written_bytes,
        ingested_parquet_bytes: metadata_stat.ingested_parquet_bytes
            + data_stat.ingested_parquet_bytes,
        query_cpu_time: data_stat.query_cpu_time,
        query_scanned_bytes: data_stat.query_scanned_bytes,
        data_topic_latest_entry_id: data_stat.data_topic_latest_entry_id,
        metadata_topic_latest_entry_id: metadata_stat.metadata_topic_latest_entry_id,
        // Metadata rows are written at timestamp 0, so merging their bounds would
        // pin every metric region's minimum to the epoch.
        min_timestamp: data_stat.min_timestamp,
        max_timestamp: data_stat.max_timestamp,
        // A repartition flushes the metadata region too, and that flush refuses pending
        // tails, so the metadata region's tails count as well.
        has_pending_tails: metadata_stat.has_pending_tails || data_stat.has_pending_tails,
        // Metadata regions hold bookkeeping rows rather than samples, so only the
        // data region describes the sample layout.
        compaction_progress: data_stat.compaction_progress,
    }
}

/// Appends the given [RegionId]'s manifest info to the given list.
pub(crate) fn append_manifest_info(
    mito: &MitoEngine,
    region_id: RegionId,
    manifest_infos: &mut Vec<(RegionId, RegionManifestInfo)>,
) {
    if let Some(statistic) = get_region_statistic(mito, region_id) {
        manifest_infos.push((region_id, statistic.manifest));
    }
}

/// Encodes the given list of ([RegionId], [RegionManifestInfo]) to extensions(key: MANIFEST_INFO_EXTENSION_KEY).
pub(crate) fn encode_manifest_info_to_extensions(
    manifest_infos: &[(RegionId, RegionManifestInfo)],
    extensions: &mut HashMap<String, Vec<u8>>,
) -> Result<()> {
    extensions.insert(
        MANIFEST_INFO_EXTENSION_KEY.to_string(),
        RegionManifestInfo::encode_list(manifest_infos)
            .context(SerializeRegionManifestInfoSnafu)?,
    );
    for (region_id, manifest_info) in manifest_infos {
        info!(
            "Added manifest info: {:?} to extensions, region_id: {:?}",
            manifest_info, region_id
        );
    }
    Ok(())
}

/// Weak index of per-region locks.
///
/// Holds weak references only; strong references live in [`RegionLockLease`]s
/// returned by [`Self::lease`]. The last lease dropped for a region removes its
/// entry, so the map self-cleans on success, error, or cancellation without
/// coupling cleanup to region drop.
///
/// The outer `std::sync::Mutex` is only held for map lookup and cleanup and is
/// never held across `.await`.
pub(crate) struct RegionLockRegistry<L> {
    locks: Arc<Mutex<HashMap<RegionId, Weak<L>>>>,
}

impl<L> Default for RegionLockRegistry<L> {
    fn default() -> Self {
        Self {
            locks: Arc::default(),
        }
    }
}

impl<L: Default> RegionLockRegistry<L> {
    /// Acquires a lease keeping the per-region lock alive.
    ///
    /// The lease must be kept alive for as long as any guard taken from it.
    pub(crate) fn lease(&self, region_id: RegionId) -> RegionLockLease<L> {
        let mut registry = self
            .locks
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let lock = match registry.get(&region_id).and_then(Weak::upgrade) {
            Some(lock) => lock,
            None => {
                let lock = Arc::new(L::default());
                registry.insert(region_id, Arc::downgrade(&lock));
                lock
            }
        };

        RegionLockLease {
            registry: Arc::clone(&self.locks),
            region_id,
            lock: Some(lock),
        }
    }
}

#[cfg(test)]
impl<L> RegionLockRegistry<L> {
    /// Returns the number of live region entries in the registry.
    pub(crate) fn len(&self) -> usize {
        self.locks
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .len()
    }

    /// Returns whether the registry has no live region entries.
    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Lease that keeps a per-region lock alive in a [`RegionLockRegistry`].
///
/// Dropping the last lease for a region removes the matching registry entry.
pub(crate) struct RegionLockLease<L> {
    registry: Arc<Mutex<HashMap<RegionId, Weak<L>>>>,
    region_id: RegionId,
    /// Always `Some` while the lease is alive.
    ///
    /// `Option` lets `Drop` release the strong `Arc` before pruning the weak entry.
    lock: Option<Arc<L>>,
}

impl<L> RegionLockLease<L> {
    /// Returns a reference to the leased lock.
    pub(crate) fn lock(&self) -> &L {
        self.lock
            .as_deref()
            // Safety: `lock` is initialized when the lease is created and is taken only
            // by `Drop`. Borrowers of `self` prevent `Drop` from running while in use.
            .expect("region lock lease must hold a lock")
    }

    /// Clones the underlying `Arc` for owned lock guards.
    pub(crate) fn clone_arc(&self) -> Arc<L> {
        self.lock
            .as_ref()
            .map(Arc::clone)
            .expect("region lock lease must hold a lock")
    }
}

impl<L> Drop for RegionLockLease<L> {
    fn drop(&mut self) {
        let Some(lock) = self.lock.take() else {
            return;
        };
        let weak = Arc::downgrade(&lock);
        // Releases this lease before pruning so concurrent drops do not observe
        // each other's strong refs.
        drop(lock);

        let mut registry = self
            .registry
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(current) = registry.get(&self.region_id) else {
            return;
        };
        // `ptr_eq` protects a newer lock for the same region; `upgrade` ensures it is dead.
        if current.ptr_eq(&weak) && current.upgrade().is_none() {
            registry.remove(&self.region_id);
        }
    }
}

#[cfg(test)]
mod tests {

    use common_time::Timestamp;

    use super::*;

    #[test]
    fn test_to_metadata_region_id() {
        let region_id = RegionId::new(1, 2);
        let expected_region_id = RegionId::with_group_and_seq(1, METRIC_METADATA_REGION_GROUP, 2);
        assert_eq!(to_metadata_region_id(region_id), expected_region_id);

        let region_id = RegionId::with_group_and_seq(1, 243, 2);
        let expected_region_id = RegionId::with_group_and_seq(1, METRIC_METADATA_REGION_GROUP, 2);
        assert_eq!(to_metadata_region_id(region_id), expected_region_id);
    }

    #[test]
    fn test_to_data_region_id() {
        let region_id = RegionId::new(1, 2);
        let expected_region_id = RegionId::with_group_and_seq(1, METRIC_DATA_REGION_GROUP, 2);
        assert_eq!(to_data_region_id(region_id), expected_region_id);

        let region_id = RegionId::with_group_and_seq(1, 243, 2);
        let expected_region_id = RegionId::with_group_and_seq(1, METRIC_DATA_REGION_GROUP, 2);
        assert_eq!(to_data_region_id(region_id), expected_region_id);
    }

    #[test]
    fn merge_region_statistic_sums_ingested_parquet_bytes() {
        let metadata_stat = RegionStatistic {
            ingested_parquet_bytes: 123,
            ..Default::default()
        };
        let data_stat = RegionStatistic {
            ingested_parquet_bytes: 456,
            ..Default::default()
        };
        assert_eq!(
            merge_region_statistic(&metadata_stat, &data_stat).ingested_parquet_bytes,
            579
        );
    }

    #[test]
    fn merge_region_statistic_has_pending_tails_of_either_region() {
        for (metadata, data) in [(false, false), (true, false), (false, true), (true, true)] {
            let metadata_stat = RegionStatistic {
                has_pending_tails: metadata,
                ..Default::default()
            };
            let data_stat = RegionStatistic {
                has_pending_tails: data,
                ..Default::default()
            };
            assert_eq!(
                merge_region_statistic(&metadata_stat, &data_stat).has_pending_tails,
                metadata || data
            );
        }
    }

    #[test]
    fn merge_region_statistic_ignores_metadata_timestamps() {
        // Metadata rows are written at timestamp 0; folding them in would report
        // 1970 as the minimum for a region holding only modern samples.
        let metadata_stat = RegionStatistic {
            min_timestamp: Some(Timestamp::new_millisecond(0)),
            max_timestamp: Some(Timestamp::new_millisecond(0)),
            ..Default::default()
        };
        let data_stat = RegionStatistic {
            min_timestamp: Some(Timestamp::new_millisecond(1_700_000_000_000)),
            max_timestamp: Some(Timestamp::new_millisecond(1_700_000_001_000)),
            ..Default::default()
        };

        let statistic = merge_region_statistic(&metadata_stat, &data_stat);

        assert_eq!(
            statistic.min_timestamp,
            Some(Timestamp::new_millisecond(1_700_000_000_000))
        );
        assert_eq!(
            statistic.max_timestamp,
            Some(Timestamp::new_millisecond(1_700_000_001_000))
        );
    }

    #[test]
    fn merge_region_statistic_reports_no_range_for_an_empty_data_region() {
        // Metadata present but no samples: the region has no data to bound, so
        // both ends must stay NULL rather than collapsing onto the epoch.
        let metadata_stat = RegionStatistic {
            min_timestamp: Some(Timestamp::new_millisecond(0)),
            max_timestamp: Some(Timestamp::new_millisecond(0)),
            ..Default::default()
        };

        let statistic = merge_region_statistic(&metadata_stat, &RegionStatistic::default());

        assert_eq!(statistic.min_timestamp, None);
        assert_eq!(statistic.max_timestamp, None);
    }

    #[test]
    fn merge_region_statistic_keeps_pre_epoch_samples() {
        // Samples entirely before 1970 must not have their maximum pulled up to
        // the metadata timestamp.
        let metadata_stat = RegionStatistic {
            min_timestamp: Some(Timestamp::new_millisecond(0)),
            max_timestamp: Some(Timestamp::new_millisecond(0)),
            ..Default::default()
        };
        let data_stat = RegionStatistic {
            min_timestamp: Some(Timestamp::new_millisecond(-2_000)),
            max_timestamp: Some(Timestamp::new_millisecond(-1_000)),
            ..Default::default()
        };

        let statistic = merge_region_statistic(&metadata_stat, &data_stat);

        assert_eq!(
            statistic.min_timestamp,
            Some(Timestamp::new_millisecond(-2_000))
        );
        assert_eq!(
            statistic.max_timestamp,
            Some(Timestamp::new_millisecond(-1_000))
        );
    }

    #[test]
    fn merge_region_statistic_takes_data_region_progress() {
        let metadata_stat = RegionStatistic {
            compaction_progress: Some(0.0),
            ..Default::default()
        };
        let data_stat = RegionStatistic {
            compaction_progress: Some(0.375),
            ..Default::default()
        };
        assert_eq!(
            Some(0.375),
            merge_region_statistic(&metadata_stat, &data_stat).compaction_progress
        );
        // A data region that reports nothing stays unknown.
        assert_eq!(
            None,
            merge_region_statistic(&metadata_stat, &RegionStatistic::default()).compaction_progress
        );
    }

    #[test]
    fn merge_region_statistic_uses_data_region_query_stats() {
        let metadata_stat = RegionStatistic {
            query_cpu_time: 100,
            query_scanned_bytes: 200,
            manifest: RegionManifestInfo::mito(1, 2, 0),
            ..Default::default()
        };
        let data_stat = RegionStatistic {
            query_cpu_time: 10,
            query_scanned_bytes: 20,
            manifest: RegionManifestInfo::mito(3, 4, 0),
            ..Default::default()
        };

        let statistic = merge_region_statistic(&metadata_stat, &data_stat);

        assert_eq!(statistic.query_cpu_time, 10);
        assert_eq!(statistic.query_scanned_bytes, 20);
    }
}
