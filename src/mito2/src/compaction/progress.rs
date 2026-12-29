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

//! Byte progress of the visible sample SSTs.
//!
//! Progress is the share of the visible sample bytes that already sit in level
//! 1: `l1_bytes / (l0_bytes + l1_bytes)`. Each level keeps its byte total in
//! step with its file map, so a heartbeat sample costs two counter reads. Bytes
//! keep their proportion when a merge reshards the same data into a different
//! number of files; the level file counts published beside them show whether
//! small files are piling up. Per-window detail groups the same files by their
//! maximum timestamp and is only built when the inspection table is queried.
//!
//! The metric describes the installed layout: a region can stay below 1.0 while
//! its scheduler is idle, and a running compaction changes nothing until its
//! new version is installed.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use store_api::compaction_progress::{CompactionProgressEntry, l1_byte_ratio};
use store_api::storage::RegionId;

use crate::compaction::buckets::infer_time_bucket;
use crate::compaction::twcs::{predicted_output_files, time_window_start};
use crate::sst::file::FileHandle;
use crate::sst::version::{LevelMeta, SstVersion};

/// Returns the progress of the whole region from the installed level bytes.
pub(crate) fn region_progress(ssts: &SstVersion) -> f64 {
    let levels = ssts.levels();
    let l0_bytes = levels.first().map_or(0, LevelMeta::total_bytes);
    let l1_bytes = levels.get(1).map_or(0, LevelMeta::total_bytes);
    l1_byte_ratio(l0_bytes, l1_bytes)
}

/// Converts a configured window into whole seconds usable for window alignment.
///
/// Window alignment has second resolution only, so a smaller window carries no
/// usable width and is treated as unconfigured.
pub(crate) fn window_seconds(window: Option<Duration>) -> Option<i64> {
    let seconds = window?.as_secs();
    (seconds >= 1)
        .then(|| i64::try_from(seconds).ok())
        .flatten()
}

/// Infers the window width from the visible level-0 files.
///
/// An empty level falls back to the widest predefined bucket.
pub(crate) fn inferred_window_seconds(ssts: &SstVersion) -> i64 {
    if let Some(level) = ssts.levels().first() {
        return infer_time_bucket(level.files());
    }
    infer_time_bucket(std::iter::empty::<&FileHandle>())
}

/// Groups the visible sample files of one region into windows.
///
/// Each file belongs to exactly one window: the one that holds its maximum
/// timestamp, as in the TWCS picker. Windows without a file produce no entry.
pub(crate) fn window_entries(
    region_id: RegionId,
    ssts: &SstVersion,
    node_id: Option<u64>,
    window_seconds: i64,
    split_size: Option<u64>,
    region_role: &Arc<str>,
) -> Vec<CompactionProgressEntry> {
    let mut windows: BTreeMap<i64, CompactionProgressEntry> = BTreeMap::new();
    for level in ssts.levels() {
        for file in level.files() {
            let level_number = file.level();
            if level_number > 1 {
                continue;
            }
            let (_, end) = file.time_range();
            let window_start_seconds = time_window_start(end, window_seconds);
            let entry =
                windows
                    .entry(window_start_seconds)
                    .or_insert_with(|| CompactionProgressEntry {
                        region_id,
                        table_id: region_id.table_id(),
                        node_id,
                        window_start_seconds,
                        window_seconds,
                        l0_files: 0,
                        l0_bytes: 0,
                        l1_files: 0,
                        l1_bytes: 0,
                        is_compacting: false,
                        region_role: Arc::clone(region_role),
                        expected_files: 1,
                    });
            let size = file.size();
            if level_number == 0 {
                entry.l0_files += 1;
                entry.l0_bytes = entry.l0_bytes.saturating_add(size);
            } else {
                entry.l1_files += 1;
                entry.l1_bytes = entry.l1_bytes.saturating_add(size);
            }
            entry.is_compacting |= file.compacting();
        }
    }
    // Without output splitting (including scans of only the original columns),
    // the initial estimate of one is already correct.
    if split_size.is_none() {
        return windows.into_values().collect();
    }
    windows
        .into_values()
        .map(|mut entry| {
            let bytes = entry.l0_bytes.saturating_add(entry.l1_bytes);
            entry.expected_files = predicted_output_files(bytes, split_size);
            entry
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use common_time::Timestamp;
    use store_api::storage::FileId;

    use super::*;
    use crate::sst::file::{FileMeta, Level};
    use crate::test_util::memtable_util::metadata_for_test;
    use crate::test_util::new_noop_file_purger;

    fn file(level: Level, end_millis: i64, size: u64) -> FileMeta {
        FileMeta {
            region_id: RegionId::new(1, 2),
            file_id: FileId::random(),
            time_range: (
                Timestamp::new_millisecond(0),
                Timestamp::new_millisecond(end_millis),
            ),
            level,
            file_size: size,
            ..Default::default()
        }
    }

    fn sst_version(files: Vec<FileMeta>) -> SstVersion {
        let mut version = SstVersion::new(metadata_for_test());
        version.add_files(new_noop_file_purger(), files.into_iter());
        version
    }

    #[test]
    fn test_region_progress_uses_level_bytes() {
        // An empty layout is converged.
        assert_eq!(1.0, region_progress(&sst_version(vec![])));
        // A visible level-0 byte keeps the region below 1.
        assert_eq!(0.0, region_progress(&sst_version(vec![file(0, 1, 10)])));
        assert_eq!(1.0, region_progress(&sst_version(vec![file(1, 1, 100)])));
        assert_eq!(
            0.25,
            region_progress(&sst_version(vec![file(0, 1, 300), file(1, 1, 100)]))
        );
        // One large level-0 file outweighs three small level-1 files, which the
        // three-to-one file count alone would report as converged.
        assert_eq!(
            0.25,
            region_progress(&sst_version(vec![
                file(0, 1, 2304),
                file(1, 1, 256),
                file(1, 1, 256),
                file(1, 1, 256),
            ]))
        );
    }

    #[test]
    fn test_region_progress_follows_installed_edits() {
        let mut ssts = sst_version(vec![file(0, 1, 100), file(1, 2, 300)]);
        assert_eq!(0.75, region_progress(&ssts));

        // A level-1 file replaced by a larger one of the same identity moves the share.
        let mut replacement = ssts.levels()[1]
            .files()
            .next()
            .map(|handle| handle.meta_ref().clone())
            .unwrap();
        replacement.file_size = 900;
        replacement.index_version += 1;
        ssts.add_files(new_noop_file_purger(), [replacement].into_iter());
        assert_eq!(0.9, region_progress(&ssts));
        assert_eq!(900, ssts.levels()[1].total_bytes());

        // Removing it leaves only level 0, which is not converged.
        let removed = ssts.levels()[1]
            .files()
            .next()
            .map(|handle| handle.meta_ref().clone())
            .unwrap();
        ssts.remove_files([removed].into_iter());
        assert_eq!(0.0, region_progress(&ssts));
        assert_eq!(0, ssts.levels()[1].total_bytes());

        // Every level counter agrees with a fresh sum over its files.
        for level in ssts.levels() {
            let sum: u64 = level.files().map(FileHandle::size).sum();
            assert_eq!(sum, level.total_bytes());
            assert_eq!(level.files.len() as u64, level.file_count());
        }
    }

    #[test]
    fn test_window_entries_group_by_max_timestamp() {
        let ssts = sst_version(vec![
            file(0, 10 * 60 * 1000, 2),
            file(1, 59 * 60 * 1000, 998),
            file(0, 61 * 60 * 1000, 3),
        ]);
        let role: Arc<str> = "Leader".into();
        let region_id = RegionId::new(1, 2);
        let entries = window_entries(region_id, &ssts, Some(3), 3600, Some(999), &role);

        assert_eq!(2, entries.len());
        let first = &entries[0];
        assert_eq!(0, first.window_start_seconds);
        assert_eq!(3600, first.window_seconds);
        assert_eq!(region_id, first.region_id);
        assert_eq!(region_id.table_id(), first.table_id);
        assert_eq!(Some(3), first.node_id);
        assert_eq!("Leader", first.region_role.as_ref());
        assert_eq!(1, first.l0_files);
        assert_eq!(2, first.l0_bytes);
        assert_eq!(1, first.l1_files);
        assert_eq!(998, first.l1_bytes);
        // Bytes decide the window share, so one small level-0 file barely counts.
        assert_eq!(0.998, first.compaction_progress());
        // The two levels together cross the split threshold by one byte.
        assert_eq!(2, first.expected_files);
        assert_eq!(1.0, first.layout_readiness());
        assert_eq!(0, first.excess_files());
        assert!(!first.is_compacting);

        assert_eq!(3600, entries[1].window_start_seconds);
        assert_eq!(1, entries[1].l0_files);
        assert_eq!(1, entries[1].expected_files);
        assert_eq!(0.0, entries[1].compaction_progress());

        // Per-window counts add up to the region totals.
        let l0: u64 = entries.iter().map(|entry| entry.l0_files).sum();
        let l1: u64 = entries.iter().map(|entry| entry.l1_files).sum();
        assert_eq!(ssts.levels()[0].files.len() as u64, l0);
        assert_eq!(ssts.levels()[1].files.len() as u64, l1);
    }

    #[test]
    fn test_window_layout_readiness() {
        let ssts = sst_version(vec![file(1, 1, 100), file(1, 2, 100), file(1, 3, 0)]);
        let role: Arc<str> = "Leader".into();
        for (split_size, expected) in [(Some(100), 2), (Some(0), 1), (None, 1)] {
            let entries = window_entries(RegionId::new(1, 2), &ssts, None, 3600, split_size, &role);
            let window = &entries[0];
            // A fully L1 window can still contain excess files, including empty SSTs.
            assert_eq!(1.0, window.compaction_progress());
            assert_eq!(expected, window.expected_files);
            assert_eq!(expected as f64 / 3.0, window.layout_readiness());
            assert_eq!(3 - expected, window.excess_files());
        }
    }

    #[test]
    fn test_window_entries_report_reservations() {
        let ssts = sst_version(vec![file(0, 1, 10)]);
        let handle = ssts.levels()[0].files.values().next().unwrap().clone();
        handle.set_compacting(true);
        let role: Arc<str> = "Leader".into();
        let entries = window_entries(RegionId::new(1, 2), &ssts, None, 3600, None, &role);
        assert_eq!(1, entries.len());
        assert!(entries[0].is_compacting);
    }

    #[test]
    fn test_window_width_falls_back_in_order() {
        assert_eq!(Some(3600), window_seconds(Some(Duration::from_secs(3600))));
        assert_eq!(Some(1), window_seconds(Some(Duration::from_millis(1000))));
        // A sub-second or zero width cannot align a window.
        assert_eq!(None, window_seconds(Some(Duration::from_millis(500))));
        assert_eq!(None, window_seconds(Some(Duration::ZERO)));
        assert_eq!(None, window_seconds(None));

        // Without a configured width the level-0 span picks the bucket.
        let ssts = sst_version(vec![file(0, 10_000, 1)]);
        assert_eq!(3600, inferred_window_seconds(&ssts));
        // Nothing to span falls back to the widest predefined bucket.
        assert_eq!(7 * 24 * 3600, inferred_window_seconds(&sst_version(vec![])));
    }
}
