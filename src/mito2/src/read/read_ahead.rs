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

//! Reads the row groups a scan reads next while it decodes the current one.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use store_api::storage::TimeSeriesRowSelector;
use tokio::task::JoinSet;

use crate::read::scan_region::ScanInput;
use crate::sst::parquet::file_range::FileRange;
use crate::sst::parquet::push_decoder::PrefetchedRanges;

/// Maximum number of row groups read ahead of the one being read. Callers also
/// look at most this many row groups ahead.
pub(crate) const MAX_ROW_GROUPS: usize = 8;
/// Maximum bytes a read-ahead holds until readers take them.
const MAX_BYTES: u64 = 16 * 1024 * 1024;
/// Percent of the scan memory limit set aside for reading ahead.
pub(crate) const MEMORY_PERCENT: usize = 15;

/// Returns whether scans of `input` read ahead. Compaction is left out, since its
/// memory budget does not cover read-ahead. `LastRow { after_merge: false }` is left
/// out, since it often skips reading row groups whose last rows are cached;
/// `LastRow { after_merge: true }` reads every row group.
pub(crate) fn read_ahead_enabled(input: &ScanInput) -> bool {
    !input.compaction
        && !matches!(
            input.series_row_selector,
            Some(TimeSeriesRowSelector::LastRow { after_merge: false })
        )
}

/// Reads the bytes the next row groups of a scan fetch first while the scan decodes
/// the current one, and hands them to their readers, so reading a row group does not
/// start with a storage round trip.
///
/// The number of row groups ahead adapts like PostgreSQL's read stream: it starts at
/// one, doubles when the scan reaches a row group whose read hasn't finished, and
/// shrinks by one when it had finished. Scans over cached data and scans that stop
/// early stay one row group ahead; scans waiting on object storage go further.
///
/// Callers identify row groups by keys that increase in scan order.
pub(crate) struct ReadAhead {
    /// Row groups read or being read but not reached yet, in key order.
    ahead: VecDeque<(u64, PrefetchedRanges)>,
    /// Bytes read ahead and not dropped yet, including those handed to readers that
    /// haven't consumed them.
    live: Arc<AtomicU64>,
    /// Number of row groups to keep ahead, in `1..=MAX_ROW_GROUPS`.
    distance: usize,
    /// Whether `distance` adapts to storage waits.
    adaptive: bool,
    /// Drive the reads. Dropping the read-ahead aborts them; a read handed to a
    /// reader continues there.
    reads: JoinSet<()>,
}

impl Default for ReadAhead {
    fn default() -> Self {
        Self {
            ahead: VecDeque::new(),
            live: Arc::default(),
            distance: 1,
            adaptive: true,
            reads: JoinSet::new(),
        }
    }
}

impl ReadAhead {
    /// A read-ahead that keeps one row group ahead.
    pub(crate) fn fixed() -> Self {
        Self {
            adaptive: false,
            ..Default::default()
        }
    }

    /// Takes the read of row group `key`, which the scan reaches now, drops the reads
    /// of row groups before it, and adapts the distance.
    pub(crate) fn take(&mut self, key: u64) -> Option<PrefetchedRanges> {
        let mut taken = None;
        while let Some((front, _)) = self.ahead.front()
            && *front <= key
        {
            let (front, read) = self.ahead.pop_front().unwrap();
            if front == key {
                if self.adaptive {
                    self.distance = if read.is_ready() {
                        (self.distance - 1).max(1)
                    } else {
                        (self.distance * 2).min(MAX_ROW_GROUPS)
                    };
                }
                taken = Some(read);
            }
        }
        while self.reads.try_join_next().is_some() {}
        taken
    }

    /// Starts reading `range` ahead if the window has room. Returns false if it does
    /// not read `range`, so later row groups must wait too.
    pub(crate) fn try_read(&mut self, key: u64, range: &FileRange) -> bool {
        if self.ahead.back().is_some_and(|(last, _)| *last >= key) {
            return true;
        }
        if self.ahead.len() >= self.distance {
            return false;
        }
        let live = self.live.load(Ordering::Relaxed);
        let Some(read) = range.read_ahead_request(MAX_BYTES.saturating_sub(live)) else {
            return false;
        };
        read.charge_to(&self.live);
        self.reads.spawn(read.clone().load());
        self.ahead.push_back((key, read));
        true
    }

    #[cfg(test)]
    pub(crate) fn live_bytes(&self) -> u64 {
        self.live.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::read::flat_projection::FlatProjectionMapper;
    use crate::test_util::memtable_util::metadata_with_primary_key;
    use crate::test_util::scheduler_util::SchedulerEnv;

    #[tokio::test]
    async fn test_read_ahead_enabled_skips_compaction_and_pre_merge_last_row() {
        let env = SchedulerEnv::new().await;
        let metadata = Arc::new(metadata_with_primary_key(vec![0, 1], false));
        let input = |compaction: bool, selector: Option<TimeSeriesRowSelector>| {
            let mapper = FlatProjectionMapper::new(&metadata, [0, 2, 3]).unwrap();
            ScanInput::builder(env.access_layer.clone(), mapper)
                .with_compaction(compaction)
                .with_series_row_selector(selector)
                .build()
        };

        assert!(read_ahead_enabled(&input(false, None)));
        assert!(read_ahead_enabled(&input(
            false,
            Some(TimeSeriesRowSelector::LastRow { after_merge: true })
        )));
        assert!(!read_ahead_enabled(&input(
            false,
            Some(TimeSeriesRowSelector::LastRow { after_merge: false })
        )));
        assert!(!read_ahead_enabled(&input(true, None)));
    }
}
