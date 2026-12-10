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

//! Loads row groups a scan reads next into the page cache.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use common_telemetry::debug;
use tokio::task::JoinSet;

use crate::sst::parquet::file_range::FileRange;

/// Maximum number of row groups loaded ahead of the one being read. Callers also
/// look at most this many row groups ahead.
pub(crate) const MAX_ROW_GROUPS: usize = 8;
/// Maximum bytes of row groups loaded ahead of the one being read.
const MAX_BYTES: u64 = 16 * 1024 * 1024;

/// Loads the row groups a scan reads next into the page cache while the scan decodes
/// the current one, so reading a row group doesn't start with a storage round trip.
/// The scan's own fetches find the pages resident or wait on their in-flight loads.
///
/// The number of row groups ahead adapts like PostgreSQL's read stream: it starts at
/// one, doubles when the scan reaches a row group whose load hasn't finished, and
/// shrinks by one when the load had finished. Scans over cached data and scans that
/// stop early stay one row group ahead; scans waiting on object storage go deeper.
///
/// Callers identify row groups by keys that increase in scan order.
pub(crate) struct ReadAhead {
    /// Row groups loaded or loading but not read yet, in key order.
    ahead: VecDeque<Loading>,
    bytes: u64,
    /// Number of row groups to keep ahead, in `1..=MAX_ROW_GROUPS`.
    distance: usize,
    /// Dropping the read-ahead aborts unfinished loads.
    loads: JoinSet<()>,
}

struct Loading {
    key: u64,
    bytes: u64,
    done: Arc<AtomicBool>,
}

impl Default for ReadAhead {
    fn default() -> Self {
        Self {
            ahead: VecDeque::new(),
            bytes: 0,
            distance: 1,
            loads: JoinSet::new(),
        }
    }
}

impl ReadAhead {
    /// Frees the window taken by row groups up to `key`, which the scan reads now,
    /// and adapts the distance to whether the load of `key` has finished.
    pub(crate) fn advance(&mut self, key: u64) {
        while let Some(front) = self.ahead.front()
            && front.key <= key
        {
            if front.key == key {
                self.distance = if front.done.load(Ordering::Relaxed) {
                    (self.distance - 1).max(1)
                } else {
                    (self.distance * 2).min(MAX_ROW_GROUPS)
                };
            }
            self.bytes -= front.bytes;
            self.ahead.pop_front();
        }
        while self.loads.try_join_next().is_some() {}
    }

    /// Starts loading `range` if the window has room. Returns false if the window
    /// is full, so later row groups must wait too.
    pub(crate) fn try_load(&mut self, key: u64, range: &FileRange) -> bool {
        if self.ahead.back().is_some_and(|last| last.key >= key) {
            // Already loading.
            return true;
        }
        if self.ahead.len() >= self.distance {
            return false;
        }
        let Some((fetcher, ranges)) = range.read_ahead_request() else {
            return true;
        };
        let bytes = ranges
            .iter()
            .map(|range| range.end - range.start)
            .sum::<u64>();
        // The first row group ahead loads at any size: the scan fetches it next anyway.
        if !self.ahead.is_empty() && self.bytes + bytes > MAX_BYTES {
            return false;
        }
        let done = Arc::new(AtomicBool::new(false));
        self.ahead.push_back(Loading {
            key,
            bytes,
            done: done.clone(),
        });
        self.bytes += bytes;
        self.loads.spawn(async move {
            // The scan reads the row group itself later and reports any error.
            if let Err(e) = fetcher.warm_page_cache(&ranges).await {
                debug!("Failed to read a row group ahead: {e:?}");
            }
            done.store(true, Ordering::Relaxed);
        });
        true
    }

    /// Waits for all started loads.
    #[cfg(test)]
    pub(crate) async fn wait(&mut self) {
        while self.loads.join_next().await.is_some() {}
    }
}
