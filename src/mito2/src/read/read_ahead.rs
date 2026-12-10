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
/// Callers identify row groups by keys that increase in scan order.
#[derive(Default)]
pub(crate) struct ReadAhead {
    /// Keys and bytes of row groups loaded or loading but not read yet, in key order.
    ahead: VecDeque<(u64, u64)>,
    bytes: u64,
    /// Dropping the read-ahead aborts unfinished loads.
    loads: JoinSet<()>,
}

impl ReadAhead {
    /// Frees the window taken by row groups up to `key`, which the scan reads now.
    pub(crate) fn advance(&mut self, key: u64) {
        while let Some(&(front, bytes)) = self.ahead.front()
            && front <= key
        {
            self.ahead.pop_front();
            self.bytes -= bytes;
        }
        while self.loads.try_join_next().is_some() {}
    }

    /// Starts loading `range` if the window has room. Returns false if the window
    /// is full, so later row groups must wait too.
    pub(crate) fn try_load(&mut self, key: u64, range: &FileRange) -> bool {
        if self.ahead.back().is_some_and(|(last, _)| *last >= key) {
            // Already loading.
            return true;
        }
        if self.ahead.len() >= MAX_ROW_GROUPS {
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
        self.ahead.push_back((key, bytes));
        self.bytes += bytes;
        self.loads.spawn(async move {
            // The scan reads the row group itself later and reports any error.
            if let Err(e) = fetcher.warm_page_cache(&ranges).await {
                debug!("Failed to read a row group ahead: {e:?}");
            }
        });
        true
    }

    /// Waits for all started loads.
    #[cfg(test)]
    pub(crate) async fn wait(&mut self) {
        while self.loads.join_next().await.is_some() {}
    }
}
