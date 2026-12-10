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

use store_api::storage::TimeSeriesRowSelector;
use tokio::task::JoinSet;

use crate::metrics::READ_AHEAD_BYTES;
use crate::read::scan_region::ScanInput;
use crate::sst::parquet::file_range::FileRange;
use crate::sst::parquet::push_decoder::PrefetchedRanges;

/// Maximum number of row groups read ahead of the one being read. Callers also
/// look at most this many row groups ahead.
pub(crate) const MAX_ROW_GROUPS: usize = 8;
/// Maximum bytes held ahead of the row group being read.
const MAX_BYTES: u64 = 16 * 1024 * 1024;

/// Returns whether scans of `input` read ahead. Compaction is left out, since its
/// memory budget does not cover read-ahead. Last-row scans are left out, since they
/// often skip reading row groups whose last rows are cached.
pub(crate) fn read_ahead_enabled(input: &ScanInput) -> bool {
    !input.compaction
        && !matches!(
            input.series_row_selector,
            Some(TimeSeriesRowSelector::LastRow { .. })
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
    bytes: u64,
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
            bytes: 0,
            distance: 1,
            adaptive: true,
            reads: JoinSet::new(),
        }
    }
}

impl ReadAhead {
    /// A read-ahead that keeps one row group ahead.
    pub(crate) fn fixed() -> Self {
        let mut read_ahead = Self::default();
        read_ahead.adaptive = false;
        read_ahead
    }

    /// Takes the read of row group `key`, which the scan reaches now, drops the reads
    /// of row groups before it, and adapts the distance.
    pub(crate) fn take(&mut self, key: u64) -> Option<PrefetchedRanges> {
        let mut taken = None;
        while let Some((front, _)) = self.ahead.front()
            && *front <= key
        {
            let (front, read) = self.ahead.pop_front().unwrap();
            let len = read.len();
            self.bytes -= len;
            if front == key {
                if self.adaptive {
                    self.distance = if read.is_ready() {
                        (self.distance - 1).max(1)
                    } else {
                        (self.distance * 2).min(MAX_ROW_GROUPS)
                    };
                }
                taken = Some(read);
            } else {
                READ_AHEAD_BYTES.with_label_values(&["unused"]).inc_by(len);
            }
        }
        while self.reads.try_join_next().is_some() {}
        taken
    }

    /// Starts reading `range` ahead if the window has room. Returns false if the
    /// window is full, so later row groups must wait too.
    pub(crate) fn try_read(&mut self, key: u64, range: &FileRange) -> bool {
        if self.ahead.back().is_some_and(|(last, _)| *last >= key) {
            return true;
        }
        if self.ahead.len() >= self.distance {
            return false;
        }
        let Some(read) = range.read_ahead_request() else {
            return true;
        };
        let len = read.len();
        // The first row group ahead is read at any size: the scan reads it next anyway.
        if !self.ahead.is_empty() && self.bytes + len > MAX_BYTES {
            return false;
        }
        READ_AHEAD_BYTES.with_label_values(&["read"]).inc_by(len);
        self.reads.spawn(read.clone().load());
        self.ahead.push_back((key, read));
        self.bytes += len;
        true
    }
}

impl Drop for ReadAhead {
    fn drop(&mut self) {
        if self.bytes > 0 {
            READ_AHEAD_BYTES
                .with_label_values(&["unused"])
                .inc_by(self.bytes);
        }
    }
}
