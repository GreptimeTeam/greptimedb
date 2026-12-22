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

//! Coverage buckets for the Narthex series index cache.
//!
//! A cache entry stands for one series inside one closed time bucket, so the index row that
//! admits the entry must claim the whole bucket. The bucket length is a multiple of the V2
//! per-series bound granularity and divides the merge window of the background series index
//! task, which keeps a bucket inside a single merged file.

use common_time::Timestamp;
use common_time::timestamp::TimeUnit;

use crate::error::Result;
use crate::series_index::columnar::invalid;
use crate::sst::file::FileTimeRange;

/// Merge window of the background series index task, in seconds.
pub(crate) const MERGE_BUCKET_SECONDS: i64 = 5 * 24 * 60 * 60;

/// Finest per-series time bound a Narthex V2 series index can express, in seconds.
pub(crate) const TIME_BOUNDS_SECONDS: i64 = 60;

/// Length of the window a single cache entry covers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CoverageBucketConfig {
    seconds: i64,
}

impl CoverageBucketConfig {
    /// Validates a bucket length in seconds.
    pub fn new(seconds: i64) -> Result<Self> {
        if seconds <= 0 || seconds % TIME_BOUNDS_SECONDS != 0 || MERGE_BUCKET_SECONDS % seconds != 0
        {
            return Err(invalid(format!(
                "coverage bucket {seconds}s must be a positive multiple of \
                 {TIME_BOUNDS_SECONDS}s that divides {MERGE_BUCKET_SECONDS}s"
            )));
        }
        Ok(Self { seconds })
    }

    /// Bucket length in seconds.
    pub fn seconds(self) -> i64 {
        self.seconds
    }

    /// Bucket of `ts`, or `None` when the bucket does not fit in the timestamp unit.
    pub fn bucket_id(self, ts: Timestamp) -> Option<i64> {
        let ticks = self.ticks(ts.unit())?;
        Some(ts.value().div_euclid(ticks))
    }

    /// Closed bounds of `bucket_id`, or `None` when they do not fit in `unit`.
    ///
    /// The exclusive end of the bucket is the start of the next one; the closed end is the
    /// largest value of `unit` below it, so a bucket never claims a timestamp outside itself.
    pub fn bounds(self, bucket_id: i64, unit: TimeUnit) -> Option<BucketBounds> {
        let ticks = self.ticks(unit)?;
        let start = bucket_id.checked_mul(ticks)?;
        let end_exclusive = start.checked_add(ticks)?;
        let end_inclusive = end_exclusive.checked_sub(1)?;
        Some(BucketBounds {
            id: bucket_id,
            start: Timestamp::new(start, unit),
            end_inclusive: Timestamp::new(end_inclusive, unit),
            end_exclusive: Timestamp::new(end_exclusive, unit),
        })
    }

    /// Bounds of the bucket that contains all of `range`.
    ///
    /// Returns `None` for a range that spans two buckets or whose bounds overflow `unit`.
    pub fn single_bucket(self, range: FileTimeRange, unit: TimeUnit) -> Option<BucketBounds> {
        let range = (range.0.convert_to(unit)?, range.1.convert_to_ceil(unit)?);
        let first = self.bucket_id(range.0)?;
        (first == self.bucket_id(range.1)?).then(|| self.bounds(first, unit))?
    }

    /// Timestamps of one bucket in `unit`.
    fn ticks(self, unit: TimeUnit) -> Option<i64> {
        i64::from(TimeUnit::Second.factor() / unit.factor()).checked_mul(self.seconds)
    }
}

/// Closed time bounds of one coverage bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BucketBounds {
    /// Bucket number of the covered window.
    pub(crate) id: i64,
    /// First timestamp inside the bucket.
    pub(crate) start: Timestamp,
    /// Last timestamp inside the bucket.
    pub(crate) end_inclusive: Timestamp,
    /// First timestamp of the next bucket.
    end_exclusive: Timestamp,
}

impl BucketBounds {
    /// Whether raw timestamps lie completely inside the bucket.
    pub fn contains(self, range: FileTimeRange) -> bool {
        range.0 >= self.start && range.1 <= self.end_inclusive
    }

    /// Whether bounds already rounded outward by a series index lie inside the bucket.
    ///
    /// The index stores bounds at [TIME_BOUNDS_SECONDS] granularity, so a sample in the last
    /// granularity of the bucket stores the bucket end itself. That stored bound is the only
    /// value between the last tick of this bucket and the first of the next one, so the check
    /// stays exact: a sample strictly inside the next bucket rounds to a later value.
    pub fn contains_rounded(self, range: FileTimeRange) -> bool {
        range.0 >= self.start && range.1 <= self.end_exclusive
    }

    /// The smallest range that covers both this bucket and `range`.
    pub fn union(self, range: FileTimeRange) -> FileTimeRange {
        (range.0.min(self.start), range.1.max(self.end_inclusive))
    }
}

#[cfg(test)]
mod tests {
    use common_time::Timestamp;
    use common_time::timestamp::TimeUnit;

    use super::*;

    fn bucket(seconds: i64) -> CoverageBucketConfig {
        CoverageBucketConfig::new(seconds).unwrap()
    }

    #[test]
    fn rejects_lengths_outside_the_merge_window() {
        for seconds in [
            0,
            -21_600,
            59,
            61,
            90,
            21_600 + 60,
            MERGE_BUCKET_SECONDS + 60,
        ] {
            assert!(
                CoverageBucketConfig::new(seconds).is_err(),
                "{seconds}s must be rejected"
            );
        }
        for seconds in [60, 300, 3_600, 21_600, 43_200, MERGE_BUCKET_SECONDS] {
            assert_eq!(seconds, bucket(seconds).seconds());
        }
    }

    #[test]
    fn bucket_ids_floor_negative_timestamps() {
        let config = bucket(21_600);
        let at = |value| Timestamp::new(value, TimeUnit::Second);

        assert_eq!(Some(0), config.bucket_id(at(0)));
        assert_eq!(Some(0), config.bucket_id(at(21_599)));
        assert_eq!(Some(1), config.bucket_id(at(21_600)));
        assert_eq!(Some(-1), config.bucket_id(at(-1)));
        assert_eq!(Some(-1), config.bucket_id(at(-21_599)));
        assert_eq!(Some(-1), config.bucket_id(at(-21_600)));
        assert_eq!(Some(-2), config.bucket_id(at(-21_601)));
    }

    #[test]
    fn bucket_ids_follow_sub_second_units() {
        let config = bucket(3_600);
        let hour = 3_600 * 1_000;

        assert_eq!(
            Some(1),
            config.bucket_id(Timestamp::new(hour, TimeUnit::Millisecond))
        );
        assert_eq!(
            Some(0),
            config.bucket_id(Timestamp::new(hour - 1, TimeUnit::Millisecond))
        );
        assert_eq!(
            Some(1),
            config.bucket_id(Timestamp::new(hour * 1_000, TimeUnit::Microsecond))
        );
        assert_eq!(
            Some(0),
            config.bucket_id(Timestamp::new(hour * 1_000_000 - 1, TimeUnit::Nanosecond))
        );
    }

    #[test]
    fn bounds_end_one_tick_below_the_next_bucket() {
        let config = bucket(3_600);
        let ms = config.bounds(1, TimeUnit::Millisecond).unwrap();
        assert_eq!(Timestamp::new(3_600_000, TimeUnit::Millisecond), ms.start);
        assert_eq!(
            Timestamp::new(7_200_000 - 1, TimeUnit::Millisecond),
            ms.end_inclusive
        );

        let s = config.bounds(1, TimeUnit::Second).unwrap();
        assert_eq!(Timestamp::new(7_200 - 1, TimeUnit::Second), s.end_inclusive);

        let ns = config.bounds(0, TimeUnit::Nanosecond).unwrap();
        assert_eq!(
            Timestamp::new(3_600 * 1_000_000_000 - 1, TimeUnit::Nanosecond),
            ns.end_inclusive
        );
    }

    #[test]
    fn bounds_reject_overflow() {
        let config = bucket(MERGE_BUCKET_SECONDS);
        let ticks = MERGE_BUCKET_SECONDS * 1_000;
        assert!(
            config
                .bounds(i64::MAX / ticks + 1, TimeUnit::Millisecond)
                .is_none()
        );
        // An extreme timestamp still names a bucket; only its bounds are unrepresentable.
        let id = config
            .bucket_id(Timestamp::new(i64::MAX, TimeUnit::Millisecond))
            .unwrap();
        assert!(config.bounds(id, TimeUnit::Millisecond).is_none());
    }

    #[test]
    fn single_bucket_accepts_only_one_window() {
        let config = bucket(3_600);
        let at = |value: i64| Timestamp::new(value, TimeUnit::Millisecond);
        let bounds = config
            .single_bucket((at(10_000), at(3_599_999)), TimeUnit::Millisecond)
            .unwrap();
        assert_eq!(0, bounds.id);

        assert!(
            config
                .single_bucket((at(3_600_000), at(3_600_001)), TimeUnit::Millisecond)
                .is_some()
        );
        assert!(
            config
                .single_bucket((at(3_599_999), at(3_600_000)), TimeUnit::Millisecond)
                .is_none()
        );
    }

    #[test]
    fn single_bucket_mixes_units() {
        let config = bucket(3_600);
        let bounds = config
            .single_bucket(
                (
                    Timestamp::new(1, TimeUnit::Second),
                    Timestamp::new(3_599_999, TimeUnit::Millisecond),
                ),
                TimeUnit::Millisecond,
            )
            .unwrap();
        assert_eq!(0, bounds.id);
        assert_eq!(Timestamp::new(0, TimeUnit::Millisecond), bounds.start);
    }

    #[test]
    fn contains_is_closed_on_both_sides() {
        let config = bucket(3_600);
        let ms = TimeUnit::Millisecond;
        let bounds = config.bounds(0, ms).unwrap();

        assert!(bounds.contains((Timestamp::new(0, ms), Timestamp::new(3_599_999, ms))));
        assert!(!bounds.contains((Timestamp::new(3_600_000, ms), Timestamp::new(3_600_001, ms))));
        assert!(!bounds.contains((Timestamp::new(-1, ms), Timestamp::new(0, ms))));
    }

    #[test]
    fn union_covers_both_the_bucket_and_the_rows() {
        let config = bucket(3_600);
        let ms = TimeUnit::Millisecond;
        let bounds = config.bounds(1, ms).unwrap();
        let range = (Timestamp::new(3_500_000, ms), Timestamp::new(7_300_000, ms));
        assert_eq!(
            (Timestamp::new(3_500_000, ms), Timestamp::new(7_300_000, ms)),
            bounds.union(range)
        );
        assert_eq!(
            (
                Timestamp::new(3_600_000, ms),
                Timestamp::new(7_200_000 - 1, ms)
            ),
            bounds.union((Timestamp::new(4_000_000, ms), Timestamp::new(5_000_000, ms)))
        );
    }
}
