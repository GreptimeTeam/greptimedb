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

//! Time windows shared by TWCS assignment and remote-cache routing.
//!
//! A remote cache ranks cache servers by the physical owner of an object and the
//! window the object's right-most timestamp falls into. TWCS groups SSTs by the
//! same alignment, so both callers share `align_window_start` and only differ in
//! how they treat an unrepresentable window. `route_window_start` is exported
//! through `super::remote_cache` for the plugin-facing route calculation.

use common_time::Timestamp;
use common_time::timestamp::TimeUnit;
use common_time::timestamp_millis::BucketAligned;

/// Aligns the window of `end` to the start of its `time_window_size` bucket, in seconds.
///
/// The caller passes the inclusive upper bound of an object's time range: the
/// boundary second belongs to the window that starts at it.
///
/// Returns `None` when the window is not positive, the conversion to seconds or
/// the alignment overflows.
pub(crate) fn align_window_start(end: Timestamp, time_window_size: i64) -> Option<i64> {
    if time_window_size <= 0 {
        return None;
    }
    end.convert_to(TimeUnit::Second)
        .and_then(|ts| ts.value().align_by_bucket(time_window_size))
}

/// Returns the routing window of an object whose time range ends at `end`.
///
/// Unlike the checked alignment TWCS grouping uses, a window the caller cannot
/// represent routes to `0`: an unknown window is a stable bucket that every
/// reader of that object agrees on, while a missing window width must not
/// disable caching by making the route node-dependent.
#[cfg(feature = "enterprise")]
pub fn route_window_start(end: Timestamp, time_window_size: i64) -> i64 {
    align_window_start(end, time_window_size).unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use common_time::Timestamp;
    use common_time::timestamp::TimeUnit;

    use super::*;

    #[cfg(feature = "enterprise")]
    #[test]
    fn test_route_window_start_uses_inclusive_upper_bound() {
        // 119.999s and 120s split at the bucket boundary; -1s belongs to [-60, 0).
        for (end, expected) in [
            (Timestamp::new_millisecond(119_999), 60),
            (Timestamp::new_millisecond(120_000), 120),
            (Timestamp::new_second(-1), -60),
            (Timestamp::new_second(0), 0),
        ] {
            assert_eq!(
                route_window_start(end, 60),
                expected,
                "end: {:?}",
                end.value()
            );
        }
    }

    #[cfg(feature = "enterprise")]
    #[test]
    fn test_route_window_start_ignores_invalid_windows() {
        let end = Timestamp::new_second(120);
        for window in [0, -60] {
            assert_eq!(route_window_start(end, window), 0);
            assert!(align_window_start(end, window).is_none());
        }
    }

    #[cfg(feature = "enterprise")]
    #[test]
    fn test_route_window_start_handles_extreme_timestamps() {
        // The boundary values align without panicking, including i64::MIN's
        // clamp used by TWCS grouping below.
        let max = Timestamp::new(i64::MAX, TimeUnit::Second);
        assert_eq!(route_window_start(max, 60), i64::MAX - i64::MAX % 60);
        assert_eq!(
            route_window_start(Timestamp::new(i64::MAX, TimeUnit::Nanosecond), 60),
            i64::MAX / 1_000_000_000 / 60 * 60,
        );
    }

    #[test]
    fn test_align_window_start_keeps_grouping_bounds() {
        // TWCS clamps an unrepresentable window; the helper reports it instead.
        let end = Timestamp::new(i64::MIN, TimeUnit::Second);
        assert_eq!(align_window_start(end, 1), Some(i64::MIN));
    }
}
