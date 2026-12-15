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

//! The unit of the timestamps a raw source hands over, and how a sample stored in it is placed on
//! the millisecond timeline PromQL evaluates on.
//!
//! A raw source hands its time index over as stored. The existing PromQL plan decides which
//! samples a window or a lookback holds on those stored ticks, and only the timestamp a kernel reads
//! is converted to milliseconds, truncated toward zero after the offset is applied
//! (`RangeManipulate`, and `timestamp()` through an Arrow cast). Two samples less than a millisecond
//! apart therefore stay two samples, sharing one millisecond.
//!
//! Every bound the evaluation compares against is a whole millisecond, so a sample at `s` lies at
//! or before the bound `t` exactly when `ceil(s) <= t`, and after it exactly when `ceil(s) > t`.
//! The ceiling is the sample's *window* time: comparing it reproduces the stored-tick decision.
//! The truncated time is its *payload*, the time a kernel reads. They differ only for a positive
//! sample that does not fall on a whole millisecond.
//!
//! Two sources read in different units are read in the finest of them: a coarser tick is a whole
//! number of the finer one, so widening moves no sample and truncates nothing.

use datafusion::arrow::datatypes::TimeUnit;
use datafusion::error::{DataFusionError, Result};

const NANOS_PER_MILLI: i128 = 1_000_000;

/// The unit of a raw input's timestamps: its time index's own, ordered from the coarsest to the
/// finest.
#[derive(
    Clone,
    Copy,
    Debug,
    Default,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Ord,
    serde::Serialize,
    serde::Deserialize,
)]
pub enum RawTimeUnit {
    Second,
    #[default]
    Millisecond,
    Microsecond,
    Nanosecond,
}

impl From<TimeUnit> for RawTimeUnit {
    fn from(unit: TimeUnit) -> Self {
        match unit {
            TimeUnit::Second => Self::Second,
            TimeUnit::Millisecond => Self::Millisecond,
            TimeUnit::Microsecond => Self::Microsecond,
            TimeUnit::Nanosecond => Self::Nanosecond,
        }
    }
}

impl RawTimeUnit {
    /// This unit's name, as a plan and an error message state it.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Second => "second",
            Self::Millisecond => "millisecond",
            Self::Microsecond => "microsecond",
            Self::Nanosecond => "nanosecond",
        }
    }

    /// The finest of `units`: the unit samples read in all of them are placed on, since a coarser
    /// tick is a whole number of the finer one. `None` when `units` is empty.
    pub fn finest(units: impl IntoIterator<Item = Self>) -> Option<Self> {
        units.into_iter().min_by_key(|unit| unit.nanos_per_tick())
    }

    /// The factor a tick of `self` is multiplied by to be written in `target`, which is `self` or
    /// finer: a tick only ever widens, so no sample moves and none is cut short.
    pub fn widen_factor(self, target: Self) -> Result<i64> {
        let (from, to) = (self.nanos_per_tick(), target.nanos_per_tick());
        if to > from {
            return Err(DataFusionError::Plan(format!(
                "timestamps stored in {} cannot be published in the coarser {}",
                self.as_str(),
                target.as_str()
            )));
        }
        i64::try_from(from / to).map_err(|_| {
            DataFusionError::Internal(format!(
                "the ratio between a {} tick and a {} tick does not fit a factor",
                self.as_str(),
                target.as_str()
            ))
        })
    }

    /// `ticks` written in `target`, which is `self` or finer, each multiplied by the widening
    /// factor and refused rather than wrapped when the product does not fit an `i64`.
    pub fn widen_ticks(self, ticks: &[i64], target: Self) -> Result<Vec<i64>> {
        let factor = self.widen_factor(target)?;
        ticks
            .iter()
            .map(|&tick| {
                tick.checked_mul(factor).ok_or_else(|| {
                    DataFusionError::Execution(format!(
                        "sample timestamp {tick} ({}) overflows when it is widened to {}",
                        self.as_str(),
                        target.as_str()
                    ))
                })
            })
            .collect()
    }

    fn nanos_per_tick(self) -> i128 {
        match self {
            Self::Second => 1_000_000_000,
            Self::Millisecond => 1_000_000,
            Self::Microsecond => 1_000,
            Self::Nanosecond => 1,
        }
    }

    /// Whether every tick is a whole millisecond, so a sample's window time and payload agree.
    pub fn is_whole_millis(self) -> bool {
        matches!(self, Self::Second | Self::Millisecond)
    }

    /// The window time of `tick` shifted by `offset_ms`: the millisecond the sample is compared at.
    pub fn window_ms(self, tick: i64, offset_ms: i64) -> Result<i64> {
        let nanos = i128::from(tick) * self.nanos_per_tick();
        let ceil = -(-nanos).div_euclid(NANOS_PER_MILLI);
        narrow(ceil + i128::from(offset_ms), tick, offset_ms)
    }

    /// `tick` shifted by `offset_ms` and rounded down to a millisecond: once a sample at `tick` has
    /// been read, the last bound no later sample can reach. A later sample in the same millisecond
    /// shares its window time.
    pub fn floor_ms(self, tick: i64, offset_ms: i64) -> Result<i64> {
        let nanos = i128::from(tick) * self.nanos_per_tick();
        narrow(
            nanos.div_euclid(NANOS_PER_MILLI) + i128::from(offset_ms),
            tick,
            offset_ms,
        )
    }

    /// Whether `tick` is exactly the millisecond `millis`, which a window time cannot tell for a
    /// sample just before it.
    pub fn is_at(self, tick: i64, millis: i128) -> bool {
        i128::from(tick) * self.nanos_per_tick() == millis * NANOS_PER_MILLI
    }

    /// The payload of `tick` shifted by `offset_ms`: the millisecond a kernel reads.
    pub fn payload_ms(self, tick: i64, offset_ms: i64) -> Result<i64> {
        let nanos =
            i128::from(tick) * self.nanos_per_tick() + i128::from(offset_ms) * NANOS_PER_MILLI;
        narrow(nanos / NANOS_PER_MILLI, tick, offset_ms)
    }

    /// The payloads of `ticks` shifted by `offset_ms` into `payloads`, and, when the unit is finer
    /// than a millisecond, their window times into `windows`. Both are cleared first.
    pub fn convert(
        self,
        ticks: &[i64],
        offset_ms: i64,
        payloads: &mut Vec<i64>,
        windows: &mut Vec<i64>,
    ) -> Result<()> {
        payloads.clear();
        windows.clear();
        payloads.reserve(ticks.len());
        for &tick in ticks {
            payloads.push(self.payload_ms(tick, offset_ms)?);
        }
        if !self.is_whole_millis() {
            windows.reserve(ticks.len());
            for &tick in ticks {
                windows.push(self.window_ms(tick, offset_ms)?);
            }
        }
        Ok(())
    }
}

fn narrow(millis: i128, tick: i64, offset_ms: i64) -> Result<i64> {
    i64::try_from(millis).map_err(|_| {
        DataFusionError::Execution(format!(
            "sample timestamp {tick} overflows with offset {offset_ms} ms"
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn window_time_rounds_up_and_payload_truncates_toward_zero() {
        let us = RawTimeUnit::Microsecond;
        // 1s + 1us: after the 1s bound, read as 1000ms.
        assert_eq!(us.window_ms(1_000_001, 0).unwrap(), 1001);
        assert_eq!(us.payload_ms(1_000_001, 0).unwrap(), 1000);
        // A negative sub-millisecond time truncates toward zero, as `RangeManipulate` does.
        assert_eq!(us.window_ms(-298_999_999, 0).unwrap(), -298_999);
        assert_eq!(us.payload_ms(-298_999_999, 0).unwrap(), -298_999);
        // The payload is truncated after the offset is applied, so a shift across zero moves it.
        assert_eq!(us.payload_ms(1_500, -2).unwrap(), 0);
        assert_eq!(us.window_ms(1_500, -2).unwrap(), 0);
        let s = RawTimeUnit::Second;
        assert_eq!(s.window_ms(-3, 500).unwrap(), -2500);
        assert_eq!(s.payload_ms(-3, 500).unwrap(), -2500);
        assert!(s.payload_ms(i64::MAX, 0).is_err());
    }

    #[test]
    fn ticks_widen_to_the_finest_unit_without_truncation() {
        assert_eq!(
            Some(RawTimeUnit::Nanosecond),
            RawTimeUnit::finest([
                RawTimeUnit::Millisecond,
                RawTimeUnit::Nanosecond,
                RawTimeUnit::Second,
            ])
        );
        assert_eq!(None, RawTimeUnit::finest(None));

        let (second, milli) = (RawTimeUnit::Second, RawTimeUnit::Millisecond);
        let us = RawTimeUnit::Microsecond;
        assert_eq!(1, us.widen_factor(us).unwrap());
        assert_eq!(1_000, milli.widen_factor(us).unwrap());
        assert_eq!(1_000_000, second.widen_factor(us).unwrap());
        // A tick only widens: cutting one short would move the sample it belongs to.
        assert!(us.widen_factor(milli).is_err());

        // A sub-millisecond tick keeps its place: 1s + 999us is not 1s.
        let ticks = [-1_000_999, -1_000, 0, 1_000_999];
        assert_eq!(ticks, us.widen_ticks(&ticks, us).unwrap()[..]);
        // A whole-millisecond tick lands on the same sample point in the finer unit.
        assert_eq!(
            vec![-1_000_000, 1_000_000],
            milli.widen_ticks(&[-1_000, 1_000], us).unwrap()
        );

        // Only the product is checked, so a tick that fits keeps its value...
        assert_eq!(
            vec![i64::MAX],
            milli.widen_ticks(&[i64::MAX], milli).unwrap()
        );
        // ...and one that does not is refused rather than wrapped.
        let error = milli
            .widen_ticks(&[i64::MAX], us)
            .expect_err("the product does not fit");
        assert!(error.to_string().contains(&i64::MAX.to_string()), "{error}");
        let error = milli
            .widen_ticks(&[i64::MIN], us)
            .expect_err("the negative product does not fit");
        assert!(error.to_string().contains(&i64::MIN.to_string()), "{error}");
    }
}
