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

//! SQL/JSON temporal scalars. Keep the local clock and the input offset for
//! output, but compare timestamps as instants and round relative to 2000-01-01.

mod template;

use std::cmp::Ordering;
use std::fmt::{self, Display};

use chrono::{Datelike, LocalResult, NaiveDate, NaiveDateTime, Offset, TimeDelta, TimeZone, Utc};
use common_time::Timezone;
use jsonb::RawJsonb;

pub(super) use template::Template;

use crate::scalars::json::json_path_query::{EvalResult, PathError};

const SECOND: i64 = 1_000_000;
const DAY: i64 = 86_400 * SECOND;
const INVALID: PathError = PathError::Item {
    reason: "invalid SQL/JSON date or time",
};

/// Only the stable `_tz` functions supply a session. A bare time needs the
/// session's current date to select the applicable daylight saving offset.
#[derive(Clone)]
pub(super) struct SessionZone {
    zone: Timezone,
    today: NaiveDate,
}

impl SessionZone {
    pub(super) fn new(zone: Timezone) -> Self {
        let now = Utc::now();
        let today = match &zone {
            Timezone::Named(tz) => now.with_timezone(tz).date_naive(),
            Timezone::Offset(tz) => now.with_timezone(tz).date_naive(),
        };
        Self { zone, today }
    }

    fn at_utc(&self, instant: NaiveDateTime) -> i32 {
        match &self.zone {
            Timezone::Offset(offset) => offset.local_minus_utc(),
            Timezone::Named(tz) => tz
                .offset_from_utc_datetime(&instant)
                .fix()
                .local_minus_utc(),
        }
    }

    fn at_local(&self, local: NaiveDateTime) -> EvalResult<i32> {
        match &self.zone {
            Timezone::Offset(offset) => Ok(offset.local_minus_utc()),
            Timezone::Named(tz) => {
                // PostgreSQL uses the later instant in an overlap, and the
                // offset in force before the transition for a skipped time.
                let offset = match tz.offset_from_local_datetime(&local) {
                    LocalResult::Single(offset) | LocalResult::Ambiguous(_, offset) => offset,
                    LocalResult::None => {
                        let before = local
                            .checked_sub_signed(TimeDelta::days(1))
                            .ok_or(INVALID)?;
                        tz.offset_from_local_datetime(&before)
                            .latest()
                            .ok_or(INVALID)?
                    }
                };
                Ok(offset.fix().local_minus_utc())
            }
        }
    }
}

pub(super) enum TemporalMethod {
    Infer(Option<Template>),
    Date,
    Clock {
        timestamp: bool,
        zoned: bool,
        precision: u32,
    },
}

impl TemporalMethod {
    pub(super) fn cost(&self) -> usize {
        match self {
            Self::Infer(Some(template)) => template.len(),
            _ => 1,
        }
    }

    pub(super) fn convert(
        &self,
        item: RawJsonb<'_>,
        previous: Option<Temporal>,
        session: Option<&SessionZone>,
    ) -> EvalResult<Temporal> {
        let text = item
            .as_str()?
            .filter(|_| previous.is_none())
            .ok_or(PathError::Item {
                reason: "date/time methods require a string",
            })?;
        let mut value = match self {
            Self::Infer(Some(template)) => template.parse(&text),
            _ => template::iso(&text),
        }
        .ok_or(INVALID)?;
        match *self {
            Self::Infer(_) => (),
            Self::Date => {
                if value.offset.is_some() && value.date.is_some() {
                    value.localize(session.ok_or(PathError::TimezoneRequired)?)?;
                }
                value = Temporal::date(value.date.ok_or(INVALID)?);
            }
            Self::Clock {
                timestamp,
                zoned,
                precision,
            } => {
                if timestamp {
                    if value.date.is_none() {
                        return Err(INVALID);
                    }
                    value.has_time = true;
                } else if !value.has_time
                    || (zoned && value.date.is_some() && value.offset.is_none())
                {
                    return Err(INVALID);
                }
                if value.offset.is_some() && value.date.is_some() && (!timestamp || !zoned) {
                    // Extracting a clock from an instant uses the session's
                    // zone, not the offset written in the input string.
                    value.localize(session.ok_or(PathError::TimezoneRequired)?)?;
                }
                if zoned != value.offset.is_some() {
                    let session = session.ok_or(PathError::TimezoneRequired)?;
                    value.offset = if zoned {
                        Some(session.at_local(value.local(session.today)?)?)
                    } else {
                        None
                    };
                }
                if !timestamp {
                    value.date = None;
                }
                value.round(precision)?;
            }
        }
        Ok(value)
    }
}

/// A clock can round to 24:00:00, which is distinct from midnight for a time
/// without a date. For a timestamp, carry it into the next calendar day.
#[derive(Clone, Copy, Debug)]
pub(super) struct Temporal {
    date: Option<NaiveDate>,
    has_time: bool,
    micros: i64,
    offset: Option<i32>,
}

impl Temporal {
    fn date(date: NaiveDate) -> Self {
        Self {
            date: Some(date),
            has_time: false,
            micros: 0,
            offset: None,
        }
    }

    pub(super) fn type_name(self) -> &'static str {
        match (self.date, self.has_time, self.offset) {
            (_, false, _) => "date",
            (None, _, None) => "time without time zone",
            (None, _, Some(_)) => "time with time zone",
            (Some(_), _, None) => "timestamp without time zone",
            (Some(_), _, Some(_)) => "timestamp with time zone",
        }
    }

    fn local(self, today: NaiveDate) -> EvalResult<NaiveDateTime> {
        self.date
            .unwrap_or(today)
            .and_hms_opt(0, 0, 0)
            .and_then(|midnight| midnight.checked_add_signed(TimeDelta::microseconds(self.micros)))
            .ok_or(INVALID)
    }

    fn localize(&mut self, session: &SessionZone) -> EvalResult<()> {
        let old = self.offset.ok_or(INVALID)?;
        let instant = self
            .local(session.today)?
            .checked_sub_signed(TimeDelta::seconds(old.into()))
            .ok_or(INVALID)?;
        let offset = session.at_utc(instant);
        self.offset = Some(offset);
        self.micros += i64::from(offset - old) * SECOND;
        self.carry_day()
    }

    fn carry_day(&mut self) -> EvalResult<()> {
        if let Some(date) = self.date {
            self.date = Some(
                date.checked_add_signed(TimeDelta::days(self.micros.div_euclid(DAY)))
                    .ok_or(INVALID)?,
            );
            self.micros = self.micros.rem_euclid(DAY);
        }
        Ok(())
    }

    fn round(&mut self, precision: u32) -> EvalResult<()> {
        let unit = 10_i64.pow(6 - precision);
        // Ties go away from PostgreSQL's epoch. Clock-only values are positive.
        let negative = self.date.is_some_and(|date| {
            let days = i64::from(date.num_days_from_ce()) - 730_120; // 2000-01-01
            days * DAY + self.utc_clock() < 0
        });
        self.micros = (self.micros + (unit - i64::from(negative)) / 2) / unit * unit;
        self.carry_day()
    }

    fn utc_clock(self) -> i64 {
        self.micros - i64::from(self.offset.unwrap_or_default()) * SECOND
    }

    pub(super) fn compare(
        self,
        other: Self,
        session: Option<&SessionZone>,
    ) -> EvalResult<Option<Ordering>> {
        if self.date.is_some() != other.date.is_some() {
            return Ok(None);
        }
        let zoned = self.offset.is_some() || other.offset.is_some();
        let key = |mut value: Self| -> EvalResult<_> {
            if zoned && value.offset.is_none() {
                let session = session.ok_or(PathError::TimezoneRequired)?;
                value.offset = Some(session.at_local(value.local(session.today)?)?);
            }
            let days = value.date.map_or(0, |d| i64::from(d.num_days_from_ce()));
            // timetz_cmp breaks UTC-clock ties by seconds west of UTC. A
            // timestamp, in contrast, compares equal at any equivalent offset.
            let tie = if value.date.is_none() {
                -value.offset.unwrap_or_default()
            } else {
                0
            };
            Ok((days * DAY + value.utc_clock(), tie))
        };
        Ok(Some(key(self)?.cmp(&key(other)?)))
    }
}

impl Display for Temporal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(date) = self.date {
            write!(
                f,
                "{:04}-{:02}-{:02}",
                date.year_ce().1,
                date.month(),
                date.day()
            )?;
            if self.has_time {
                f.write_str("T")?;
            }
        }
        if self.has_time {
            let seconds = self.micros / SECOND;
            write!(
                f,
                "{:02}:{:02}:{:02}",
                seconds / 3600,
                seconds / 60 % 60,
                seconds % 60
            )?;
            let fraction = self.micros % SECOND;
            if fraction != 0 {
                write!(f, ".{}", format!("{fraction:06}").trim_end_matches('0'))?;
            }
            if let Some(offset) = self.offset {
                let sign = if offset < 0 { '-' } else { '+' };
                let offset = offset.abs();
                write!(f, "{sign}{:02}:{:02}", offset / 3600, offset / 60 % 60)?;
                if offset % 60 != 0 {
                    write!(f, ":{:02}", offset % 60)?;
                }
            }
        }
        if self.date.is_some_and(|date| date.year() <= 0) {
            f.write_str(" BC")?;
        }
        Ok(())
    }
}
