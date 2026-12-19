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

use std::fmt::Display;

use chrono::{DateTime, Datelike, FixedOffset, Offset, TimeZone, Utc};
use chrono_tz::{OffsetComponents, Tz};
use once_cell::sync::OnceCell;
use snafu::{OptionExt, ResultExt};

use crate::error::{
    InvalidTimezoneOffsetSnafu, ParseOffsetStrSnafu, ParseTimezoneNameSnafu, Result,
};
use crate::util::find_tz_from_env;

/// System timezone in `frontend`/`standalone`,
/// config by option `default_timezone` in toml,
/// default value is `UTC` when `default_timezone` is not set.
static DEFAULT_TIMEZONE: OnceCell<Timezone> = OnceCell::new();

// Set the System timezone by `tz_str`
pub fn set_default_timezone(tz_str: Option<&str>) -> Result<()> {
    let tz = match tz_str {
        None | Some("") => Timezone::Named(Tz::UTC),
        Some(tz) => Timezone::from_tz_string(tz)?,
    };
    DEFAULT_TIMEZONE.get_or_init(|| tz);
    Ok(())
}

#[inline(always)]
/// If the `tz=Some(timezone)`, return `timezone` directly,
/// or return current system timezone.
pub fn get_timezone(tz: Option<&Timezone>) -> &Timezone {
    tz.unwrap_or_else(|| DEFAULT_TIMEZONE.get().unwrap_or(&Timezone::Named(Tz::UTC)))
}

#[inline(always)]
/// If the `tz = Some("") || None || Some(Invalid timezone)`, return system timezone,
/// or return parsed `tz` as timezone.
pub fn parse_timezone(tz: Option<&str>) -> Timezone {
    match tz {
        None | Some("") => Timezone::Named(Tz::UTC),
        Some(tz) => Timezone::from_tz_string(tz).unwrap_or(Timezone::Named(Tz::UTC)),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Timezone {
    Offset(FixedOffset),
    Named(Tz),
}

impl Timezone {
    /// Compute timezone from given offset hours and minutes
    /// Return `Err` if given offset exceeds scope
    pub fn hours_mins_opt(offset_hours: i32, offset_mins: u32) -> Result<Self> {
        Self::hours_mins_with_sign(offset_hours, offset_mins, offset_hours < 0)
    }

    fn hours_mins_with_sign(offset_hours: i32, offset_mins: u32, negative: bool) -> Result<Self> {
        let minutes = i64::from(offset_mins) * 60;
        let seconds = i64::from(offset_hours) * 3600 + if negative { -minutes } else { minutes };
        i32::try_from(seconds)
            .ok()
            .filter(|_| offset_mins < 60)
            .and_then(FixedOffset::east_opt)
            .map(Self::Offset)
            .context(InvalidTimezoneOffsetSnafu {
                hours: offset_hours,
                minutes: offset_mins,
            })
    }

    /// Parse timezone offset string and return None if given offset exceeds
    /// scope.
    ///
    /// String examples are available as described in
    /// <https://dev.mysql.com/doc/refman/8.0/en/time-zone-support.html>
    ///
    /// - `SYSTEM`
    /// - Offset to UTC: `+08:00` , `-11:30`
    /// - Named zones: `Asia/Shanghai`, `Europe/Berlin`
    pub fn from_tz_string(tz_string: &str) -> Result<Self> {
        // Use system timezone
        if tz_string.eq_ignore_ascii_case("SYSTEM") {
            Ok(Timezone::Named(find_tz_from_env().unwrap_or(Tz::UTC)))
        } else if let Some((hrs, mins)) = tz_string.split_once(':') {
            let negative = hrs.starts_with('-');
            let hrs = hrs
                .parse::<i32>()
                .context(ParseOffsetStrSnafu { raw: tz_string })?;
            let mins = mins
                .parse::<u32>()
                .context(ParseOffsetStrSnafu { raw: tz_string })?;
            Self::hours_mins_with_sign(hrs, mins, negative)
        } else if let Ok(tz) = Tz::from_str_insensitive(tz_string) {
            Ok(Self::Named(tz))
        } else {
            ParseTimezoneNameSnafu { raw: tz_string }.fail()
        }
    }

    /// A named zone merely sitting at +00:00 today is not UTC: it may have been
    /// elsewhere at the timestamp being converted.
    pub fn is_utc(&self) -> bool {
        match self {
            Self::Offset(offset) => offset.local_minus_utc() == 0,
            Self::Named(tz) => matches!(tz, Tz::UTC),
        }
    }

    /// Returns the zone's standard (non-DST) offset in seconds at `at`.
    ///
    /// Within the base period in effect at `at`, takes the smallest offset seen on at least three
    /// month starts of that year, rather than tzdata's base offset alone: tzdata marks Irish winter
    /// time as negative DST, and short shifts such as Morocco's Ramadan time must not count as
    /// standard time. Falls back to the base offset when no offset reaches three month starts, and
    /// never exceeds it, so a zone on DST for most of the year before a base change keeps its base.
    pub fn standard_offset_at(&self, at: DateTime<Utc>) -> i64 {
        match self {
            Self::Offset(offset) => offset.local_minus_utc().into(),
            Self::Named(tz) => {
                let base_at = tz
                    .offset_from_utc_datetime(&at.naive_utc())
                    .base_utc_offset();
                let offsets: Vec<i64> = (1..=12)
                    .filter_map(|month| Utc.with_ymd_and_hms(at.year(), month, 1, 0, 0, 0).single())
                    .map(|moment| tz.offset_from_utc_datetime(&moment.naive_utc()))
                    .filter(|offset| offset.base_utc_offset() == base_at)
                    .map(|offset| i64::from(offset.fix().local_minus_utc()))
                    .collect();
                offsets
                    .iter()
                    .filter(|offset| offsets.iter().filter(|other| other == offset).count() >= 3)
                    .min()
                    .copied()
                    .unwrap_or_else(|| base_at.num_seconds())
                    .min(base_at.num_seconds())
            }
        }
    }
}

impl Display for Timezone {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Named(tz) => write!(f, "{}", tz.name()),
            Self::Offset(offset) => write!(f, "{}", offset),
        }
    }
}

#[inline]
/// Return current system config timezone, default config is UTC
pub fn system_timezone_name() -> String {
    format!("{}", get_timezone(None))
}

/// Run just this test with a private default timezone and TZ environment.
/// Returns true in the child, where the caller should run its assertions.
#[cfg(test)]
pub(crate) fn in_timezone_child(tz: Option<&str>) -> bool {
    use std::env;
    use std::process::Command;

    const CHILD: &str = "GREPTIME_TIMEZONE_TEST_CHILD";
    let thread = std::thread::current();
    let name = thread.name().expect("libtest names each test thread");
    if env::var(CHILD).as_deref() == Ok(name) {
        return true;
    }

    // The default timezone is write-once, so even serial tests cannot reset it.
    let mut command = Command::new(env::current_exe().unwrap());
    command.args(["--exact", name]).env(CHILD, name);
    if let Some(tz) = tz {
        command.env("TZ", tz);
    } else {
        command.env_remove("TZ");
    }

    let output = command.output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "{name}: {stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_standard_offset_at() {
        let winter = Utc.with_ymd_and_hms(2026, 1, 15, 0, 0, 0).unwrap();
        let summer = Utc.with_ymd_and_hms(2026, 7, 15, 0, 0, 0).unwrap();
        let cases = [
            ("Europe/London", 0),
            ("Europe/Dublin", 0),
            ("Europe/Lisbon", 0),
            ("Asia/Singapore", 8 * 3600),
            ("Asia/Kathmandu", 5 * 3600 + 45 * 60),
            ("Asia/Shanghai", 8 * 3600),
            ("America/New_York", -5 * 3600),
            ("Australia/Sydney", 10 * 3600),
            ("Australia/Lord_Howe", 10 * 3600 + 30 * 60),
            ("America/Santiago", -4 * 3600),
            ("Africa/Casablanca", 3600),
            ("+05:30", 5 * 3600 + 30 * 60),
        ];
        for (zone, expected) in cases {
            let timezone = Timezone::from_tz_string(zone).unwrap();
            assert_eq!(
                expected,
                timezone.standard_offset_at(winter),
                "{zone} winter"
            );
            assert_eq!(
                expected,
                timezone.standard_offset_at(summer),
                "{zone} summer"
            );
        }
        // Ramadan time covers January 1 in Morocco
        let ramadan = Utc.with_ymd_and_hms(2031, 1, 1, 0, 0, 0).unwrap();
        assert_eq!(
            3600,
            Timezone::from_tz_string("Africa/Casablanca")
                .unwrap()
                .standard_offset_at(ramadan)
        );
        // Almaty moved permanently from +06:00 to +05:00 on 2024-03-01
        let almaty = Timezone::from_tz_string("Asia/Almaty").unwrap();
        for (month, day, expected) in [
            (1, 15, 6 * 3600),
            (2, 29, 6 * 3600),
            (3, 1, 5 * 3600),
            (7, 1, 5 * 3600),
        ] {
            let at = Utc.with_ymd_and_hms(2024, month, day, 0, 0, 0).unwrap();
            assert_eq!(
                expected,
                almaty.standard_offset_at(at),
                "Almaty 2024-{month}-{day}"
            );
        }
        // Amman spent most of 2022 on +03:00 DST before moving permanently to +03:00 in October
        let amman = Timezone::from_tz_string("Asia/Amman").unwrap();
        for (month, day, expected) in [(1, 15, 2 * 3600), (7, 1, 2 * 3600), (12, 1, 3 * 3600)] {
            let at = Utc.with_ymd_and_hms(2022, month, day, 0, 0, 0).unwrap();
            assert_eq!(
                expected,
                amman.standard_offset_at(at),
                "Amman 2022-{month}-{day}"
            );
        }
    }

    #[test]
    fn test_standard_offset_without_dst() {
        let at = Utc.with_ymd_and_hms(2026, 1, 15, 0, 0, 0).unwrap();
        for (zone, expected) in [
            ("Asia/Shanghai", 8 * 3600),
            ("America/Aruba", -4 * 3600),
            ("HST", -10 * 3600),
        ] {
            assert_eq!(
                expected,
                Timezone::from_tz_string(zone)
                    .unwrap()
                    .standard_offset_at(at),
                "{zone}"
            );
        }
    }

    #[test]
    fn test_from_tz_string() {
        if !in_timezone_child(None) {
            return;
        }
        assert_eq!(
            Timezone::Named(Tz::UTC),
            Timezone::from_tz_string("SYSTEM").unwrap()
        );

        let utc_plus_8 = Timezone::Offset(FixedOffset::east_opt(3600 * 8).unwrap());
        assert_eq!(utc_plus_8, Timezone::from_tz_string("+8:00").unwrap());
        assert_eq!(utc_plus_8, Timezone::from_tz_string("+08:00").unwrap());
        assert_eq!(utc_plus_8, Timezone::from_tz_string("08:00").unwrap());

        let utc_minus_8 = Timezone::Offset(FixedOffset::west_opt(3600 * 8).unwrap());
        assert_eq!(utc_minus_8, Timezone::from_tz_string("-08:00").unwrap());
        assert_eq!(utc_minus_8, Timezone::from_tz_string("-8:00").unwrap());

        let utc_minus_8_5 = Timezone::Offset(FixedOffset::west_opt(3600 * 8 + 60 * 30).unwrap());
        assert_eq!(utc_minus_8_5, Timezone::from_tz_string("-8:30").unwrap());

        let utc_plus_max = Timezone::Offset(FixedOffset::east_opt(3600 * 14).unwrap());
        assert_eq!(utc_plus_max, Timezone::from_tz_string("14:00").unwrap());

        let utc_minus_max = Timezone::Offset(FixedOffset::west_opt(3600 * 13 + 60 * 59).unwrap());
        assert_eq!(utc_minus_max, Timezone::from_tz_string("-13:59").unwrap());

        assert_eq!(
            Timezone::Named(Tz::Asia__Shanghai),
            Timezone::from_tz_string("Asia/Shanghai").unwrap()
        );
        assert_eq!(
            Timezone::Named(Tz::Asia__Shanghai),
            Timezone::from_tz_string("Asia/ShangHai").unwrap()
        );
        assert_eq!(
            Timezone::Named(Tz::UTC),
            Timezone::from_tz_string("UTC").unwrap()
        );

        assert!(Timezone::from_tz_string("WORLD_PEACE").is_err());
        assert!(Timezone::from_tz_string("A0:01").is_err());
        assert!(Timezone::from_tz_string("20:0A").is_err());
        assert!(Timezone::from_tz_string(":::::").is_err());
        assert!(Timezone::from_tz_string("Asia/London").is_err());
        assert!(Timezone::from_tz_string("Unknown").is_err());
    }

    #[test]
    fn test_zero_hour_offsets_and_invalid_values() {
        let offset = |seconds| Timezone::Offset(FixedOffset::east_opt(seconds).unwrap());
        for input in ["+00:30", "00:30", "+0:30", "0:30"] {
            assert_eq!(offset(1800), Timezone::from_tz_string(input).unwrap());
        }
        for input in ["-00:30", "-0:30"] {
            assert_eq!(offset(-1800), Timezone::from_tz_string(input).unwrap());
        }
        assert_eq!(offset(1800), Timezone::hours_mins_opt(0, 30).unwrap());
        assert_eq!(offset(86340), Timezone::from_tz_string("23:59").unwrap());
        assert_eq!(offset(-86340), Timezone::from_tz_string("-23:59").unwrap());
        for input in [
            "1:60",
            "-0:60",
            "24:00",
            "-24:00",
            "2147483647:00",
            "-2147483648:00",
            "0:4294967295",
        ] {
            assert!(Timezone::from_tz_string(input).is_err(), "{input}");
        }
        assert!(Timezone::hours_mins_opt(i32::MIN, 0).is_err());
        assert!(Timezone::hours_mins_opt(i32::MAX, 0).is_err());
        assert!(Timezone::hours_mins_opt(0, u32::MAX).is_err());
    }

    #[test]
    fn test_timezone_to_string() {
        assert_eq!("UTC", Timezone::Named(Tz::UTC).to_string());
        assert_eq!(
            "+01:00",
            Timezone::from_tz_string("01:00").unwrap().to_string()
        );
        assert_eq!(
            "Asia/Shanghai",
            Timezone::from_tz_string("Asia/Shanghai")
                .unwrap()
                .to_string()
        );
    }
}
