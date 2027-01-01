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

//! Parse the SQL/JSON ISO forms and compile PostgreSQL datetime templates once
//! per path. The template language is not chrono's strftime syntax.

use chrono::NaiveDate;
use datafusion_common::{Result, exec_datafusion_err, exec_err};

use crate::scalars::json::json_path_query::temporal::{SECOND, Temporal};

fn number(input: &mut &str, width: usize) -> Option<u32> {
    let n = input
        .bytes()
        .take(width)
        .take_while(u8::is_ascii_digit)
        .count();
    let result = input[..n].parse().ok()?;
    *input = &input[n..];
    Some(result)
}

fn fraction(input: &mut &str, width: usize) -> Option<i64> {
    let before = input.len();
    let value = number(input, width)?;
    let digits = before - input.len();
    Some(i64::from(value) * 10_i64.pow(6 - digits as u32))
}

fn zone_hour(input: &mut &str) -> Option<(i32, i32)> {
    let sign = match input.as_bytes().first()? {
        b'-' => -1,
        b'+' => 1,
        _ => return None,
    };
    *input = &input[1..];
    let h = number(input, 2)? as i32;
    (h <= 15).then_some((sign, h))
}

fn zone(input: &mut &str) -> Option<i32> {
    // Do not consult machine-local timezone abbreviation tables.
    for name in ["UTC", "GMT", "Z"] {
        if input
            .get(..name.len())
            .is_some_and(|s| s.eq_ignore_ascii_case(name))
        {
            *input = &input[name.len()..];
            return Some(0);
        }
    }
    let (sign, h) = zone_hour(input)?;
    let m = if let Some(rest) = input.strip_prefix(':') {
        *input = rest;
        number(input, 2)? as i32
    } else {
        0
    };
    (m < 60).then_some(sign * (h * 3600 + m * 60))
}

fn clock(h: u32, m: u32, s: u32, us: i64) -> Option<i64> {
    if h >= 24 || m >= 60 || s >= 60 || us >= SECOND {
        return None;
    }
    Some(i64::from(h * 3600 + m * 60 + s) * SECOND + us)
}

pub(super) fn iso(text: &str) -> Option<Temporal> {
    let mut input = text.trim();
    let first = number(&mut input, 4)?;
    let (date, hour) = if let Some(rest) = input.strip_prefix('-') {
        input = rest;
        let month = number(&mut input, 2)?;
        input = input.strip_prefix('-')?;
        let day = number(&mut input, 2)?;
        let date = NaiveDate::from_ymd_opt(first as i32, month.max(1), day.max(1))?;
        if input.is_empty() {
            return Some(Temporal::date(date));
        }
        input = input
            .strip_prefix('T')
            .or_else(|| input.strip_prefix(' ').map(str::trim_start))?;
        (Some(date), number(&mut input, 2)?)
    } else {
        (None, first)
    };
    input = input.strip_prefix(':')?;
    let minute = number(&mut input, 2)?;
    input = input.strip_prefix(':')?;
    let second = number(&mut input, 2)?;
    let us = if let Some(rest) = input.strip_prefix('.') {
        input = rest;
        fraction(&mut input, 6)?
    } else {
        0
    };
    let offset = if input.is_empty() {
        None
    } else {
        Some(zone(&mut input)?)
    };
    let micros = clock(hour, minute, second, us)?;
    input.is_empty().then_some(Temporal {
        date,
        has_time: true,
        micros,
        offset,
    })
}

#[derive(Clone, Copy)]
enum Part {
    Literal(char),
    Year(usize),
    Month,
    MonthName(bool),
    Day,
    Ordinal,
    Hour(bool),
    Minute,
    Second,
    Millis,
    Fraction(u32),
    Meridian(bool),
    Zone,
    ZoneHour,
    ZoneMinute,
}

/// The number of parts bounds the work charged for each conversion.
pub(in crate::scalars::json::json_path_query) struct Template(Vec<Part>);

impl Template {
    pub(in crate::scalars::json::json_path_query) fn compile(mut pattern: &str) -> Result<Self> {
        use Part::*;
        const TOKENS: &[(&str, Part)] = &[
            ("YYYY", Year(4)),
            ("YYY", Year(3)),
            ("YY", Year(2)),
            ("Y", Year(1)),
            ("MONTH", MonthName(true)),
            ("MON", MonthName(false)),
            ("MM", Month),
            ("DDD", Ordinal),
            ("DD", Day),
            ("HH24", Hour(false)),
            ("HH12", Hour(true)),
            ("HH", Hour(true)),
            ("MI", Minute),
            ("SS", Second),
            ("MS", Millis),
            ("US", Fraction(6)),
            ("AM", Meridian(false)),
            ("PM", Meridian(false)),
            ("A.M.", Meridian(true)),
            ("P.M.", Meridian(true)),
            ("TZH", ZoneHour),
            ("TZM", ZoneMinute),
            ("TZ", Zone),
        ];
        let mut parts = Vec::new();
        while let Some(ch) = pattern.chars().next() {
            if ch == '"' {
                let (literal, rest) = pattern[1..].split_once('"').ok_or_else(|| {
                    exec_datafusion_err!("unterminated datetime template literal")
                })?;
                parts.extend(literal.chars().map(Literal));
                pattern = rest;
            } else if let Some((token, part)) = TOKENS.iter().find(|(token, _)| {
                pattern
                    .get(..token.len())
                    .is_some_and(|s| s.eq_ignore_ascii_case(token))
            }) {
                parts.push(*part);
                pattern = &pattern[token.len()..];
            } else if pattern
                .get(..2)
                .is_some_and(|s| s.eq_ignore_ascii_case("FF"))
                && let Some(n @ b'1'..=b'6') = pattern.as_bytes().get(2)
            {
                parts.push(Fraction(u32::from(n - b'0')));
                pattern = &pattern[3..];
            } else if ch.is_ascii_punctuation() || ch.is_whitespace() {
                parts.push(Literal(ch));
                pattern = &pattern[ch.len_utf8()..];
            } else {
                return exec_err!("unsupported datetime template at {pattern:?}");
            }
        }
        if parts.is_empty() {
            return exec_err!("empty datetime template");
        }
        // Do not silently overwrite a component or interpret a partial
        // timezone as a different clock. TZM must follow a single TZH.
        let mut fields = std::collections::HashSet::new();
        for part in &parts {
            let field = match part {
                Literal(_) => continue,
                Year(_) => "year",
                Month | MonthName(_) => "month",
                Day => "day",
                Ordinal => "ordinal",
                Hour(_) => "hour",
                Minute => "minute",
                Second => "second",
                Millis | Fraction(_) => "fraction",
                Meridian(_) => "meridian",
                Zone | ZoneHour => "zone",
                ZoneMinute if fields.contains("zone") => "zone minute",
                ZoneMinute => return exec_err!("TZM requires TZH in datetime template"),
            };
            if !fields.insert(field) {
                return exec_err!("duplicate {field} in datetime template");
            }
        }
        if fields.contains("ordinal") && (fields.contains("day") || fields.contains("month")) {
            return exec_err!("conflicting day fields in datetime template");
        }
        Ok(Self(parts))
    }

    pub(super) fn len(&self) -> usize {
        self.0.len()
    }

    pub(super) fn parse(&self, text: &str) -> Option<Temporal> {
        use Part::*;
        let mut input = text.trim();
        let (mut year, mut month, mut day, mut ordinal) = (None, None, None, None);
        let (mut hour, mut minute, mut second, mut us) = (None, None, None, None);
        let (mut twelve_hour, mut pm) = (false, None);
        let (mut offset, mut zone_sign) = (None, None);
        let mut precision = 6;
        for (i, part) in self.0.iter().enumerate() {
            match *part {
                Literal(ch) => input = input.strip_prefix(ch)?,
                Year(width) => {
                    let n = number(&mut input, width)? as i32;
                    year = Some(if width == 4 {
                        n
                    } else {
                        match n {
                            0..=69 => 2000 + n,
                            70..=99 => 1900 + n,
                            100..=519 => 2000 + n,
                            _ => 1000 + n,
                        }
                    });
                }
                Month => month = Some(number(&mut input, 2)?),
                MonthName(full) => {
                    const MONTHS: [&str; 12] = [
                        "January",
                        "February",
                        "March",
                        "April",
                        "May",
                        "June",
                        "July",
                        "August",
                        "September",
                        "October",
                        "November",
                        "December",
                    ];
                    let i = MONTHS.iter().position(|name| {
                        let prefix = if full { *name } else { &name[..3] };
                        input
                            .get(..prefix.len())
                            .is_some_and(|s| s.eq_ignore_ascii_case(prefix))
                    })?;
                    input = &input[if full { MONTHS[i].len() } else { 3 }..];
                    month = Some(i as u32 + 1);
                }
                Day => day = Some(number(&mut input, 2)?),
                Ordinal => {
                    // Only adjacent numeric fields force a fixed-width read.
                    let width = if matches!(self.0.get(i + 1), None | Some(Literal(_))) {
                        10
                    } else {
                        3
                    };
                    ordinal = Some(number(&mut input, width)?);
                }
                Hour(short) => {
                    hour = Some(number(&mut input, 2)?);
                    twelve_hour = short;
                }
                Minute => minute = Some(number(&mut input, 2)?),
                Second => second = Some(number(&mut input, 2)?),
                Millis => {
                    let before = input.len();
                    let n = i64::from(number(&mut input, 6)?);
                    us = Some(
                        n * match before - input.len() {
                            1 => 100_000,
                            2 => 10_000,
                            _ => 1_000,
                        },
                    );
                }
                Fraction(width) => {
                    us = Some(fraction(&mut input, 6)?);
                    precision = width;
                }
                Meridian(dotted) => {
                    let n = if dotted { 4 } else { 2 };
                    let s = input.get(..n)?;
                    if s.eq_ignore_ascii_case(if dotted { "P.M." } else { "PM" }) {
                        pm = Some(true);
                    } else if s.eq_ignore_ascii_case(if dotted { "A.M." } else { "AM" }) {
                        pm = Some(false);
                    } else {
                        return None;
                    }
                    input = &input[n..];
                }
                Zone => offset = Some(zone(&mut input)?),
                ZoneHour => {
                    let (sign, h) = if input.starts_with(['+', '-']) {
                        zone_hour(&mut input)?
                    } else {
                        let h = number(&mut input, 2)? as i32;
                        (h <= 15).then_some((1, h))?
                    };
                    zone_sign = Some(sign);
                    offset = Some(sign * h * 3600);
                }
                ZoneMinute => {
                    let m = number(&mut input, 2)? as i32;
                    if m >= 60 {
                        return None;
                    }
                    offset = Some(offset? + zone_sign? * m * 60);
                }
            }
        }
        if !input.is_empty() {
            return None;
        }
        let date = if let Some(n) = ordinal {
            Some(NaiveDate::from_yo_opt(year?, n)?)
        } else if year.is_some() || month.is_some() || day.is_some() {
            Some(NaiveDate::from_ymd_opt(
                year.unwrap_or(0),
                month.unwrap_or(1).max(1),
                day.unwrap_or(1).max(1),
            )?)
        } else {
            None
        };
        let has_time = hour.is_some() || minute.is_some() || second.is_some() || us.is_some();
        if !has_time && (date.is_none() || offset.is_some()) {
            return None;
        }
        let mut h = hour.unwrap_or(0);
        if twelve_hour || pm.is_some() {
            if !(1..=12).contains(&h) {
                return None;
            }
            h = h % 12 + 12 * u32::from(pm.unwrap_or(false));
        }
        let micros = clock(h, minute.unwrap_or(0), second.unwrap_or(0), us.unwrap_or(0))?;
        let mut value = Temporal {
            date,
            has_time,
            micros,
            offset,
        };
        value.round(precision).ok()?;
        Some(value)
    }
}
