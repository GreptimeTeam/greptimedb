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

use std::ops::ControlFlow;

use chrono::{NaiveDate, NaiveDateTime};
use common_query::prelude::ScalarValue;
use common_sql::convert::sql_value_to_value;
use common_time::{Date, Timestamp, Timezone};
use datatypes::prelude::{ConcreteDataType, DataType};
use datatypes::schema::ColumnSchema;
use datatypes::types::TimestampType;
use datatypes::value::{self, Value};
use opensrv_mysql::{ColumnType, ParamValue, ValueInner, to_naive_datetime};
use rust_decimal::prelude::ToPrimitive;
use servers_api::error::{self, Result};
use snafu::ResultExt;
use sql::ast::{Expr, Value as ValueExpr, ValueWithSpan, VisitMut, visit_expressions_mut};
use sql::statements::statement::Statement;

/// Location of a prepared-statement placeholder in the original SQL text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PlaceholderSpan {
    /// 1-based placeholder index.
    pub(crate) index: usize,
    pub(crate) start_line: u64,
    pub(crate) start_column: u64,
    pub(crate) end_line: u64,
    pub(crate) end_column: u64,
}

/// Returns the placeholder string "$i".
pub fn format_placeholder(i: usize) -> String {
    format!("${}", i)
}

/// Transform all the "?" placeholders into "$i" and return the number of
/// transformed placeholders.
pub fn transform_placeholders_with_count(mut stmt: Statement) -> (Statement, usize) {
    let count = visit_placeholders(&mut stmt);
    (stmt, count)
}

/// Collect spans of "$i" placeholders in a statement.
pub(crate) fn placeholder_spans(mut stmt: Statement) -> Vec<PlaceholderSpan> {
    let mut spans = Vec::new();
    collect_placeholder_spans(&mut stmt, &mut spans);
    spans
}

fn collect_placeholder_spans<V>(v: &mut V, spans: &mut Vec<PlaceholderSpan>)
where
    V: VisitMut,
{
    let _ = visit_expressions_mut(v, |expr| {
        if let Expr::Value(ValueWithSpan {
            value: ValueExpr::Placeholder(s),
            span,
        }) = expr
            && let Some(index) = placeholder_index(s)
        {
            spans.push(PlaceholderSpan {
                index,
                start_line: span.start.line,
                start_column: span.start.column,
                end_line: span.end.line,
                end_column: span.end.column,
            });
        }
        ControlFlow::<()>::Continue(())
    });
}

fn placeholder_index(s: &str) -> Option<usize> {
    s.strip_prefix('$')?
        .parse::<usize>()
        .ok()
        .filter(|i| *i > 0)
}

fn visit_placeholders<V>(v: &mut V) -> usize
where
    V: VisitMut,
{
    let mut index = 1;
    let _ = visit_expressions_mut(v, |expr| {
        if let Expr::Value(ValueWithSpan {
            value: ValueExpr::Placeholder(s),
            ..
        }) = expr
            && s == "?"
        {
            *s = format_placeholder(index);
            index += 1;
        }
        ControlFlow::<()>::Continue(())
    });
    index - 1
}

/// Convert [`ParamValue`] into [`Value`] according to param type.
/// It will try it's best to do type conversions if possible
pub fn convert_value(
    param: &ParamValue,
    t: &ConcreteDataType,
    timezone: &Timezone,
) -> Result<ScalarValue> {
    if let ConcreteDataType::Dictionary(dictionary) = t {
        return Ok(ScalarValue::Dictionary(
            Box::new(dictionary.key_type().as_arrow_type()),
            Box::new(convert_value(param, dictionary.value_type(), timezone)?),
        ));
    }

    match param.value.into_inner() {
        ValueInner::Int(i) => match t {
            ConcreteDataType::Int8(_) => Ok(ScalarValue::Int8(Some(narrow_int(i, t)?))),
            ConcreteDataType::Int16(_) => Ok(ScalarValue::Int16(Some(narrow_int(i, t)?))),
            ConcreteDataType::Int32(_) => Ok(ScalarValue::Int32(Some(narrow_int(i, t)?))),
            ConcreteDataType::Int64(_) => Ok(ScalarValue::Int64(Some(i))),
            ConcreteDataType::UInt8(_) => Ok(ScalarValue::UInt8(Some(narrow_int(i, t)?))),
            ConcreteDataType::UInt16(_) => Ok(ScalarValue::UInt16(Some(narrow_int(i, t)?))),
            ConcreteDataType::UInt32(_) => Ok(ScalarValue::UInt32(Some(narrow_int(i, t)?))),
            ConcreteDataType::UInt64(_) => Ok(ScalarValue::UInt64(Some(narrow_int(i, t)?))),
            ConcreteDataType::Float32(_) => Ok(ScalarValue::Float32(Some(i as f32))),
            ConcreteDataType::Float64(_) => Ok(ScalarValue::Float64(Some(i as f64))),
            ConcreteDataType::Boolean(_) => Ok(ScalarValue::Boolean(Some(i != 0))),
            ConcreteDataType::Timestamp(ts_type) => Value::Timestamp(ts_type.create_timestamp(i))
                .try_to_scalar_value(t)
                .context(error::ConvertScalarValueSnafu),

            _ => error::PreparedStmtTypeMismatchSnafu {
                expected: t,
                actual: param.coltype,
            }
            .fail(),
        },
        ValueInner::UInt(u) => match t {
            ConcreteDataType::Int8(_) => Ok(ScalarValue::Int8(Some(narrow_int(u, t)?))),
            ConcreteDataType::Int16(_) => Ok(ScalarValue::Int16(Some(narrow_int(u, t)?))),
            ConcreteDataType::Int32(_) => Ok(ScalarValue::Int32(Some(narrow_int(u, t)?))),
            ConcreteDataType::Int64(_) => Ok(ScalarValue::Int64(Some(narrow_int(u, t)?))),
            ConcreteDataType::UInt8(_) => Ok(ScalarValue::UInt8(Some(narrow_int(u, t)?))),
            ConcreteDataType::UInt16(_) => Ok(ScalarValue::UInt16(Some(narrow_int(u, t)?))),
            ConcreteDataType::UInt32(_) => Ok(ScalarValue::UInt32(Some(narrow_int(u, t)?))),
            ConcreteDataType::UInt64(_) => Ok(ScalarValue::UInt64(Some(u))),
            ConcreteDataType::Float32(_) => Ok(ScalarValue::Float32(Some(u as f32))),
            ConcreteDataType::Float64(_) => Ok(ScalarValue::Float64(Some(u as f64))),
            ConcreteDataType::Boolean(_) => Ok(ScalarValue::Boolean(Some(u != 0))),
            ConcreteDataType::Timestamp(ts_type) => {
                Value::Timestamp(ts_type.create_timestamp(u as i64))
                    .try_to_scalar_value(t)
                    .context(error::ConvertScalarValueSnafu)
            }

            _ => error::PreparedStmtTypeMismatchSnafu {
                expected: t,
                actual: param.coltype,
            }
            .fail(),
        },
        ValueInner::Double(f) => double_to_scalar_value(f, t, param.coltype),
        ValueInner::NULL => value::to_null_scalar_value(t).context(error::ConvertScalarValueSnafu),
        ValueInner::Bytes(b) => match t {
            ConcreteDataType::String(t) => {
                let s = String::from_utf8_lossy(b).to_string();
                if t.is_large() {
                    Ok(ScalarValue::LargeUtf8(Some(s)))
                } else {
                    Ok(ScalarValue::Utf8(Some(s)))
                }
            }
            ConcreteDataType::Binary(_) => Ok(ScalarValue::Binary(Some(b.to_vec()))),
            ConcreteDataType::Timestamp(ts_type) => {
                convert_bytes_to_timestamp(b, ts_type, timezone)
            }
            ConcreteDataType::Date(_) => convert_bytes_to_date(b),
            _ => error::PreparedStmtTypeMismatchSnafu {
                expected: t,
                actual: param.coltype,
            }
            .fail(),
        },
        ValueInner::Date(b) => {
            let date: common_time::Date = date_param(b)?.into();
            Ok(ScalarValue::Date32(Some(date.val())))
        }
        ValueInner::Datetime(_) => match t {
            ConcreteDataType::Timestamp(ts_type) => {
                let datetime = to_naive_datetime(param.value).map_err(|e| {
                    error::MysqlValueConversionSnafu {
                        err_msg: e.to_string(),
                    }
                    .build()
                })?;
                datetime_to_timestamp(datetime, ts_type, timezone)
            }
            _ => error::PreparedStmtTypeMismatchSnafu {
                expected: t,
                actual: param.coltype,
            }
            .fail(),
        },
        ValueInner::Time(b) => time_to_scalar_value(b, t),
    }
}

fn time_to_scalar_value(bytes: &[u8], t: &ConcreteDataType) -> Result<ScalarValue> {
    if !matches!(t, ConcreteDataType::Time(_)) {
        return error::PreparedStmtTypeMismatchSnafu {
            expected: t,
            actual: ColumnType::MYSQL_TYPE_TIME,
        }
        .fail();
    }
    let micros = time_param_micros(bytes)?;
    // A typed TIME value is a time of day, the range the binary result writer accepts.
    let nanos = micros
        .checked_mul(1_000)
        .filter(|&nanos| {
            common_time::time::Time::new_nanosecond(nanos)
                .to_chrono_time()
                .is_some()
        })
        .ok_or_else(|| {
            error::InvalidParameterSnafu {
                reason: format!(
                    "TIME parameter of {micros} microseconds is out of range for {}",
                    t.name()
                ),
            }
            .build()
        })?;
    Ok(ScalarValue::Time64Nanosecond(Some(nanos)))
}

/// Decodes a binary-protocol DATE parameter.
///
/// opensrv's `NaiveDate::from(Value)` is not used: it panics on the zero date, which has no
/// payload, on any other length but 4, and on an invalid date.
pub(crate) fn date_param(bytes: &[u8]) -> Result<NaiveDate> {
    let date = match *bytes {
        [y0, y1, month, day] => NaiveDate::from_ymd_opt(
            i32::from(u16::from_le_bytes([y0, y1])),
            u32::from(month),
            u32::from(day),
        ),
        _ => None,
    };
    date.ok_or_else(|| {
        error::MysqlValueConversionSnafu {
            err_msg: format!("invalid DATE parameter {bytes:?}"),
        }
        .build()
    })
}

/// Decodes a binary-protocol TIME parameter into signed microseconds.
///
/// opensrv's `Duration::from(Value)` is not used: it panics on negative values and on
/// malformed lengths.
pub(crate) fn time_param_micros(bytes: &[u8]) -> Result<i64> {
    let (negative, days, hms, micros) = match *bytes {
        [] => return Ok(0),
        [neg, d0, d1, d2, d3, h, m, s] => (neg != 0, [d0, d1, d2, d3], [h, m, s], 0),
        [neg, d0, d1, d2, d3, h, m, s, u0, u1, u2, u3] => (
            neg != 0,
            [d0, d1, d2, d3],
            [h, m, s],
            u32::from_le_bytes([u0, u1, u2, u3]),
        ),
        _ => {
            return error::MysqlValueConversionSnafu {
                err_msg: format!("invalid TIME parameter length {}", bytes.len()),
            }
            .fail();
        }
    };
    let [h, m, s] = hms.map(i64::from);
    let seconds = i64::from(u32::from_le_bytes(days)) * 86_400 + h * 3_600 + m * 60 + s;
    let micros = seconds
        .checked_mul(1_000_000)
        .and_then(|v| v.checked_add(i64::from(micros)))
        .ok_or_else(|| {
            error::MysqlValueConversionSnafu {
                err_msg: format!("TIME parameter {bytes:?} is out of range"),
            }
            .build()
        })?;
    Ok(if negative { -micros } else { micros })
}

fn narrow_int<S, T>(value: S, t: &ConcreteDataType) -> Result<T>
where
    S: Copy + std::fmt::Display,
    T: TryFrom<S>,
{
    T::try_from(value).map_err(|_| {
        error::InvalidParameterSnafu {
            reason: format!("parameter value {value} is out of range for {}", t.name()),
        }
        .build()
    })
}

fn double_to_scalar_value(
    f: f64,
    t: &ConcreteDataType,
    coltype: ColumnType,
) -> Result<ScalarValue> {
    match t {
        ConcreteDataType::Int8(_) => Ok(ScalarValue::Int8(Some(double_to_int(f, t, f64::to_i8)?))),
        ConcreteDataType::Int16(_) => {
            Ok(ScalarValue::Int16(Some(double_to_int(f, t, f64::to_i16)?)))
        }
        ConcreteDataType::Int32(_) => {
            Ok(ScalarValue::Int32(Some(double_to_int(f, t, f64::to_i32)?)))
        }
        ConcreteDataType::Int64(_) => {
            Ok(ScalarValue::Int64(Some(double_to_int(f, t, f64::to_i64)?)))
        }
        ConcreteDataType::UInt8(_) => {
            Ok(ScalarValue::UInt8(Some(double_to_int(f, t, f64::to_u8)?)))
        }
        ConcreteDataType::UInt16(_) => {
            Ok(ScalarValue::UInt16(Some(double_to_int(f, t, f64::to_u16)?)))
        }
        ConcreteDataType::UInt32(_) => {
            Ok(ScalarValue::UInt32(Some(double_to_int(f, t, f64::to_u32)?)))
        }
        ConcreteDataType::UInt64(_) => {
            Ok(ScalarValue::UInt64(Some(double_to_int(f, t, f64::to_u64)?)))
        }
        ConcreteDataType::Float32(_) => {
            let narrowed = f as f32;
            if narrowed.is_infinite() && f.is_finite() {
                return error::InvalidParameterSnafu {
                    reason: format!("parameter value {f} cannot be represented as {}", t.name()),
                }
                .fail();
            }
            Ok(ScalarValue::Float32(Some(narrowed)))
        }
        ConcreteDataType::Float64(_) => Ok(ScalarValue::Float64(Some(f))),

        _ => error::PreparedStmtTypeMismatchSnafu {
            expected: t,
            actual: coltype,
        }
        .fail(),
    }
}

/// Converts a double to an integer, rejecting a fractional or non-finite value like an SQL
/// number literal does.
fn double_to_int<T>(f: f64, t: &ConcreteDataType, convert: fn(&f64) -> Option<T>) -> Result<T> {
    if f.fract() == 0.0
        && let Some(n) = convert(&f)
    {
        return Ok(n);
    }
    error::InvalidParameterSnafu {
        reason: format!("parameter value {f} cannot be represented as {}", t.name()),
    }
    .fail()
}

/// Convert an MySQL expression to a scalar value.
/// It automatically handles the conversion of strings to numeric values.
pub fn convert_expr_to_scalar_value(
    param: &Expr,
    t: &ConcreteDataType,
    timezone: &Timezone,
) -> Result<ScalarValue> {
    if let ConcreteDataType::Dictionary(dictionary) = t {
        return Ok(ScalarValue::Dictionary(
            Box::new(dictionary.key_type().as_arrow_type()),
            Box::new(convert_expr_to_scalar_value(
                param,
                dictionary.value_type(),
                timezone,
            )?),
        ));
    }

    let column_schema = ColumnSchema::new("", t.clone(), true);
    match param {
        Expr::Value(v) => {
            let v = sql_value_to_value(&column_schema, &v.value, Some(timezone), None, true);
            match v {
                Ok(v) => v
                    .try_to_scalar_value(t)
                    .context(error::ConvertScalarValueSnafu),
                Err(e) => error::InvalidParameterSnafu {
                    reason: e.to_string(),
                }
                .fail(),
            }
        }
        Expr::UnaryOp { op, expr } if let Expr::Value(v) = &**expr => {
            let v = sql_value_to_value(&column_schema, &v.value, Some(timezone), Some(*op), true);
            match v {
                Ok(v) => v
                    .try_to_scalar_value(t)
                    .context(error::ConvertScalarValueSnafu),
                Err(e) => error::InvalidParameterSnafu {
                    reason: e.to_string(),
                }
                .fail(),
            }
        }
        _ => error::InvalidParameterSnafu {
            reason: format!("cannot convert {:?} to scalar value of type {}", param, t),
        }
        .fail(),
    }
}

/// Interprets a timezone-less datetime in the given timezone and returns it as a
/// timestamp in the unit of `ts_type`.
fn datetime_to_timestamp(
    datetime: NaiveDateTime,
    ts_type: &TimestampType,
    timezone: &Timezone,
) -> Result<ScalarValue> {
    let ts = Timestamp::from_naive_datetime(datetime, timezone).map_err(|e| {
        error::MysqlValueConversionSnafu {
            err_msg: e.to_string(),
        }
        .build()
    })?;
    timestamp_to_scalar(ts, ts_type)
}

fn convert_bytes_to_timestamp(
    bytes: &[u8],
    ts_type: &TimestampType,
    timezone: &Timezone,
) -> Result<ScalarValue> {
    let ts = Timestamp::from_str(&String::from_utf8_lossy(bytes), Some(timezone)).map_err(|e| {
        error::MysqlValueConversionSnafu {
            err_msg: e.to_string(),
        }
        .build()
    })?;
    timestamp_to_scalar(ts, ts_type)
}

/// Converts the timestamp to the unit of `ts_type`, failing on overflow.
fn timestamp_to_scalar(ts: Timestamp, ts_type: &TimestampType) -> Result<ScalarValue> {
    let ts = ts.convert_to(ts_type.unit()).ok_or_else(|| {
        error::MysqlValueConversionSnafu {
            err_msg: "Overflow when converting timestamp to target unit".to_string(),
        }
        .build()
    })?;
    match ts_type {
        TimestampType::Nanosecond(_) => {
            Ok(ScalarValue::TimestampNanosecond(Some(ts.value()), None))
        }
        TimestampType::Microsecond(_) => {
            Ok(ScalarValue::TimestampMicrosecond(Some(ts.value()), None))
        }
        TimestampType::Millisecond(_) => {
            Ok(ScalarValue::TimestampMillisecond(Some(ts.value()), None))
        }
        TimestampType::Second(_) => Ok(ScalarValue::TimestampSecond(Some(ts.value()), None)),
    }
}

fn convert_bytes_to_date(bytes: &[u8]) -> Result<ScalarValue> {
    let date = Date::from_str_utc(&String::from_utf8_lossy(bytes)).map_err(|e| {
        error::MysqlValueConversionSnafu {
            err_msg: e.to_string(),
        }
        .build()
    })?;

    Ok(ScalarValue::Date32(Some(date.val())))
}

#[cfg(test)]
mod tests {
    use datatypes::types::{
        TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
        TimestampSecondType,
    };
    use sql::dialect::MySqlDialect;
    use sql::parser::{ParseOptions, ParserContext};

    use super::*;

    #[test]
    fn test_double_param_rejects_lossy_values() {
        let coltype = ColumnType::MYSQL_TYPE_DOUBLE;
        assert_eq!(
            ScalarValue::Int32(Some(-42)),
            double_to_scalar_value(-42.0, &ConcreteDataType::int32_datatype(), coltype).unwrap()
        );
        let cases = [
            (3.7, ConcreteDataType::int32_datatype()),
            (-0.5, ConcreteDataType::int64_datatype()),
            (1e20, ConcreteDataType::int64_datatype()),
            (256.0, ConcreteDataType::uint8_datatype()),
            (-1.0, ConcreteDataType::uint64_datatype()),
            (f64::NAN, ConcreteDataType::int32_datatype()),
            (f64::INFINITY, ConcreteDataType::uint64_datatype()),
            (1e300, ConcreteDataType::float32_datatype()),
            (-1e300, ConcreteDataType::float32_datatype()),
        ];
        for (f, t) in cases {
            assert!(
                double_to_scalar_value(f, &t, coltype).is_err(),
                "{f} -> {t:?}"
            );
        }
    }

    #[test]
    fn test_time_param_to_time64() {
        let t = ConcreteDataType::time_nanosecond_datatype();
        // 23:59:59.500000 is the time of day; 1 day 00:00:00 and a negative value are not.
        let in_range = [0, 0, 0, 0, 0, 23, 59, 59, 0x20, 0xa1, 0x07, 0];
        let one_day = [0, 1, 0, 0, 0, 0, 0, 0];
        let negative = [1, 0, 0, 0, 0, 2, 3, 4, 0x20, 0xa1, 0x07, 0];
        let micros = (23 * 3600 + 59 * 60 + 59) * 1_000_000 + 500_000;
        assert_eq!(
            ScalarValue::Time64Nanosecond(Some(micros * 1000)),
            time_to_scalar_value(&in_range, &t).unwrap()
        );
        assert!(time_to_scalar_value(&one_day, &t).is_err());
        assert!(time_to_scalar_value(&negative, &t).is_err());
        assert!(time_to_scalar_value(&[0; 5], &t).is_err());
        let timestamp = ConcreteDataType::timestamp_millisecond_datatype();
        assert!(time_to_scalar_value(&in_range, &timestamp).is_err());
    }

    #[test]
    fn test_date_param() {
        assert_eq!(
            NaiveDate::from_ymd_opt(2026, 12, 24),
            date_param(&[0xea, 0x07, 12, 24]).ok()
        );
        // The zero date, a datetime-length payload, and February 30.
        for bytes in [
            &[][..],
            &[0xea, 0x07, 12, 24, 1, 2, 3],
            &[0xea, 0x07, 2, 30],
        ] {
            assert!(date_param(bytes).is_err(), "{bytes:?}");
        }
    }

    #[test]
    fn test_format_placeholder() {
        assert_eq!("$1", format_placeholder(1));
        assert_eq!("$3", format_placeholder(3));
    }

    fn parse_sql(sql: &str) -> Statement {
        let mut stmts =
            ParserContext::create_with_dialect(sql, &MySqlDialect {}, ParseOptions::default())
                .unwrap();
        stmts.remove(0)
    }

    #[test]
    fn test_transform_placeholders() {
        let insert = parse_sql("insert into demo values(?,?,?)");
        let (stmt, count) = transform_placeholders_with_count(insert);
        let Statement::Insert(insert) = stmt else {
            unreachable!()
        };
        assert_eq!(
            "INSERT INTO demo VALUES ($1, $2, $3)",
            insert.inner.to_string()
        );
        assert_eq!(3, count);

        let delete = parse_sql("delete from demo where host=? and idc=?");
        let (stmt, count) = transform_placeholders_with_count(delete);
        let Statement::Delete(delete) = stmt else {
            unreachable!()
        };
        assert_eq!(
            "DELETE FROM demo WHERE host = $1 AND idc = $2",
            delete.inner.to_string()
        );
        assert_eq!(2, count);

        let select = parse_sql(
            "select * from demo where host=? and idc in (select idc from idcs where name=?) and cpu>?",
        );
        let (stmt, count) = transform_placeholders_with_count(select);
        let Statement::Query(select) = stmt else {
            unreachable!()
        };
        assert_eq!(
            "SELECT * FROM demo WHERE host = $1 AND idc IN (SELECT idc FROM idcs WHERE name = $2) AND cpu > $3",
            select.inner.to_string()
        );
        assert_eq!(3, count);

        let select = parse_sql("select '?', ?");
        let (stmt, count) = transform_placeholders_with_count(select);
        let Statement::Query(select) = stmt else {
            unreachable!()
        };
        assert_eq!("SELECT '?', $1", select.inner.to_string());
        assert_eq!(1, count);

        let set = parse_sql("set time_zone = ?");
        let (stmt, count) = transform_placeholders_with_count(set);
        assert_eq!("SET time_zone = $1", stmt.to_string());
        assert_eq!(1, count);
    }

    #[test]
    fn test_convert_expr_to_scalar_value() {
        let utc = Timezone::from_tz_string("UTC").unwrap();
        let expr = Expr::Value(ValueExpr::Number("123".to_string(), false).into());
        let t = ConcreteDataType::int32_datatype();
        let v = convert_expr_to_scalar_value(&expr, &t, &utc).unwrap();
        assert_eq!(ScalarValue::Int32(Some(123)), v);

        let expr = Expr::Value(ValueExpr::Number("123.456789".to_string(), false).into());
        let t = ConcreteDataType::float64_datatype();
        let v = convert_expr_to_scalar_value(&expr, &t, &utc).unwrap();
        assert_eq!(ScalarValue::Float64(Some(123.456789)), v);

        let expr = Expr::Value(ValueExpr::SingleQuotedString("2001-01-02".to_string()).into());
        let t = ConcreteDataType::date_datatype();
        let v = convert_expr_to_scalar_value(&expr, &t, &utc).unwrap();
        let scalar_v = ScalarValue::Utf8(Some("2001-01-02".to_string()))
            .cast_to(&arrow_schema::DataType::Date32)
            .unwrap();
        assert_eq!(scalar_v, v);

        let expr =
            Expr::Value(ValueExpr::SingleQuotedString("2001-01-02 03:04:05".to_string()).into());
        let t = ConcreteDataType::timestamp_microsecond_datatype();
        let v = convert_expr_to_scalar_value(&expr, &t, &utc).unwrap();
        let scalar_v = ScalarValue::Utf8(Some("2001-01-02 03:04:05".to_string()))
            .cast_to(&arrow_schema::DataType::Timestamp(
                arrow_schema::TimeUnit::Microsecond,
                None,
            ))
            .unwrap();
        assert_eq!(scalar_v, v);

        let expr = Expr::Value(ValueExpr::SingleQuotedString("hello".to_string()).into());
        let t = ConcreteDataType::string_datatype();
        let v = convert_expr_to_scalar_value(&expr, &t, &utc).unwrap();
        assert_eq!(ScalarValue::Utf8(Some("hello".to_string())), v);

        let t = ConcreteDataType::dictionary_datatype(
            ConcreteDataType::uint32_datatype(),
            ConcreteDataType::string_datatype(),
        );
        let v = convert_expr_to_scalar_value(&expr, &t, &utc).unwrap();
        assert_eq!(
            ScalarValue::Dictionary(
                Box::new(arrow_schema::DataType::UInt32),
                Box::new(ScalarValue::Utf8(Some("hello".to_string()))),
            ),
            v
        );

        let expr = Expr::Value(ValueExpr::Null.into());
        let t = ConcreteDataType::time_microsecond_datatype();
        let v = convert_expr_to_scalar_value(&expr, &t, &utc).unwrap();
        assert_eq!(ScalarValue::Time64Microsecond(None), v);
    }

    #[test]
    fn test_convert_bytes_to_timestamp() {
        let test_cases = vec![
            // input unix timestamp in seconds -> nanosecond.
            (
                "2024-12-26 12:00:00",
                TimestampType::Nanosecond(TimestampNanosecondType),
                ScalarValue::TimestampNanosecond(Some(1735214400000000000), None),
            ),
            // input unix timestamp in seconds -> microsecond.
            (
                "2024-12-26 12:00:00",
                TimestampType::Microsecond(TimestampMicrosecondType),
                ScalarValue::TimestampMicrosecond(Some(1735214400000000), None),
            ),
            // input unix timestamp in seconds -> millisecond.
            (
                "2024-12-26 12:00:00",
                TimestampType::Millisecond(TimestampMillisecondType),
                ScalarValue::TimestampMillisecond(Some(1735214400000), None),
            ),
            // input unix timestamp in seconds -> second.
            (
                "2024-12-26 12:00:00",
                TimestampType::Second(TimestampSecondType),
                ScalarValue::TimestampSecond(Some(1735214400), None),
            ),
            // input unix timestamp in milliseconds -> nanosecond.
            (
                "2024-12-26 12:00:00.123",
                TimestampType::Nanosecond(TimestampNanosecondType),
                ScalarValue::TimestampNanosecond(Some(1735214400123000000), None),
            ),
            // input unix timestamp in milliseconds -> microsecond.
            (
                "2024-12-26 12:00:00.123",
                TimestampType::Microsecond(TimestampMicrosecondType),
                ScalarValue::TimestampMicrosecond(Some(1735214400123000), None),
            ),
            // input unix timestamp in milliseconds -> millisecond.
            (
                "2024-12-26 12:00:00.123",
                TimestampType::Millisecond(TimestampMillisecondType),
                ScalarValue::TimestampMillisecond(Some(1735214400123), None),
            ),
            // input unix timestamp in milliseconds -> second.
            (
                "2024-12-26 12:00:00.123",
                TimestampType::Second(TimestampSecondType),
                ScalarValue::TimestampSecond(Some(1735214400), None),
            ),
            // input unix timestamp in microseconds -> nanosecond.
            (
                "2024-12-26 12:00:00.123456",
                TimestampType::Nanosecond(TimestampNanosecondType),
                ScalarValue::TimestampNanosecond(Some(1735214400123456000), None),
            ),
            // input unix timestamp in microseconds -> microsecond.
            (
                "2024-12-26 12:00:00.123456",
                TimestampType::Microsecond(TimestampMicrosecondType),
                ScalarValue::TimestampMicrosecond(Some(1735214400123456), None),
            ),
            // input unix timestamp in microseconds -> millisecond.
            (
                "2024-12-26 12:00:00.123456",
                TimestampType::Millisecond(TimestampMillisecondType),
                ScalarValue::TimestampMillisecond(Some(1735214400123), None),
            ),
            // input unix timestamp in milliseconds -> second.
            (
                "2024-12-26 12:00:00.123456",
                TimestampType::Second(TimestampSecondType),
                ScalarValue::TimestampSecond(Some(1735214400), None),
            ),
        ];

        let utc = Timezone::from_tz_string("UTC").unwrap();
        for (input, ts_type, expected) in test_cases {
            let result = convert_bytes_to_timestamp(input.as_bytes(), &ts_type, &utc).unwrap();
            assert_eq!(result, expected);
        }
    }

    fn utc_millis(year: i32, month: u32, day: u32, hour: u32, minute: u32, second: u32) -> i64 {
        NaiveDate::from_ymd_opt(year, month, day)
            .unwrap()
            .and_hms_opt(hour, minute, second)
            .unwrap()
            .and_utc()
            .timestamp_millis()
    }

    fn datetime_to_timestamp_millis(datetime: NaiveDateTime, timezone: &Timezone) -> Result<i64> {
        let millis = TimestampType::Millisecond(TimestampMillisecondType);
        match datetime_to_timestamp(datetime, &millis, timezone)? {
            ScalarValue::TimestampMillisecond(Some(value), None) => Ok(value),
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn test_datetime_to_timestamp_keeps_unit() {
        let datetime = NaiveDate::from_ymd_opt(2024, 1, 2)
            .unwrap()
            .and_hms_nano_opt(3, 4, 5, 123_456_789)
            .unwrap();
        let utc = Timezone::from_tz_string("UTC").unwrap();
        let seconds = utc_millis(2024, 1, 2, 3, 4, 5) / 1000;
        let cases = [
            (
                TimestampType::Second(TimestampSecondType),
                ScalarValue::TimestampSecond(Some(seconds), None),
            ),
            (
                TimestampType::Millisecond(TimestampMillisecondType),
                ScalarValue::TimestampMillisecond(Some(seconds * 1_000 + 123), None),
            ),
            (
                TimestampType::Microsecond(TimestampMicrosecondType),
                ScalarValue::TimestampMicrosecond(Some(seconds * 1_000_000 + 123_456), None),
            ),
            (
                TimestampType::Nanosecond(TimestampNanosecondType),
                ScalarValue::TimestampNanosecond(Some(seconds * 1_000_000_000 + 123_456_789), None),
            ),
        ];
        for (ts_type, expected) in cases {
            assert_eq!(
                datetime_to_timestamp(datetime, &ts_type, &utc).unwrap(),
                expected
            );
        }
    }

    #[test]
    fn test_datetime_to_timestamp_millis() {
        let datetime = NaiveDate::from_ymd_opt(2026, 8, 13)
            .unwrap()
            .and_hms_opt(8, 0, 0)
            .unwrap();

        let utc = Timezone::from_tz_string("UTC").unwrap();
        assert_eq!(
            datetime_to_timestamp_millis(datetime, &utc).unwrap(),
            utc_millis(2026, 8, 13, 8, 0, 0)
        );

        let shanghai = Timezone::from_tz_string("Asia/Shanghai").unwrap();
        assert_eq!(
            datetime_to_timestamp_millis(datetime, &shanghai).unwrap(),
            utc_millis(2026, 8, 13, 0, 0, 0)
        );

        let minus_7 = Timezone::from_tz_string("-07:00").unwrap();
        assert_eq!(
            datetime_to_timestamp_millis(datetime, &minus_7).unwrap(),
            utc_millis(2026, 8, 13, 15, 0, 0)
        );

        // 2026-03-08 02:30 does not exist in America/New_York (DST gap).
        let new_york = Timezone::from_tz_string("America/New_York").unwrap();
        let gap = NaiveDate::from_ymd_opt(2026, 3, 8)
            .unwrap()
            .and_hms_opt(2, 30, 0)
            .unwrap();
        assert!(datetime_to_timestamp_millis(gap, &new_york).is_err());

        // 2026-11-01 01:30 is ambiguous in America/New_York; picks the first (EDT, UTC-4).
        let ambiguous = NaiveDate::from_ymd_opt(2026, 11, 1)
            .unwrap()
            .and_hms_opt(1, 30, 0)
            .unwrap();
        assert_eq!(
            datetime_to_timestamp_millis(ambiguous, &new_york).unwrap(),
            utc_millis(2026, 11, 1, 5, 30, 0)
        );
    }

    #[test]
    fn test_convert_bytes_to_timestamp_with_timezone() {
        let shanghai = Timezone::from_tz_string("Asia/Shanghai").unwrap();
        let result = convert_bytes_to_timestamp(
            "2026-08-13 08:00:00".as_bytes(),
            &TimestampType::Millisecond(TimestampMillisecondType),
            &shanghai,
        )
        .unwrap();
        assert_eq!(
            result,
            ScalarValue::TimestampMillisecond(Some(utc_millis(2026, 8, 13, 0, 0, 0)), None)
        );
    }

    #[test]
    fn test_convert_bytes_to_date() {
        let test_cases = vec![
            // Standard date format: YYYY-MM-DD
            ("1970-01-01", ScalarValue::Date32(Some(0))),
            ("1969-12-31", ScalarValue::Date32(Some(-1))),
            ("2024-02-29", ScalarValue::Date32(Some(19782))),
            ("2024-01-01", ScalarValue::Date32(Some(19723))),
            ("2024-12-31", ScalarValue::Date32(Some(20088))),
            ("2001-01-02", ScalarValue::Date32(Some(11324))),
            ("2050-06-14", ScalarValue::Date32(Some(29384))),
            ("2020-03-15", ScalarValue::Date32(Some(18336))),
        ];

        for (input, expected) in test_cases {
            let result = convert_bytes_to_date(input.as_bytes()).unwrap();
            assert_eq!(result, expected, "Failed for input: {}", input);
        }
    }
}
