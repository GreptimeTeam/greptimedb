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

use std::str::FromStr;
use std::time::Duration;

use common_telemetry::debug;
use common_time::Timezone;
use lazy_static::lazy_static;
use regex::Regex;
use session::ReadPreference;
use session::context::Channel::Postgres;
use session::context::QueryContextRef;
use session::session_config::{PGByteaOutputValue, PGDateOrder, PGDateTimeStyle, PGIntervalStyle};
use snafu::{IntoError, OptionExt, ResultExt, ensure};
use sql::ast::{Expr, Ident, Value};
use sql::statements::set_variables::SetVariables;
use sqlparser::ast::{UnaryOperator, ValueWithSpan};

use crate::error::{Error, InvalidConfigValueSnafu, InvalidSqlSnafu, NotSupportedSnafu, Result};

fn invalid_config_value(name: &str, value: impl Into<String>, hint: impl Into<String>) -> Error {
    InvalidConfigValueSnafu.into_error(
        session::session_config::InvalidConfigValueSnafu {
            name,
            value: value.into(),
            hint: hint.into(),
        }
        .build(),
    )
}

lazy_static! {
    // Regex rules:
    // The string must start with a number (one or more ASCII digits).
    // The number must be followed by one of the valid time units (ms, s, min, h, d).
    // The string must end immediately after the unit, meaning there can be no extra
    // characters or spaces after the valid time specification.
    static ref PG_TIME_INPUT_REGEX: Regex = Regex::new(r"^([0-9]+)(ms|s|min|h|d)$").unwrap();
}

/// Sets the session WAL policy for ordinary inserts without changing table options.
pub fn set_skip_wal(exprs: Vec<Expr>, ctx: QueryContextRef) -> Result<()> {
    let [Expr::Value(value)] = exprs.as_slice() else {
        return NotSupportedSnafu {
            feat: "SET skip_wal requires exactly one boolean value",
        }
        .fail();
    };
    let skip_wal = match &value.value {
        Value::Boolean(value) => *value,
        Value::SingleQuotedString(value) | Value::DoubleQuotedString(value) => value
            .parse::<bool>()
            .map_err(|_| invalid_config_value("skip_wal", value, "Expected true or false"))?,
        _ => {
            return NotSupportedSnafu {
                feat: "SET skip_wal requires true or false",
            }
            .fail();
        }
    };
    ctx.set_skip_wal(skip_wal);
    Ok(())
}

pub fn set_read_preference(exprs: Vec<Expr>, ctx: QueryContextRef) -> Result<()> {
    let read_preference_expr = exprs.first().context(NotSupportedSnafu {
        feat: "No read preference find in set variable statement",
    })?;

    match read_preference_expr {
        Expr::Value(ValueWithSpan {
            value: Value::SingleQuotedString(expr),
            ..
        })
        | Expr::Value(ValueWithSpan {
            value: Value::DoubleQuotedString(expr),
            ..
        }) => {
            match ReadPreference::from_str(expr.as_str().to_lowercase().as_str()) {
                Ok(read_preference) => ctx.set_read_preference(read_preference),
                Err(_) => {
                    return Err(invalid_config_value(
                        "read_preference",
                        expr,
                        "Expected a supported read preference",
                    ));
                }
            }
            Ok(())
        }
        expr => NotSupportedSnafu {
            feat: format!(
                "Unsupported read preference expr {} in set variable statement",
                expr
            ),
        }
        .fail(),
    }
}

pub fn set_timezone(exprs: Vec<Expr>, ctx: QueryContextRef) -> Result<()> {
    let tz_expr = exprs.first().context(NotSupportedSnafu {
        feat: "No timezone find in set variable statement",
    })?;
    match tz_expr {
        Expr::Value(ValueWithSpan {
            value: Value::SingleQuotedString(tz),
            ..
        })
        | Expr::Value(ValueWithSpan {
            value: Value::DoubleQuotedString(tz),
            ..
        }) => {
            match Timezone::from_tz_string(tz.as_str()) {
                Ok(timezone) => ctx.set_timezone(timezone),
                Err(_) => {
                    return Err(invalid_config_value(
                        "timezone",
                        tz,
                        "Expected a valid timezone",
                    ));
                }
            }
            Ok(())
        }
        expr => NotSupportedSnafu {
            feat: format!(
                "Unsupported timezone expr {} in set variable statement",
                expr
            ),
        }
        .fail(),
    }
}

pub fn set_bytea_output(exprs: Vec<Expr>, ctx: QueryContextRef) -> Result<()> {
    let Some((var_value, [])) = exprs.split_first() else {
        return (NotSupportedSnafu {
            feat: "Set variable value must have one and only one value for bytea_output",
        })
        .fail();
    };
    let Expr::Value(value) = var_value else {
        return (NotSupportedSnafu {
            feat: "Set variable value must be a value",
        })
        .fail();
    };
    ctx.configuration_parameter().set_postgres_bytea_output(
        PGByteaOutputValue::try_from(value.value.clone()).context(InvalidConfigValueSnafu)?,
    );
    Ok(())
}

pub fn validate_client_encoding(set: SetVariables) -> Result<()> {
    let Some((encoding, [])) = set.value.split_first() else {
        return InvalidSqlSnafu {
            err_msg: "must provide one and only one client encoding value",
        }
        .fail();
    };
    let encoding = match encoding {
        Expr::Value(ValueWithSpan {
            value: Value::SingleQuotedString(x),
            ..
        })
        | Expr::Identifier(Ident {
            value: x,
            quote_style: _,
            span: _,
        }) => x.to_uppercase(),
        _ => {
            return InvalidSqlSnafu {
                err_msg: format!("client encoding must be a string, actual: {:?}", encoding),
            }
            .fail();
        }
    };
    // For the sake of simplicity, we only support "UTF8" ("UNICODE" is the alias for it,
    // see https://www.postgresql.org/docs/current/multibyte.html#MULTIBYTE-CHARSET-SUPPORTED).
    // "UTF8" is universal and sufficient for almost all cases.
    // GreptimeDB itself is always using "UTF8" as the internal encoding.
    ensure!(
        encoding == "UTF8" || encoding == "UNICODE",
        NotSupportedSnafu {
            feat: format!("client encoding of '{}'", encoding)
        }
    );
    Ok(())
}

// if one of original value and new value is none, return the other one
// returns new values only when it equals to original one else return error.
// This is only used for handling datestyle
fn merge_datestyle_value<T>(value: Option<T>, new_value: Option<T>) -> Result<Option<T>>
where
    T: PartialEq,
{
    match (&value, &new_value) {
        (None, _) => Ok(new_value),
        (_, None) => Ok(value),
        (Some(v1), Some(v2)) if v1 == v2 => Ok(new_value),
        _ => InvalidSqlSnafu {
            err_msg: "Conflicting \"datestyle\" specifications.",
        }
        .fail(),
    }
}

fn try_parse_datestyle(expr: &Expr) -> Result<(Option<PGDateTimeStyle>, Option<PGDateOrder>)> {
    enum ParsedDateStyle {
        Order(PGDateOrder),
        Style(PGDateTimeStyle),
    }
    fn try_parse_str(s: &str) -> Result<ParsedDateStyle> {
        PGDateTimeStyle::try_from(s)
            .map_or_else(
                |_| PGDateOrder::try_from(s).map(ParsedDateStyle::Order),
                |style| Ok(ParsedDateStyle::Style(style)),
            )
            .context(InvalidConfigValueSnafu)
    }
    match expr {
        Expr::Identifier(Ident {
            value: s,
            quote_style: _,
            span: _,
        })
        | Expr::Value(ValueWithSpan {
            value: Value::SingleQuotedString(s),
            ..
        })
        | Expr::Value(ValueWithSpan {
            value: Value::DoubleQuotedString(s),
            ..
        }) => s
            .split(',')
            .map(|s| s.trim())
            .try_fold((None, None), |(style, order), s| match try_parse_str(s)? {
                ParsedDateStyle::Order(o) => Ok((style, merge_datestyle_value(order, Some(o))?)),
                ParsedDateStyle::Style(s) => Ok((merge_datestyle_value(style, Some(s))?, order)),
            }),
        _ => NotSupportedSnafu {
            feat: "Not supported expression for datestyle",
        }
        .fail(),
    }
}

/// Applies supported query options and rejects unsupported owned namespaces.
pub fn set_query_option(variable: &str, exprs: Vec<Expr>, ctx: QueryContextRef) -> Result<bool> {
    let lower = variable.to_ascii_lowercase();
    if !lower.starts_with("query.")
        && !lower.starts_with("datafusion.")
        && session::query_options::canonical_query_option_name(variable).is_none()
    {
        return Ok(false);
    }
    let [Expr::Value(value)] = exprs.as_slice() else {
        return Err(InvalidConfigValueSnafu.into_error(
            session::session_config::Error::InvalidConfigValue {
                name: variable.to_string(),
                value: exprs
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(", "),
                hint: "Expected exactly one literal value".to_string(),
                location: snafu::Location::new(file!(), line!(), column!()),
            },
        ));
    };
    let value = match &value.value {
        Value::Boolean(value) => value.to_string(),
        Value::Number(value, _)
        | Value::SingleQuotedString(value)
        | Value::DoubleQuotedString(value) => value.clone(),
        _ => {
            return Err(InvalidConfigValueSnafu.into_error(
                session::session_config::Error::InvalidConfigValue {
                    name: variable.to_string(),
                    value: value.value.to_string(),
                    hint: "Expected a boolean, number, or quoted string literal".to_string(),
                    location: snafu::Location::new(file!(), line!(), column!()),
                },
            ));
        }
    };
    ctx.configuration_parameter()
        .set_query_option(variable, &value)
        .context(InvalidConfigValueSnafu)?;
    Ok(true)
}

/// Sets the session `experimental_dist_join` configuration parameter (disabled by default).
pub fn set_experimental_dist_join(exprs: Vec<Expr>, ctx: QueryContextRef) -> Result<()> {
    let Some((dist_join_expr, [])) = exprs.split_first() else {
        return NotSupportedSnafu {
            feat: "Set variable value must have one and only one value for experimental_dist_join",
        }
        .fail();
    };
    match dist_join_expr {
        Expr::Value(ValueWithSpan {
            value: Value::Boolean(enabled),
            span: _,
        }) => {
            if *enabled {
                debug!("Experimental distributed broadcast join enabled");
            }
            ctx.configuration_parameter()
                .set_experimental_dist_join(*enabled);
            Ok(())
        }
        expr => NotSupportedSnafu {
            feat: format!(
                "Unsupported experimental dist join expr {} in set variable statement",
                expr
            ),
        }
        .fail(),
    }
}

pub fn set_intervalstyle(exprs: Vec<Expr>, ctx: QueryContextRef) -> Result<()> {
    let Some((var_value, [])) = exprs.split_first() else {
        return NotSupportedSnafu {
            feat: "Set variable value must have one and only one value for intervalstyle",
        }
        .fail();
    };
    let intervalstyle = match var_value {
        Expr::Identifier(Ident {
            value,
            quote_style: _,
            span: _,
        }) => PGIntervalStyle::try_from(value.as_str()).context(InvalidConfigValueSnafu)?,
        Expr::Value(value) => {
            PGIntervalStyle::try_from(&value.value).context(InvalidConfigValueSnafu)?
        }
        _ => {
            return NotSupportedSnafu {
                feat: "Set variable value must be a value or identifier",
            }
            .fail();
        }
    };
    ctx.configuration_parameter()
        .set_pg_intervalstyle_format(intervalstyle);
    Ok(())
}

pub fn set_datestyle(exprs: Vec<Expr>, ctx: QueryContextRef) -> Result<()> {
    // ORDER,
    // STYLE,
    // ORDER,ORDER
    // ORDER,STYLE
    // STYLE,ORDER
    let (style, order) = exprs
        .iter()
        .try_fold((None, None), |(style, order), expr| {
            let (new_style, new_order) = try_parse_datestyle(expr)?;
            Ok((
                merge_datestyle_value(style, new_style)?,
                merge_datestyle_value(order, new_order)?,
            ))
        })?;

    let (old_style, older_order) = *ctx.configuration_parameter().pg_datetime_style();
    ctx.configuration_parameter()
        .set_pg_datetime_style(style.unwrap_or(old_style), order.unwrap_or(older_order));
    Ok(())
}

fn query_timeout_param_name(ctx: &QueryContextRef) -> &'static str {
    if ctx.channel() == Postgres {
        "statement_timeout"
    } else {
        "max_execution_time"
    }
}

pub fn set_query_timeout(exprs: Vec<Expr>, ctx: QueryContextRef) -> Result<()> {
    let timeout_expr = exprs.first().context(NotSupportedSnafu {
        feat: "No timeout value find in set query timeout statement",
    })?;
    match timeout_expr {
        Expr::Value(ValueWithSpan {
            value: Value::Number(timeout, _),
            ..
        }) => {
            match timeout.parse::<u64>() {
                Ok(timeout) => ctx.set_query_timeout(Duration::from_millis(timeout)),
                Err(_) => {
                    return Err(invalid_config_value(
                        query_timeout_param_name(&ctx),
                        timeout,
                        format!("Timeout must be an integer between 0 and {}", u64::MAX),
                    ));
                }
            }
            Ok(())
        }
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } if matches!(
            expr.as_ref(),
            Expr::Value(ValueWithSpan {
                value: Value::Number(_, _),
                ..
            })
        ) =>
        {
            if let Expr::Value(ValueWithSpan {
                value: Value::Number(timeout, _),
                ..
            }) = expr.as_ref()
                && timeout.parse::<u64>() == Ok(0)
            {
                ctx.set_query_timeout(Duration::ZERO);
                return Ok(());
            }
            Err(invalid_config_value(
                query_timeout_param_name(&ctx),
                timeout_expr.to_string(),
                format!("Timeout must be an integer between 0 and {}", u64::MAX),
            ))
        }
        // postgres support time units i.e. SET STATEMENT_TIMEOUT = '50ms';
        Expr::Value(ValueWithSpan {
            value: Value::SingleQuotedString(timeout),
            ..
        })
        | Expr::Value(ValueWithSpan {
            value: Value::DoubleQuotedString(timeout),
            ..
        }) => {
            if ctx.channel() != Postgres {
                return NotSupportedSnafu {
                    feat: format!("Invalid timeout expr {} in set variable statement", timeout),
                }
                .fail();
            }
            let timeout = parse_pg_query_timeout_input(timeout)?;
            ctx.set_query_timeout(Duration::from_millis(timeout));
            Ok(())
        }
        expr => NotSupportedSnafu {
            feat: format!(
                "Unsupported timeout expr {} in set variable statement",
                expr
            ),
        }
        .fail(),
    }
}

// support time units in ms, s, min, h, d for postgres protocol.
// https://www.postgresql.org/docs/8.4/config-setting.html#:~:text=Valid%20memory%20units%20are%20kB,%2C%20and%20d%20(days).
fn parse_pg_query_timeout_input(input: &str) -> Result<u64> {
    match input.parse::<u64>() {
        Ok(timeout) => Ok(timeout),
        Err(_) => {
            if !input.is_empty() && input.bytes().all(|b| b.is_ascii_digit()) {
                return Err(invalid_config_value(
                    "statement_timeout",
                    input,
                    format!("Timeout must not exceed {} milliseconds", u64::MAX),
                ));
            }
            let invalid = || {
                invalid_config_value(
                    "statement_timeout",
                    input,
                    "Expected a non-negative integer optionally followed by ms, s, min, h, or d",
                )
            };
            let captures = PG_TIME_INPUT_REGEX.captures(input).ok_or_else(invalid)?;
            let unit_millis: u64 = match &captures[2] {
                "ms" => 1,
                "s" => 1000,
                "min" => 60 * 1000,
                "h" => 60 * 60 * 1000,
                "d" => 24 * 60 * 60 * 1000,
                _ => return Err(invalid()),
            };
            captures[1]
                .parse::<u64>()
                .ok()
                .and_then(|value| value.checked_mul(unit_millis))
                .with_context(|| session::session_config::InvalidConfigValueSnafu {
                    name: "statement_timeout",
                    value: input,
                    hint: format!("Timeout must not exceed {} milliseconds", u64::MAX),
                })
                .context(InvalidConfigValueSnafu)
        }
    }
}

#[cfg(test)]
mod test {
    use session::Session;
    use session::context::{Channel, QueryContext};
    use sql::ast::{Expr, Ident, Value};

    use super::set_skip_wal;
    use crate::error::Error;
    use crate::statement::set::{parse_pg_query_timeout_input, set_experimental_dist_join};

    #[test]
    fn test_set_skip_wal() {
        let ctx = QueryContext::arc();
        for value in [true, false] {
            set_skip_wal(vec![Expr::Value(Value::Boolean(value).into())], ctx.clone()).unwrap();
            assert_eq!(ctx.skip_wal(), value);
            set_skip_wal(
                vec![Expr::Value(
                    Value::SingleQuotedString(value.to_string()).into(),
                )],
                ctx.clone(),
            )
            .unwrap();
            assert_eq!(ctx.skip_wal(), value);
        }
        ctx.set_skip_wal(true);
        for values in [
            vec![],
            vec![Expr::Value(Value::Number("1".to_string(), false).into())],
            vec![Expr::Value(
                Value::SingleQuotedString("invalid".to_string()).into(),
            )],
            vec![Expr::Value(Value::Boolean(false).into()); 2],
        ] {
            assert!(set_skip_wal(values, ctx.clone()).is_err());
            assert!(ctx.skip_wal());
        }
    }

    #[test]
    fn test_set_skip_wal_session_isolation() {
        for channel in [Channel::Mysql, Channel::Postgres] {
            let session = Session::new(None, channel, Default::default(), 0);
            let other = Session::new(None, channel, Default::default(), 1);
            assert!(!session.new_query_context().skip_wal());
            set_skip_wal(
                vec![Expr::Value(Value::Boolean(true).into())],
                session.new_query_context(),
            )
            .unwrap();
            assert!(session.new_query_context().skip_wal());
            assert!(!other.new_query_context().skip_wal());
        }
    }

    #[test]
    fn test_set_experimental_dist_join() {
        let session = Session::new(None, Channel::Mysql, Default::default(), 0);
        let set = |value: Value| {
            set_experimental_dist_join(vec![Expr::Value(value.into())], session.new_query_context())
        };
        let enabled = || {
            session
                .new_query_context()
                .configuration_parameter()
                .experimental_dist_join()
        };
        assert!(!enabled());

        set(Value::Boolean(true)).unwrap();
        assert!(enabled());
        set(Value::Boolean(false)).unwrap();
        assert!(!enabled());

        assert!(set(Value::Number("1".to_string(), false)).is_err());
        assert!(set(Value::SingleQuotedString("true".to_string())).is_err());
        assert!(set_experimental_dist_join(vec![], session.new_query_context()).is_err());
        assert!(!enabled());
    }

    #[test]
    fn test_parse_pg_query_timeout_input() {
        assert!(parse_pg_query_timeout_input("").is_err());
        assert!(parse_pg_query_timeout_input(" 50 ms").is_err());
        assert!(parse_pg_query_timeout_input("5s 1ms").is_err());
        assert!(matches!(
            parse_pg_query_timeout_input("3a"),
            Err(Error::InvalidConfigValue { .. })
        ));
        assert!(matches!(
            parse_pg_query_timeout_input("１ms"),
            Err(Error::InvalidConfigValue { .. })
        ));
        assert!(parse_pg_query_timeout_input("1.5min").is_err());
        assert!(parse_pg_query_timeout_input("ms").is_err());
        assert!(parse_pg_query_timeout_input("a").is_err());
        assert!(parse_pg_query_timeout_input("-1").is_err());

        assert_eq!(50, parse_pg_query_timeout_input("50").unwrap());
        assert_eq!(12, parse_pg_query_timeout_input("12ms").unwrap());
        assert_eq!(2000, parse_pg_query_timeout_input("2s").unwrap());
        assert_eq!(60000, parse_pg_query_timeout_input("1min").unwrap());
        assert_eq!(3_600_000, parse_pg_query_timeout_input("1h").unwrap());
    }

    #[test]
    fn test_parse_pg_query_timeout_input_overflow() {
        assert!(matches!(
            parse_pg_query_timeout_input("99999999999999999999999ms"),
            Err(Error::InvalidConfigValue { .. })
        ));
        assert!(matches!(
            parse_pg_query_timeout_input(&format!("{}s", u64::MAX)),
            Err(Error::InvalidConfigValue { .. })
        ));
        assert_eq!(
            u64::MAX,
            parse_pg_query_timeout_input(&format!("{}ms", u64::MAX)).unwrap()
        );

        let day_millis = 24 * 60 * 60 * 1000;
        let max_days = u64::MAX / day_millis;
        assert_eq!(
            max_days * day_millis,
            parse_pg_query_timeout_input(&format!("{max_days}d")).unwrap()
        );
        assert!(matches!(
            parse_pg_query_timeout_input(&format!("{}d", max_days + 1)),
            Err(Error::InvalidConfigValue { .. })
        ));
    }

    #[test]
    fn test_invalid_set_values_return_invalid_arguments() {
        use std::time::Duration;

        use common_error::ext::ErrorExt;
        use common_error::status_code::StatusCode;

        use super::{set_query_timeout, set_read_preference, set_timezone};

        let pg_ctx =
            Session::new(None, Channel::Postgres, Default::default(), 0).new_query_context();
        let cases = [
            set_skip_wal(
                vec![Expr::Value(
                    Value::SingleQuotedString("maybe".into()).into(),
                )],
                pg_ctx.clone(),
            ),
            set_read_preference(
                vec![Expr::Value(
                    Value::SingleQuotedString("unknown_pref".into()).into(),
                )],
                pg_ctx.clone(),
            ),
            set_timezone(
                vec![Expr::Value(
                    Value::SingleQuotedString("Invalid/Zone".into()).into(),
                )],
                pg_ctx.clone(),
            ),
            set_query_timeout(
                vec![Expr::Value(
                    Value::Number("99999999999999999999999".into(), false).into(),
                )],
                pg_ctx.clone(),
            ),
            set_query_timeout(
                vec![Expr::Value(Value::SingleQuotedString("3a".into()).into())],
                pg_ctx.clone(),
            ),
        ];
        for err in cases.into_iter().map(Result::unwrap_err) {
            assert!(matches!(err, Error::InvalidConfigValue { .. }), "{err:?}");
            assert_eq!(err.status_code(), StatusCode::InvalidArguments);
        }
        let mysql_ctx =
            Session::new(None, Channel::Mysql, Default::default(), 1).new_query_context();
        let mysql_overflow = set_query_timeout(
            vec![Expr::Value(
                Value::Number("18446744073709551616".into(), false).into(),
            )],
            mysql_ctx.clone(),
        )
        .unwrap_err();
        assert_eq!(mysql_overflow.status_code(), StatusCode::InvalidArguments);
        assert!(
            mysql_overflow
                .output_msg()
                .contains("\"max_execution_time\""),
            "{}",
            mysql_overflow.output_msg()
        );
        assert!(matches!(
            set_query_timeout(
                vec![Expr::Value(Value::SingleQuotedString("50ms".into()).into())],
                mysql_ctx.clone(),
            ),
            Err(Error::NotSupported { .. })
        ));
        let neg_expr = Expr::UnaryOp {
            op: sqlparser::ast::UnaryOperator::Minus,
            expr: Box::new(Expr::Value(Value::Number("1".into(), false).into())),
        };
        let mysql_neg = set_query_timeout(vec![neg_expr.clone()], mysql_ctx.clone()).unwrap_err();
        assert!(
            matches!(mysql_neg, Error::InvalidConfigValue { .. }),
            "{mysql_neg:?}"
        );
        assert_eq!(mysql_neg.status_code(), StatusCode::InvalidArguments);
        assert!(
            mysql_neg.output_msg().contains("\"max_execution_time\"")
                && mysql_neg.output_msg().contains(": -1\n"),
            "{}",
            mysql_neg.output_msg()
        );
        let pg_neg = set_query_timeout(vec![neg_expr], pg_ctx.clone()).unwrap_err();
        assert!(
            matches!(pg_neg, Error::InvalidConfigValue { .. }),
            "{pg_neg:?}"
        );
        assert_eq!(pg_neg.status_code(), StatusCode::InvalidArguments);
        assert!(
            pg_neg.output_msg().contains("\"statement_timeout\""),
            "{}",
            pg_neg.output_msg()
        );
        let neg_zero_expr = Expr::UnaryOp {
            op: sqlparser::ast::UnaryOperator::Minus,
            expr: Box::new(Expr::Value(Value::Number("0".into(), false).into())),
        };
        mysql_ctx.set_query_timeout(Duration::from_secs(5));
        set_query_timeout(vec![neg_zero_expr.clone()], mysql_ctx.clone()).unwrap();
        assert_eq!(mysql_ctx.query_timeout(), Some(Duration::ZERO));
        pg_ctx.set_query_timeout(Duration::from_secs(5));
        set_query_timeout(vec![neg_zero_expr], pg_ctx.clone()).unwrap();
        assert_eq!(pg_ctx.query_timeout(), Some(Duration::ZERO));
        let neg_ident = Expr::UnaryOp {
            op: sqlparser::ast::UnaryOperator::Minus,
            expr: Box::new(Expr::Identifier(Ident::new("timeout_var"))),
        };
        assert!(matches!(
            set_query_timeout(vec![neg_ident], mysql_ctx),
            Err(Error::NotSupported { .. })
        ));
    }
}
