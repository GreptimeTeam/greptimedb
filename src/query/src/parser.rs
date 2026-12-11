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

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use chrono::DateTime;
use common_error::ext::{BoxedError, PlainError};
use common_error::status_code::StatusCode;
use common_telemetry::tracing;
use once_cell::sync::Lazy;
use promql_parser::parser::Expr::Extension;
use promql_parser::parser::ast::{Extension as NodeExtension, ExtensionExpr};
use promql_parser::parser::value::ValueType;
use promql_parser::parser::{EvalStmt, Expr};
use regex::Regex;
use session::context::QueryContextRef;
use snafu::{OptionExt, ResultExt};
use sql::dialect::GreptimeDbDialect;
use sql::parser::{ParseOptions, ParserContext};
use sql::statements::statement::Statement;

use crate::error::{
    AddSystemTimeOverflowSnafu, MultipleStatementsSnafu, ParseFloatSnafu, ParseTimestampSnafu,
    QueryParseSnafu, Result, TryIntoDurationSnafu, UnimplementedSnafu,
};
use crate::metrics::{PARSE_PROMQL_ELAPSED, PARSE_SQL_ELAPSED};

pub const DEFAULT_LOOKBACK_STRING: &str = "5m";
pub const EXPLAIN_NODE_NAME: &str = "EXPLAIN";
pub const EXPLAIN_VERBOSE_NODE_NAME: &str = "EXPLAIN VERBOSE";
pub const ANALYZE_NODE_NAME: &str = "ANALYZE";
pub const ANALYZE_VERBOSE_NODE_NAME: &str = "ANALYZE VERBOSE";
pub const ALIAS_NODE_NAME: &str = "ALIAS";
/// The smallest step the PromQL planner can evaluate, as it works in milliseconds.
const MIN_PROMQL_STEP: Duration = Duration::from_millis(1);

#[derive(Debug, Clone)]
pub enum QueryStatement {
    Sql(Statement),
    // The optional String is the alias name
    Promql(EvalStmt, Option<String>),
}

impl QueryStatement {
    pub fn post_process(self, params: HashMap<String, String>) -> Result<QueryStatement> {
        match self {
            QueryStatement::Sql(_) => UnimplementedSnafu {
                operation: "sql post process",
            }
            .fail(),
            QueryStatement::Promql(mut eval_stmt, alias) => {
                let node_name = match params.get("name") {
                    Some(name) => name.as_str(),
                    None => "",
                };
                let extension_node = Self::create_extension_node(node_name, eval_stmt.expr);
                eval_stmt.expr = Extension(extension_node.unwrap());
                Ok(QueryStatement::Promql(eval_stmt, alias))
            }
        }
    }

    fn create_extension_node(node_name: &str, expr: Expr) -> Option<NodeExtension> {
        match node_name {
            ANALYZE_NODE_NAME => Some(NodeExtension {
                expr: Arc::new(AnalyzeExpr { expr }),
            }),
            ANALYZE_VERBOSE_NODE_NAME => Some(NodeExtension {
                expr: Arc::new(AnalyzeVerboseExpr { expr }),
            }),
            EXPLAIN_NODE_NAME => Some(NodeExtension {
                expr: Arc::new(ExplainExpr { expr }),
            }),
            EXPLAIN_VERBOSE_NODE_NAME => Some(NodeExtension {
                expr: Arc::new(ExplainVerboseExpr { expr }),
            }),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PromQuery {
    pub query: String,
    pub start: String,
    pub end: String,
    pub step: String,
    pub lookback: String,
    pub alias: Option<String>,
}

impl Default for PromQuery {
    fn default() -> Self {
        PromQuery {
            query: String::new(),
            start: String::from("0"),
            end: String::from("0"),
            step: String::from("5m"),
            lookback: String::from(DEFAULT_LOOKBACK_STRING),
            alias: None,
        }
    }
}

/// Parses a lookback delta: a number of seconds or a duration string.
///
/// Zero is accepted: TQL uses it to match only samples at the evaluation
/// timestamp. Negative and non-finite values are rejected. The HTTP API
/// replaces a zero or negative lookback with the default before this, as
/// Prometheus does.
fn parse_lookback(raw: &str) -> std::result::Result<Duration, String> {
    let lookback = match raw.parse::<f64>() {
        Ok(secs) => Duration::try_from_secs_f64(secs)
            .map_err(|e| format!("invalid lookback '{raw}': {e}"))?,
        Err(_) => {
            let duration = parse_duration_string(raw)?;
            // A zero duration string such as `0s` is rejected, as before.
            if duration.is_zero() {
                return Err(format!("{raw:?} is not a positive duration"));
            }
            duration
        }
    };
    // Prometheus keeps the lookback in int64 nanoseconds; a larger one would wrap in the planner.
    if i64::try_from(lookback.as_nanos()).is_err() {
        return Err(format!(
            "cannot parse {raw:?} to a valid duration. It overflows int64"
        ));
    }
    Ok(lookback)
}

/// The Prometheus duration string grammar: whole numbers with units from
/// largest to smallest, each unit at most once.
static DURATION_REGEX: Lazy<Regex> = Lazy::new(|| {
    Regex::new(r"^((?P<y>\d+)y)?((?P<w>\d+)w)?((?P<d>\d+)d)?((?P<h>\d+)h)?((?P<m>\d+)m)?((?P<s>\d+)s)?((?P<ms>\d+)ms)?$")
        .unwrap()
});

/// Parses a duration string such as `1h30m` or `0s` like Prometheus does, adding
/// the unit counts with overflow checks. `promql_parser::util::parse_duration`
/// is not used: it drops a unit count above `u32::MAX` and rejects zero.
fn parse_duration_string(raw: &str) -> std::result::Result<Duration, String> {
    let invalid = || format!("cannot parse {raw:?} to a valid duration");
    let caps = DURATION_REGEX.captures(raw).ok_or_else(invalid)?;
    let mut millis: u64 = 0;
    for (unit, unit_millis) in [
        ("y", 365 * 24 * 3600 * 1000),
        ("w", 7 * 24 * 3600 * 1000),
        ("d", 24 * 3600 * 1000),
        ("h", 3600 * 1000),
        ("m", 60 * 1000),
        ("s", 1000),
        ("ms", 1),
    ] {
        let Some(count) = caps.name(unit) else {
            continue;
        };
        let count: u64 = count.as_str().parse().map_err(|_| invalid())?;
        millis = count
            .checked_mul(unit_millis)
            .and_then(|part| millis.checked_add(part))
            .ok_or_else(invalid)?;
    }
    Ok(Duration::from_millis(millis))
}

/// Returns the lookback to evaluate with. Like Prometheus, an unset, zero or
/// negative lookback, including a zero duration string such as `0s`, uses the
/// default. Other values are kept for [`parse_lookback`] to accept or reject.
pub fn lookback_or_default(lookback: Option<String>) -> String {
    let Some(lookback) = lookback else {
        return DEFAULT_LOOKBACK_STRING.to_string();
    };
    let non_positive = match lookback.parse::<f64>() {
        // Like Prometheus, a number below the int64 nanosecond range is an error, not the default.
        Ok(secs) => secs <= 0.0 && secs * 1e9 >= i64::MIN as f64,
        Err(_) => parse_duration_string(&lookback) == Ok(Duration::ZERO),
    };
    if non_positive {
        DEFAULT_LOOKBACK_STRING.to_string()
    } else {
        lookback
    }
}

/// Query language parser, supports parsing SQL and PromQL
pub struct QueryLanguageParser {}

impl QueryLanguageParser {
    /// Try to parse SQL with GreptimeDB dialect, return the statement when success.
    pub fn parse_sql(sql: &str, query_ctx: &QueryContextRef) -> Result<QueryStatement> {
        let _timer = PARSE_SQL_ELAPSED.start_timer();
        let scheduled_time =
            crate::options::parse_scheduled_time_datetime(&query_ctx.extensions())?;
        let mut statement = ParserContext::create_with_dialect(
            sql,
            &GreptimeDbDialect {},
            ParseOptions { scheduled_time },
        )
        .map_err(BoxedError::new)
        .context(QueryParseSnafu { query: sql })?;
        if statement.len() != 1 {
            MultipleStatementsSnafu {
                query: sql.to_string(),
            }
            .fail()
        } else {
            Ok(QueryStatement::Sql(statement.pop().unwrap()))
        }
    }

    /// Try to parse PromQL, return the statement when success.
    #[tracing::instrument(skip_all)]
    pub fn parse_promql(query: &PromQuery, _query_ctx: &QueryContextRef) -> Result<QueryStatement> {
        let _timer = PARSE_PROMQL_ELAPSED.start_timer();

        let expr = promql_parser::parser::parse(&query.query)
            .map_err(|msg| BoxedError::new(PlainError::new(msg, StatusCode::InvalidArguments)))
            .context(QueryParseSnafu {
                query: &query.query,
            })?;

        let start = Self::parse_promql_timestamp(&query.start)
            .map_err(BoxedError::new)
            .context(QueryParseSnafu {
                query: &query.query,
            })?;

        let end = Self::parse_promql_timestamp(&query.end)
            .map_err(BoxedError::new)
            .context(QueryParseSnafu {
                query: &query.query,
            })?;

        let step = Self::parse_promql_step(&query.step)
            .map_err(|msg| BoxedError::new(PlainError::new(msg, StatusCode::InvalidArguments)))
            .context(QueryParseSnafu {
                query: &query.query,
            })?;

        let lookback_delta = parse_lookback(&query.lookback)
            .map_err(|msg| BoxedError::new(PlainError::new(msg, StatusCode::InvalidArguments)))
            .context(QueryParseSnafu {
                query: &query.query,
            })?;

        let eval_stmt = EvalStmt {
            expr,
            start,
            end,
            interval: step,
            lookback_delta,
        };
        if let Some(alias) = &query.alias {
            let eval_stmt = Self::apply_alias_extension(eval_stmt, alias);
            return Ok(QueryStatement::Promql(eval_stmt, query.alias.clone()));
        }
        Ok(QueryStatement::Promql(eval_stmt, None))
    }

    pub(crate) fn apply_alias_extension(mut eval_stmt: EvalStmt, alias: &str) -> EvalStmt {
        let expr = eval_stmt.expr;
        eval_stmt.expr = Extension(NodeExtension {
            expr: Arc::new(AliasExpr {
                expr,
                alias: alias.to_string(),
            }),
        });
        eval_stmt
    }

    /// Parses the evaluation step like Prometheus: a number of seconds or a duration string.
    /// The planner evaluates in whole milliseconds, so a step below 1ms is rejected rather
    /// than truncated to zero.
    fn parse_promql_step(step: &str) -> std::result::Result<Duration, String> {
        // Numbers are parsed here because `parse_duration` panics on a negative, NaN or
        // overflowing number of seconds.
        let duration = match step.parse::<f64>() {
            Ok(secs) if secs <= 0.0 => {
                return Err(
                    "zero or negative query resolution step widths are not accepted. Try a positive integer"
                        .to_string(),
                );
            }
            Ok(secs) => Duration::try_from_secs_f64(secs)
                .map_err(|e| format!("cannot parse {step:?} to a valid duration: {e}"))?,
            Err(_) => {
                // `parse_duration` skips a component whose number doesn't fit in u32, which
                // would shorten the step (`4294967296y1s` parses as 1s).
                let has_overflowing_component = step
                    .split(|c: char| !c.is_ascii_digit())
                    .any(|number| !number.is_empty() && number.parse::<u32>().is_err());
                if has_overflowing_component {
                    return Err(format!("cannot parse {step:?} to a valid duration"));
                }
                promql_parser::util::parse_duration(step)?
            }
        };
        if duration < MIN_PROMQL_STEP {
            return Err(format!(
                "query resolution step width {step} is not supported, it must be at least 1ms"
            ));
        }
        // Prometheus keeps the step in int64 nanoseconds; a larger one would wrap in the planner.
        if i64::try_from(duration.as_nanos()).is_err() {
            return Err(format!(
                "cannot parse {step:?} to a valid duration. It overflows int64"
            ));
        }
        Ok(duration)
    }

    pub fn parse_promql_timestamp(timestamp: &str) -> Result<SystemTime> {
        // try rfc3339 format
        let rfc3339_result = DateTime::parse_from_rfc3339(timestamp)
            .context(ParseTimestampSnafu { raw: timestamp })
            .map(Into::<SystemTime>::into);

        // shorthand
        if rfc3339_result.is_ok() {
            return rfc3339_result;
        }

        // try float format
        let secs = timestamp
            .parse::<f64>()
            .context(ParseFloatSnafu { raw: timestamp })
            // also report rfc3339 error if float parsing fails
            .map_err(|_| rfc3339_result.unwrap_err())?;

        // Prometheus accepts timestamps before the Unix epoch. Follow the arithmetic of its
        // `parseTime` and `timestamp.FromTime` step by step: the float fraction is rounded to
        // milliseconds before any conversion to nanoseconds, which decides boundary values
        // like 1.0005, whose fraction is just below 0.0005.
        let magnitude = Duration::try_from_secs_f64(secs.abs())
            .context(TryIntoDurationSnafu { raw: timestamp })?;
        let whole = secs.trunc();
        let fraction = ((secs - whole) * 1000.0).round() / 1000.0;
        let nanos = whole as i128 * 1_000_000_000 + (fraction * 1e9) as i128;
        let millis = nanos.div_euclid(1_000_000);
        let duration = u64::try_from(millis.unsigned_abs())
            .ok()
            .map(Duration::from_millis)
            .context(AddSystemTimeOverflowSnafu {
                duration: magnitude,
            })?;
        if millis < 0 {
            SystemTime::UNIX_EPOCH
                .checked_sub(duration)
                .context(AddSystemTimeOverflowSnafu { duration })
        } else {
            SystemTime::UNIX_EPOCH
                .checked_add(duration)
                .context(AddSystemTimeOverflowSnafu { duration })
        }
    }
}

macro_rules! define_node_ast_extension {
    ($name:ident, $name_expr:ident, $expr_type:ty, $extension_name:expr) => {
        /// The implementation of the `$name_expr` extension AST node
        #[derive(Debug, Clone)]
        pub struct $name_expr {
            pub expr: $expr_type,
        }

        impl ExtensionExpr for $name_expr {
            fn as_any(&self) -> &dyn Any {
                self
            }

            fn name(&self) -> &str {
                $extension_name
            }

            fn value_type(&self) -> ValueType {
                self.expr.value_type()
            }

            fn children(&self) -> &[Expr] {
                std::slice::from_ref(&self.expr)
            }

            fn with_new_children(&self, children: Vec<Expr>) -> Arc<dyn ExtensionExpr> {
                let mut iter = children.into_iter();
                match (iter.next(), iter.next()) {
                    (Some(expr), None) => Arc::new($name_expr { expr }),
                    _ => Arc::new(self.clone()),
                }
            }
        }

        #[allow(rustdoc::broken_intra_doc_links)]
        #[derive(Debug, Clone)]
        pub struct $name {
            pub expr: Arc<$name_expr>,
        }

        impl $name {
            pub fn new(expr: $expr_type) -> Self {
                Self {
                    expr: Arc::new($name_expr { expr }),
                }
            }
        }
    };
}

define_node_ast_extension!(Analyze, AnalyzeExpr, Expr, ANALYZE_NODE_NAME);
define_node_ast_extension!(
    AnalyzeVerbose,
    AnalyzeVerboseExpr,
    Expr,
    ANALYZE_VERBOSE_NODE_NAME
);
define_node_ast_extension!(Explain, ExplainExpr, Expr, EXPLAIN_NODE_NAME);
define_node_ast_extension!(
    ExplainVerbose,
    ExplainVerboseExpr,
    Expr,
    EXPLAIN_VERBOSE_NODE_NAME
);
#[derive(Debug, Clone)]
pub struct AliasExpr {
    pub expr: Expr,
    pub alias: String,
}
impl ExtensionExpr for AliasExpr {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn name(&self) -> &str {
        ALIAS_NODE_NAME
    }
    fn value_type(&self) -> ValueType {
        self.expr.value_type()
    }
    fn children(&self) -> &[Expr] {
        std::slice::from_ref(&self.expr)
    }
    fn with_new_children(&self, children: Vec<Expr>) -> Arc<dyn ExtensionExpr> {
        let mut iter = children.into_iter();
        match (iter.next(), iter.next()) {
            (Some(expr), None) => Arc::new(Self {
                expr,
                alias: self.alias.clone(),
            }),
            _ => Arc::new(self.clone()),
        }
    }
}
#[derive(Debug, Clone)]
pub struct Alias {
    pub expr: Arc<AliasExpr>,
}
impl Alias {
    pub fn new(expr: Expr, alias: String) -> Self {
        Self {
            expr: Arc::new(AliasExpr { expr, alias }),
        }
    }
}

#[cfg(test)]
mod test {
    use session::context::{QueryContext, QueryContextBuilder};

    use super::*;

    // Detailed logic tests are covered in the parser crate.
    #[test]
    fn parse_sql_simple() {
        let sql = "select * from t1";
        let stmt = QueryLanguageParser::parse_sql(sql, &QueryContext::arc()).unwrap();
        let QueryStatement::Sql(sql_stmt) = stmt else {
            panic!("Expected SQL statement, got {:?}", stmt);
        };
        assert_eq!("SELECT * FROM t1", sql_stmt.to_string());
    }

    #[test]
    fn parse_sql_tql_uses_scheduled_time_extension() {
        let ctx = Arc::new(
            QueryContextBuilder::default()
                .set_extension(
                    crate::options::FLOW_SCHEDULED_TIME_MILLIS.to_string(),
                    "1700000000000".to_string(),
                )
                .build(),
        );
        let query = "TQL EVAL (now() - '10 minutes'::interval, now(), '1m') http_requests_total";
        let stmt = QueryLanguageParser::parse_sql(query, &ctx).unwrap();

        match stmt {
            QueryStatement::Sql(sql::statements::statement::Statement::Tql(
                sql::statements::tql::Tql::Eval(eval),
            )) => {
                assert_eq!(eval.start, "1699999400");
                assert_eq!(eval.end, "1700000000");
                assert_eq!(eval.step, "1m");
                assert_eq!(eval.query, "http_requests_total");
            }
            _ => panic!("Expected TQL eval statement, got {stmt:?}"),
        }
    }

    #[test]
    fn parse_promql_timestamp_matches_prometheus_millis() {
        // Expected values are Prometheus' `timestamp.FromTime(parseTime(input))`.
        for (input, millis) in [
            ("-30000.5", -30_000_500),
            ("-0.001", -1),
            ("-0.0006", -1),
            ("-1.2346", -1235),
            ("1.2346", 1235),
            ("0.0004", 0),
            ("1.0005", 1000),
            ("-1.0005", -1000),
            ("0.0004999999", 0),
            ("1969-12-31T23:59:59.9999Z", -1),
            ("1970-01-01T00:00:00.0009Z", 0),
        ] {
            let result = QueryLanguageParser::parse_promql_timestamp(input).unwrap();
            assert_eq!(
                crate::promql::label_values::signed_millis_since_epoch(result).unwrap(),
                millis,
                "{input}"
            );
        }
    }

    #[test]
    fn parse_promql_timestamp() {
        let cases = vec![
            (
                "1435781451.781",
                SystemTime::UNIX_EPOCH
                    .checked_add(Duration::from_secs_f64(1435781451.781))
                    .unwrap(),
            ),
            ("0.000", SystemTime::UNIX_EPOCH),
            ("00", SystemTime::UNIX_EPOCH),
            (
                "2015-07-01T20:10:51.781Z",
                SystemTime::UNIX_EPOCH
                    .checked_add(Duration::from_secs_f64(1435781451.781))
                    .unwrap(),
            ),
            ("1970-01-01T00:00:00.000Z", SystemTime::UNIX_EPOCH),
        ];

        for (input, expected) in cases {
            let result = QueryLanguageParser::parse_promql_timestamp(input).unwrap();

            let result = result
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_millis();
            let expected = expected
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_millis();

            // assert difference < 0.1 second
            assert!(result.abs_diff(expected) < 100);
        }

        // i64::MAX + 1
        let timestamp = "9223372036854775808.000";
        let result = QueryLanguageParser::parse_promql_timestamp(timestamp);
        assert_eq!(
            result.unwrap_err().to_string(),
            "Failed to add duration '9223372036854775808s' to SystemTime, overflowed"
        );
    }

    #[test]
    fn parse_promql_simple() {
        let promql = PromQuery {
            query: "http_request".to_string(),
            start: "2022-02-13T17:14:00Z".to_string(),
            end: "2023-02-13T17:14:00Z".to_string(),
            step: "1d".to_string(),
            lookback: "5m".to_string(),
            alias: Some("my_query".to_string()),
        };

        #[cfg(not(windows))]
        let expected = String::from(
            "\
            Promql(EvalStmt { \
                expr: Extension(Extension { \
                    expr: AliasExpr { \
                        expr: VectorSelector(VectorSelector { \
                            name: Some(\"http_request\"), \
                            matchers: Matchers { matchers: [], or_matchers: [] }, \
                            offset: None, at: None \
                        }), \
                        alias: \"my_query\" \
                    } \
                }), \
                start: SystemTime { tv_sec: 1644772440, tv_nsec: 0 }, \
                end: SystemTime { tv_sec: 1676308440, tv_nsec: 0 }, \
                interval: 86400s, \
                lookback_delta: 300s \
            }, Some(\"my_query\"))",
        );

        // Windows has different debug output for SystemTime.
        #[cfg(windows)]
        let expected = String::from(
            "\
            Promql(EvalStmt { \
                expr: Extension(Extension { \
                    expr: AliasExpr { \
                        expr: VectorSelector(VectorSelector { \
                            name: Some(\"http_request\"), \
                            matchers: Matchers { matchers: [], or_matchers: [] }, \
                            offset: None, at: None \
                        }), \
                        alias: \"my_query\" \
                    } \
                }), \
                start: SystemTime { intervals: 132892460400000000 }, \
                end: SystemTime { intervals: 133207820400000000 }, \
                interval: 86400s, \
                lookback_delta: 300s \
            }, Some(\"my_query\"))",
        );

        let result = QueryLanguageParser::parse_promql(&promql, &QueryContext::arc()).unwrap();
        assert_eq!(format!("{result:?}"), expected);
    }

    #[test]
    fn parse_promql_validates_step() {
        let parse = |step: &str| {
            let promql = PromQuery {
                query: "vector(1)".to_string(),
                start: "0".to_string(),
                end: "10".to_string(),
                step: step.to_string(),
                ..Default::default()
            };
            QueryLanguageParser::parse_promql(&promql, &QueryContext::arc())
        };

        for (step, expected) in [
            ("1", Duration::from_secs(1)),
            ("0.5", Duration::from_millis(500)),
            ("0.001", Duration::from_millis(1)),
            ("15s", Duration::from_secs(15)),
            // Unit counts above u32::MAX are kept, as in Prometheus.
            ("4294967296s", Duration::from_secs(4_294_967_296)),
        ] {
            let Ok(QueryStatement::Promql(eval_stmt, _)) = parse(step) else {
                panic!("step {step} should parse");
            };
            assert_eq!(expected, eval_stmt.interval, "{step}");
        }

        let non_positive = "zero or negative query resolution step widths are not accepted";
        for (step, error) in [
            ("0", non_positive),
            ("-1", non_positive),
            ("-0.5", non_positive),
            ("0.0001", "it must be at least 1ms"),
            ("NaN", "cannot parse \"NaN\" to a valid duration"),
            ("1e30", "cannot parse \"1e30\" to a valid duration"),
            ("inf", "cannot parse \"inf\" to a valid duration"),
            (
                "2305843009213693952",
                "cannot parse \"2305843009213693952\" to a valid duration. It overflows int64",
            ),
            (
                "4294967296y1s",
                "cannot parse \"4294967296y1s\" to a valid duration",
            ),
        ] {
            let error_msg = common_error::ext::ErrorExt::output_msg(&parse(step).unwrap_err());
            assert!(error_msg.contains(error), "{step}: {error_msg}");
        }
    }

    #[test]
    fn test_parse_promql_lookback() {
        let parse = |lookback: &str| {
            let query = PromQuery {
                query: "vector(1)".to_string(),
                start: "0".to_string(),
                end: "100".to_string(),
                step: "1".to_string(),
                lookback: lookback.to_string(),
                alias: None,
            };
            QueryLanguageParser::parse_promql(&query, &QueryContext::arc())
        };

        // Zero is kept: TQL uses it to match only exact timestamps.
        for (lookback, expected) in [
            ("0", Duration::ZERO),
            ("0.5", Duration::from_millis(500)),
            ("30", Duration::from_secs(30)),
            ("1m", Duration::from_secs(60)),
            ("9223372036", Duration::from_secs(9_223_372_036)),
            // Unit counts above u32::MAX are kept, not dropped.
            ("4294967296s", Duration::from_secs(4_294_967_296)),
            (
                "1h4294967296ms",
                Duration::from_secs(3600) + Duration::from_millis(4_294_967_296),
            ),
        ] {
            let Ok(QueryStatement::Promql(eval_stmt, _)) = parse(lookback) else {
                panic!("lookback={lookback} must parse");
            };
            assert_eq!(expected, eval_stmt.lookback_delta, "lookback={lookback}");
        }

        // `0s` is rejected: only the HTTP API maps it to the default.
        for lookback in [
            "0s",
            "-1",
            "-0.5",
            "-1s",
            "NaN",
            "inf",
            "-inf",
            "1e400",
            "9223372037",
            "1e16",
            "293y",
            "0m0s",
            "10000000000s1ms",
        ] {
            assert!(
                parse(lookback).is_err(),
                "lookback={lookback} must be rejected"
            );
        }
    }

    #[test]
    fn test_lookback_or_default() {
        // Prometheus uses its default lookback for these.
        for lookback in [
            None,
            Some("0"),
            Some("-1"),
            Some("-0.5"),
            Some("0s"),
            Some("0m0s"),
            Some("0ms"),
            Some("-9223372036"),
        ] {
            assert_eq!(
                DEFAULT_LOOKBACK_STRING,
                lookback_or_default(lookback.map(str::to_string)),
                "lookback={lookback:?}"
            );
        }
        // Kept as given; the parser rejects the invalid ones.
        for lookback in [
            "30",
            "1m",
            "1h0m",
            "-1s",
            "-0s",
            "0 sec",
            "NaN",
            "-inf",
            "0x",
            "abc",
            // Below the int64 nanosecond range: an error in Prometheus, not the default.
            "-9223372037",
            "-1e16",
        ] {
            assert_eq!(
                lookback,
                lookback_or_default(Some(lookback.to_string())),
                "lookback={lookback}"
            );
        }
    }
}
