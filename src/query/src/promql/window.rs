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

//! A planner-agnostic evaluation-window helper for incremental rollups.
//!
//! This module deliberately does not know about the legacy or native PromQL
//! planner, a cache, a materialized sink, or Flow. It only turns a span of
//! indices on an already parsed statement's grid into a smaller [`EvalStmt`].

use std::collections::BTreeSet;
use std::fmt;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use datatypes::series::time::GridSpec;
use promql_parser::parser::{
    AggregateExpr, BinaryExpr, Call, EvalStmt, Expr as PromExpr, MatrixSelector, ParenExpr,
    UnaryExpr, VectorSelector,
};

use crate::promql::label_values::signed_millis_since_epoch;

/// A statement span that cannot be turned into an evaluation window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowError {
    /// The expression cannot be evaluated one grid point at a time.
    NotEligible,
    /// The requested grid span is empty or lies outside the original grid.
    InvalidSpan,
    /// The grid arithmetic cannot be represented.
    Overflow,
}

impl fmt::Display for WindowError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotEligible => f.write_str("the PromQL expression is not windowable"),
            Self::InvalidSpan => f.write_str("the requested evaluation span is invalid"),
            Self::Overflow => f.write_str("the evaluation span overflows the time grid"),
        }
    }
}

impl std::error::Error for WindowError {}

/// Returns the statement for output grid indices `[first, last)`.
///
/// The grid is the planners' millisecond grid: `start` and `end` are floored to
/// whole milliseconds and points are `start_ms + i * step_ms`. Expression, step
/// and lookback are kept, and a statement planning would refuse yields no window.
/// The caller must still read the input history each point needs (e.g. the full
/// range of `rate(x[5m])`).
pub fn windowed_eval_stmt(
    original: &EvalStmt,
    first: usize,
    last: usize,
) -> Result<EvalStmt, WindowError> {
    WindowGrid::of(original)?.window(original, first, last)
}

/// Whether `expr` evaluates one grid point at a time, reading only that point's inputs.
///
/// A window keeps every point's evaluation time and the history its lookback can reach,
/// so a value that depends on nothing else survives being split off. Every expression
/// shape that preserves this is admitted — named selectors, matrix selectors, calls,
/// aggregates with their parameters, unary and binary operators with any vector
/// matching, parentheses, and literal arguments — and only what demonstrably breaks it
/// fails closed:
/// - a selector with an `@` or `offset` modifier, without a name, with an `or` matcher,
///   or with a `__name__`, `__schema__`, or `__database__` matcher: none of them pins
///   down the table the selector reads;
/// - a subquery, whose own step a window would have to keep;
/// - a call to one of [`UNSAFE_FUNCTIONS`], which reads the query's parameters or series
///   the expression does not select;
/// - an expression naming no source at all.
pub fn is_windowable(expr: &PromExpr) -> bool {
    WindowInputs::of(expr).is_ok()
}

/// The tables `expr` reads, sorted and deduplicated.
///
/// An expression [`is_windowable`] reads at least one, and every one of them has to be
/// tracked by a window. Anything [`is_windowable`] refuses is [`WindowError::NotEligible`].
pub fn windowed_source_tables(expr: &PromExpr) -> Result<Vec<&str>, WindowError> {
    Ok(WindowInputs::of(expr)?.sources.into_iter().collect())
}

/// The widest range selector `expr` folds, in milliseconds, or zero when it folds none.
///
/// [`WindowGrid::of`] runs this to refuse what planning refuses and to validate the range
/// of every input, not only the widest.
pub fn max_input_range_ms(expr: &PromExpr) -> Result<i64, WindowError> {
    Ok(WindowInputs::of(expr)?.max_input_range_ms)
}

/// The functions a window cannot evaluate, sorted.
///
/// `start`, `end` and `range` read the query's own parameters, which a window changes;
/// `info` joins an info metric that none of the expression's selectors names. `step`
/// reads the interval, which a window keeps, so it is safe.
const UNSAFE_FUNCTIONS: &[&str] = &["end", "info", "range", "start"];

/// What a windowed expression reads: every source it names, and how far back the widest
/// of them reaches.
struct WindowInputs<'a> {
    sources: BTreeSet<&'a str>,
    max_input_range_ms: i64,
}

impl<'a> WindowInputs<'a> {
    /// The inputs of `expr`, or [`WindowError::NotEligible`] when it is not windowable.
    fn of(expr: &'a PromExpr) -> Result<Self, WindowError> {
        let mut inputs = Self {
            sources: BTreeSet::new(),
            max_input_range_ms: 0,
        };
        inputs.visit(expr)?;
        if inputs.sources.is_empty() {
            return Err(WindowError::NotEligible);
        }
        Ok(inputs)
    }

    /// Visits every subexpression, failing closed on what a window cannot split.
    fn visit(&mut self, expr: &'a PromExpr) -> Result<(), WindowError> {
        match expr {
            PromExpr::NumberLiteral(_) | PromExpr::StringLiteral(_) => Ok(()),
            PromExpr::Paren(ParenExpr { expr }) | PromExpr::Unary(UnaryExpr { expr }) => {
                self.visit(expr)
            }
            PromExpr::Aggregate(AggregateExpr { expr, param, .. }) => {
                self.visit(expr)?;
                if let Some(param) = param {
                    self.visit(param)?;
                }
                Ok(())
            }
            PromExpr::Binary(BinaryExpr { lhs, rhs, .. }) => {
                self.visit(lhs)?;
                self.visit(rhs)
            }
            PromExpr::Call(Call { func, args }) => {
                if UNSAFE_FUNCTIONS.contains(&func.name) {
                    return Err(WindowError::NotEligible);
                }
                args.args.iter().try_for_each(|arg| self.visit(arg))
            }
            PromExpr::VectorSelector(selector) => {
                let table = named_selector(selector).ok_or(WindowError::NotEligible)?;
                self.sources.insert(table);
                Ok(())
            }
            PromExpr::MatrixSelector(MatrixSelector { vs, range }) => {
                let table = named_selector(vs).ok_or(WindowError::NotEligible)?;
                self.sources.insert(table);
                self.max_input_range_ms = self.max_input_range_ms.max(range_millis(*range)?);
                Ok(())
            }
            PromExpr::Subquery(_) | PromExpr::Extension(_) => Err(WindowError::NotEligible),
        }
    }
}

/// The table `selector` names, or `None` for `@`/`offset`, an unnamed selector, `or`
/// matchers, or a `__name__`/`__schema__`/`__database__` matcher (see [`is_windowable`]).
fn named_selector(selector: &VectorSelector) -> Option<&str> {
    if selector.at.is_some()
        || selector.offset.is_some()
        || !selector.matchers.or_matchers.is_empty()
        || selector.matchers.matchers.iter().any(|matcher| {
            matches!(
                matcher.name.as_str(),
                "__name__" | "__schema__" | "__database__"
            )
        })
    {
        return None;
    }
    selector.name.as_deref()
}

/// A step as the positive whole number of milliseconds planning lays its grid out with.
///
/// The step is the grid, so a step carrying a sub-millisecond part is refused rather
/// than narrowed: the narrowed step would lay out a different grid than the statement
/// asked for, and every point of a window would move with it.
fn step_millis(duration: Duration) -> Result<i64, WindowError> {
    if !duration.subsec_nanos().is_multiple_of(1_000_000) {
        return Err(WindowError::InvalidSpan);
    }
    let millis = i64::try_from(duration.as_millis()).map_err(|_| WindowError::Overflow)?;
    if millis <= 0 {
        return Err(WindowError::InvalidSpan);
    }
    Ok(millis)
}

/// A range selector's window as the positive millisecond count planning narrows it to.
///
/// Planning narrows a range by truncation, so a fractional millisecond folds what its
/// whole milliseconds fold; a positive range that narrows to zero folds nothing and
/// selects nothing, which is not a window this helper can split.
fn range_millis(duration: Duration) -> Result<i64, WindowError> {
    let millis = i64::try_from(duration.as_millis()).map_err(|_| WindowError::Overflow)?;
    if millis <= 0 {
        return Err(WindowError::InvalidSpan);
    }
    Ok(millis)
}

/// The millisecond evaluation grid both planners use for a statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WindowGrid {
    spec: GridSpec,
    /// Last grid point, in milliseconds since the epoch.
    last_ms: i64,
}

impl WindowGrid {
    /// The grid `stmt` is evaluated on, refusing what planning refuses.
    pub fn of(stmt: &EvalStmt) -> Result<Self, WindowError> {
        max_input_range_ms(&stmt.expr)?;
        let step_ms = step_millis(stmt.interval)?;
        // Planning keeps the lookback in i64 milliseconds.
        i64::try_from(stmt.lookback_delta.as_millis()).map_err(|_| WindowError::Overflow)?;

        let spec = grid_spec(millis(stmt.start)?, millis(stmt.end)?, step_ms)?;
        Ok(Self {
            spec,
            last_ms: grid_last_ms(&spec)?,
        })
    }

    /// First grid point, in milliseconds since the epoch.
    pub fn start_ms(&self) -> i64 {
        self.spec.start_ms
    }

    /// Positive length of one step, in milliseconds.
    pub fn step_ms(&self) -> i64 {
        self.spec.step_ms
    }

    /// How many points the grid holds.
    pub fn points(&self) -> u64 {
        self.spec.len
    }

    /// Last grid point, in milliseconds since the epoch.
    pub fn last_ms(&self) -> i64 {
        self.last_ms
    }

    /// The phase of the grid, in milliseconds: the distance from the last
    /// step-aligned instant at or before its first point.
    ///
    /// Two statements with the same step evaluate on the same grid exactly when
    /// their phases are equal, so this is what makes spans laid out from one
    /// statement's grid reusable by another.
    pub fn phase_ms(&self) -> i64 {
        self.spec.start_ms.rem_euclid(self.spec.step_ms)
    }

    /// The timestamp of grid index `index`, in milliseconds since the epoch.
    ///
    /// An index at or past [`WindowGrid::points`] continues the grid rather than
    /// failing, so a caller can name the instant just past its last point.
    pub fn point_ms(&self, index: u64) -> Result<i64, WindowError> {
        let offset = i128::from(index) * i128::from(self.spec.step_ms);
        i64::try_from(i128::from(self.spec.start_ms) + offset).map_err(|_| WindowError::Overflow)
    }

    fn window(
        &self,
        original: &EvalStmt,
        first: usize,
        last: usize,
    ) -> Result<EvalStmt, WindowError> {
        if first >= last {
            return Err(WindowError::InvalidSpan);
        }
        let first = u64::try_from(first).map_err(|_| WindowError::Overflow)?;
        let last = u64::try_from(last).map_err(|_| WindowError::Overflow)?;
        if last > self.spec.len {
            return Err(WindowError::InvalidSpan);
        }

        Ok(EvalStmt {
            expr: original.expr.clone(),
            start: system_time(self.point_ms(first)?)?,
            end: system_time(self.point_ms(last - 1)?)?,
            interval: original.interval,
            lookback_delta: original.lookback_delta,
        })
    }
}

/// The grid of `start_ms..=end_ms` at `step_ms`; an inverted range is `InvalidSpan`, not `Overflow`.
fn grid_spec(start_ms: i64, end_ms: i64, step_ms: i64) -> Result<GridSpec, WindowError> {
    if end_ms < start_ms {
        return Err(WindowError::InvalidSpan);
    }
    GridSpec::try_from_range(start_ms, end_ms, step_ms).map_err(|_| WindowError::Overflow)
}

/// The last point of `spec`, in milliseconds since the epoch.
fn grid_last_ms(spec: &GridSpec) -> Result<i64, WindowError> {
    let offset = i128::from(spec.len - 1) * i128::from(spec.step_ms);
    i64::try_from(i128::from(spec.start_ms) + offset).map_err(|_| WindowError::Overflow)
}

/// A time as the millisecond the planners read for it.
fn millis(time: SystemTime) -> Result<i64, WindowError> {
    signed_millis_since_epoch(time).map_err(|_| WindowError::Overflow)
}

/// The [`SystemTime`] of a whole millisecond, on either side of the epoch.
///
/// Both planners floor a time to milliseconds, so a window bound carrying a
/// sub-millisecond field would be read as the millisecond below it. Building
/// every bound here keeps the window on the grid instead.
fn system_time(millis: i64) -> Result<SystemTime, WindowError> {
    let magnitude = Duration::from_millis(millis.unsigned_abs());
    let time = if millis >= 0 {
        UNIX_EPOCH.checked_add(magnitude)
    } else {
        UNIX_EPOCH.checked_sub(magnitude)
    };
    time.ok_or(WindowError::Overflow)
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use promql_parser::parser::parse;

    use super::*;

    fn stmt(expr: &str) -> EvalStmt {
        let expr = parse(expr).expect("the expression parses");
        EvalStmt {
            expr,
            start: UNIX_EPOCH + Duration::from_secs(1),
            end: UNIX_EPOCH + Duration::from_secs(1) + Duration::from_secs(37 * 4),
            interval: Duration::from_secs(37),
            lookback_delta: Duration::from_secs(300),
        }
    }

    fn stmt_between(expr: &str, start: SystemTime, end: SystemTime, step: Duration) -> EvalStmt {
        EvalStmt {
            start,
            end,
            interval: step,
            ..stmt(expr)
        }
    }

    /// [`stmt`] with the range of the matrix selector its `rate` folds over replaced.
    fn stmt_with_range(expr: &str, range: Duration) -> EvalStmt {
        let mut original = stmt(expr);
        let PromExpr::Call(call) = &mut original.expr else {
            panic!("{expr} is a call")
        };
        let PromExpr::MatrixSelector(matrix) = &mut *call.args.args[0] else {
            panic!("{expr} folds a matrix selector")
        };
        matrix.range = range;
        original
    }

    fn millis(time: SystemTime) -> u128 {
        time.duration_since(UNIX_EPOCH).unwrap().as_millis()
    }

    #[test]
    fn slices_on_the_original_grid_without_rounding() {
        let original = stmt("rate(x[5m])");
        let window = windowed_eval_stmt(&original, 2, 5).unwrap();

        assert_eq!(millis(window.start), 1_000 + 2 * 37_000);
        assert_eq!(millis(window.end), 1_000 + 4 * 37_000);
        assert_eq!(window.interval, original.interval);
        assert_eq!(window.lookback_delta, original.lookback_delta);
        assert_eq!(window.expr, original.expr);
        assert_eq!(millis(original.start), 1_000);
        assert_eq!(millis(original.end), 1_000 + 4 * 37_000);
    }

    #[test]
    fn rejects_empty_or_out_of_grid_spans() {
        let original = stmt("x");
        assert_eq!(
            windowed_eval_stmt(&original, 3, 3).unwrap_err(),
            WindowError::InvalidSpan
        );
        assert_eq!(
            windowed_eval_stmt(&original, 0, 6).unwrap_err(),
            WindowError::InvalidSpan
        );
        assert_eq!(
            windowed_eval_stmt(&original, 5, 6).unwrap_err(),
            WindowError::InvalidSpan
        );

        let mut backwards = original.clone();
        backwards.end = backwards.start - Duration::from_secs(1);
        assert_eq!(
            windowed_eval_stmt(&backwards, 0, 1).unwrap_err(),
            WindowError::InvalidSpan
        );

        let mut zero = original.clone();
        zero.interval = Duration::ZERO;
        assert_eq!(
            windowed_eval_stmt(&zero, 0, 1).unwrap_err(),
            WindowError::InvalidSpan
        );

        let mut sub_millisecond = original.clone();
        sub_millisecond.interval = Duration::from_nanos(1);
        assert_eq!(
            windowed_eval_stmt(&sub_millisecond, 0, 1).unwrap_err(),
            WindowError::InvalidSpan
        );

        let mut fractional_millisecond = original.clone();
        fractional_millisecond.interval = Duration::from_nanos(1_500_000);
        assert_eq!(
            windowed_eval_stmt(&fractional_millisecond, 0, 1).unwrap_err(),
            WindowError::InvalidSpan
        );
    }

    /// The grid is the integer one both planners build from their own
    /// millisecond endpoints, not one laid out from the `SystemTime`s: a start
    /// with a sub-millisecond field is not a grid point of either.
    #[test]
    fn windows_start_on_the_planners_millisecond_grid() {
        // `[epoch .. epoch + 2ms]` at `1ms`: planning floors the start to `0` and
        // holds three points, at 0ms, 1ms and 2ms.
        let original = stmt_between(
            "x",
            UNIX_EPOCH + Duration::from_micros(900),
            UNIX_EPOCH + Duration::from_millis(2),
            Duration::from_millis(1),
        );
        let third = windowed_eval_stmt(&original, 2, 3).unwrap();
        assert_eq!(millis(third.start), 2);
        assert_eq!(millis(third.end), 2);
        assert_eq!(third.start, UNIX_EPOCH + Duration::from_millis(2));

        // The first window starts on the floored point, not on `epoch + 900µs`.
        let first = windowed_eval_stmt(&original, 0, 1).unwrap();
        assert_eq!(first.start, UNIX_EPOCH);
        assert_eq!(first.end, UNIX_EPOCH);

        // An end that is not on the grid keeps the last point it can hold.
        let original = stmt_between(
            "x",
            UNIX_EPOCH + Duration::from_micros(900),
            UNIX_EPOCH + Duration::from_micros(3_600),
            Duration::from_millis(1),
        );
        let window = windowed_eval_stmt(&original, 1, 3).unwrap();
        assert_eq!(millis(window.start), 1);
        assert_eq!(millis(window.end), 2);
    }

    /// Times before the epoch floor the other way, and a window keeps that grid.
    #[test]
    fn windows_keep_the_pre_epoch_grid() {
        // `-1.5ms .. 1.5ms` floor to `-2ms .. 1ms`, four points at 1ms.
        let original = stmt_between(
            "x",
            UNIX_EPOCH - Duration::from_micros(1_500),
            UNIX_EPOCH + Duration::from_micros(1_500),
            Duration::from_millis(1),
        );
        let window = windowed_eval_stmt(&original, 1, 3).unwrap();
        assert_eq!(window.start, UNIX_EPOCH - Duration::from_millis(1));
        assert_eq!(window.end, UNIX_EPOCH);

        let last = windowed_eval_stmt(&original, 3, 4).unwrap();
        assert_eq!(last.start, UNIX_EPOCH + Duration::from_millis(1));
        assert_eq!(last.end, UNIX_EPOCH + Duration::from_millis(1));
    }

    /// A step the planners cannot narrow to `i64` milliseconds is one they refuse:
    /// a singleton span must not report a window it would evaluate with a wrapped step.
    #[test]
    fn rejects_a_step_planning_cannot_represent() {
        let mut original = stmt("x");
        original.end = original.start;
        original.interval = Duration::from_millis(i64::MAX as u64 + 1);
        assert_eq!(
            windowed_eval_stmt(&original, 0, 1).unwrap_err(),
            WindowError::Overflow
        );

        // The largest representable step still windows a singleton.
        original.interval = Duration::from_millis(i64::MAX as u64);
        let window = windowed_eval_stmt(&original, 0, 1).unwrap();
        assert_eq!(window.start, window.end);
    }

    #[test]
    fn rejects_a_lookback_planning_cannot_represent() {
        let mut original = stmt("x");
        original.lookback_delta = Duration::from_millis(i64::MAX as u64 + 1);
        assert_eq!(
            windowed_eval_stmt(&original, 0, 1).unwrap_err(),
            WindowError::Overflow
        );
    }

    /// The grid is the integer one both planners build from their own millisecond
    /// endpoints, so each of its points is the start of its own window.
    #[test]
    fn a_grid_reads_the_points_the_windows_are_cut_from() {
        let original = stmt("rate(x[5m])");
        let grid = WindowGrid::of(&original).unwrap();
        assert_eq!(grid.point_ms(grid.points()).unwrap(), 1_000 + 5 * 37_000);

        for index in 0..grid.points() {
            let window = windowed_eval_stmt(&original, index as usize, index as usize + 1)
                .expect("every point of the grid windows");
            assert_eq!(
                grid.point_ms(index).unwrap(),
                i64::try_from(millis(window.start)).unwrap()
            );
        }

        // A start below the epoch keeps its residue as the phase: `-1.5s` at a `1s` step is
        // the grid `-2s, -1s, 0s, ...`, whose phase is `500ms`.
        let pre_epoch = stmt_between(
            "x",
            UNIX_EPOCH - Duration::from_millis(1_500),
            UNIX_EPOCH + Duration::from_millis(1_500),
            Duration::from_secs(1),
        );
        assert_eq!(WindowGrid::of(&pre_epoch).unwrap().phase_ms(), 500);
    }

    #[test]
    fn input_range_rejects_zero_and_overflow_after_narrowing() {
        for range in [Duration::ZERO, Duration::from_micros(999)] {
            let original = stmt_with_range("rate(x[10m])", range);
            assert_eq!(
                max_input_range_ms(&original.expr),
                Err(WindowError::InvalidSpan)
            );
        }
        let overflow = stmt_with_range("rate(x[10m])", Duration::from_millis(i64::MAX as u64 + 1));
        assert_eq!(
            max_input_range_ms(&overflow.expr),
            Err(WindowError::Overflow)
        );

        let largest = stmt_with_range("rate(x[10m])", Duration::from_millis(i64::MAX as u64));
        assert_eq!(max_input_range_ms(&largest.expr), Ok(i64::MAX));
        let fractional = stmt_with_range("rate(x[10m])", Duration::from_micros(1_500));
        assert_eq!(max_input_range_ms(&fractional.expr), Ok(1));
    }

    /// What each windowable expression reads and how far back it has to read it.
    #[test]
    fn source_tables_follow_the_expression() {
        for (query, table, range_ms) in [
            ("x", "x", 0),
            ("((x))", "x", 0),
            ("cpu{host=\"a\"}", "cpu", 0),
            ("rate(x[5m])", "x", 300_000),
            ("rate((x[5m]))", "x", 300_000),
            ("rate(((x[5m])))", "x", 300_000),
            ("((rate((x[5m]))))", "x", 300_000),
            ("rate(cpu{host=\"a\"}[5m])", "cpu", 300_000),
            ("rate(requests_total[5m])", "requests_total", 300_000),
            ("rate(x[10m])", "x", 600_000),
            ("sum(x)", "x", 0),
            ("sum((sum(x)))", "x", 0),
            ("sum(rate(x[5m]))", "x", 300_000),
            ("sum((rate(x[5m])))", "x", 300_000),
            ("sum(((rate((x[5m])))))", "x", 300_000),
            ("sum(rate(cpu{host=\"a\"}[5m]))", "cpu", 300_000),
            ("sum(rate(x[10m]))", "x", 600_000),
            ("sum by (host) (rate(x[10m]))", "x", 600_000),
            (
                "sum by (host) (rate(requests_total[5m]))",
                "requests_total",
                300_000,
            ),
            ("sum without (host) (rate(x[5m]))", "x", 300_000),
            ("((sum by (host) ((rate(x[5m])))))", "x", 300_000),
            ("((sum((sum(rate(((cpu[5m]))))))))", "cpu", 300_000),
        ] {
            assert_eq!(
                windowed_source_tables(&stmt(query).expr),
                Ok(vec![table]),
                "{query}"
            );
            assert_eq!(
                max_input_range_ms(&stmt(query).expr),
                Ok(range_ms),
                "{query}"
            );
        }
    }

    /// Every range function over one named matrix selector windows, and the range it folds
    /// comes back with it.
    ///
    /// `quantile_over_time` is the fold that states a leading parameter.
    #[test]
    fn admits_range_functions_over_one_matrix() {
        for name in [
            "avg_over_time",
            "changes",
            "count_over_time",
            "delta",
            "deriv",
            "idelta",
            "increase",
            "irate",
            "last_over_time",
            "max_over_time",
            "min_over_time",
            "present_over_time",
            "quantile_over_time",
            "rate",
            "resets",
            "stddev_over_time",
            "stdvar_over_time",
            "sum_over_time",
        ] {
            let query = if name == "quantile_over_time" {
                format!("{name}(0.9, cpu[5m])")
            } else {
                format!("{name}(cpu[5m])")
            };
            assert!(is_windowable(&stmt(&query).expr), "{query} is windowable");
            for wrapped in [
                query.clone(),
                format!("(({query}))"),
                format!("sum({query})"),
                format!("sum by (host) ({query})"),
            ] {
                assert_eq!(
                    windowed_source_tables(&stmt(&wrapped).expr),
                    Ok(vec!["cpu"]),
                    "{wrapped}"
                );
                assert_eq!(
                    max_input_range_ms(&stmt(&wrapped).expr),
                    Ok(300_000),
                    "{wrapped}"
                );
            }
        }
    }

    /// A range function's parameter windows like any other argument: it may be a literal or
    /// an expression, and it brings its own sources and range along.
    #[test]
    fn range_function_parameters_window_like_any_argument() {
        for (query, tables, range_ms) in [
            (
                "quantile_over_time(scalar(x), cpu[5m])",
                vec!["cpu", "x"],
                300_000,
            ),
            (
                "quantile_over_time((0.9 + 0.1), cpu[5m])",
                vec!["cpu"],
                300_000,
            ),
            (
                "quantile_over_time(0.9 + 0.1, cpu[5m])",
                vec!["cpu"],
                300_000,
            ),
            ("quantile_over_time(0.9, cpu[5m])", vec!["cpu"], 300_000),
            (
                "quantile_over_time(((0.9)), (cpu[5m]))",
                vec!["cpu"],
                300_000,
            ),
            ("quantile_over_time(step(), cpu[5m])", vec!["cpu"], 300_000),
        ] {
            assert_eq!(
                windowed_source_tables(&stmt(query).expr),
                Ok(tables),
                "{query}"
            );
            assert_eq!(
                max_input_range_ms(&stmt(query).expr),
                Ok(range_ms),
                "{query}"
            );
        }

        // A parameter a window cannot evaluate still refuses the whole expression.
        for query in [
            "quantile_over_time(scalar({host=\"a\"}), cpu[5m])",
            "quantile_over_time(0.9, cpu[5m] offset 1m)",
        ] {
            assert_eq!(
                windowed_source_tables(&stmt(query).expr),
                Err(WindowError::NotEligible),
                "{query}"
            );
        }
    }

    /// A pointwise parent of one admitted expression is admitted too, and it keeps what its
    /// child admits: the table the child reads and the range it folds.
    #[test]
    fn admits_pointwise_composition_over_one_source() {
        for (query, table, range_ms) in [
            ("abs(cpu)", "cpu", 0),
            ("((abs(cpu)))", "cpu", 0),
            ("sum(cpu) * 60", "cpu", 0),
            ("60 / cpu", "cpu", 0),
            ("cpu > 0", "cpu", 0),
            ("abs(rate(m[5m]))", "m", 300_000),
            ("sum(rate(m[5m])) + 1", "m", 300_000),
            ("sum(rate(m[5m])) * 60", "m", 300_000),
            ("round(avg_over_time(m[5m]), 0.5)", "m", 300_000),
            ("round(cpu)", "cpu", 0),
            ("clamp(irate(m[5m]), 0, 1)", "m", 300_000),
            ("clamp_min(cpu, 1)", "cpu", 0),
            ("clamp_max(max_over_time(m[5m]), 1)", "m", 300_000),
            ("2 ^ rate(m[5m])", "m", 300_000),
            ("delta(m[5m]) == 0", "m", 300_000),
            ("changes(m[5m]) % 2", "m", 300_000),
            ("sum by (job) (rate(m[5m]) / 1024)", "m", 300_000),
            ("abs((sum by (job) ((irate((m[5m]))))))", "m", 300_000),
        ] {
            assert_eq!(
                windowed_source_tables(&stmt(query).expr),
                Ok(vec![table]),
                "{query}"
            );
            assert_eq!(
                max_input_range_ms(&stmt(query).expr),
                Ok(range_ms),
                "{query}"
            );
        }
    }

    /// Every call, aggregate and operator is admitted by its structure: several sources,
    /// the set operators, vector matching, unary minus, and parameters that read a source
    /// of their own.
    #[test]
    fn admits_multiple_sources_functions_and_matching() {
        for (query, tables, range_ms) in [
            ("rate(m[5m]) / rate(n[5m])", vec!["m", "n"], 300_000),
            ("rate(m[5m]) and rate(n[5m])", vec!["m", "n"], 300_000),
            ("rate(m[5m]) or rate(m[5m])", vec!["m"], 300_000),
            ("rate(m[5m]) unless rate(n[5m])", vec!["m", "n"], 300_000),
            ("rate(m[5m]) > scalar(x)", vec!["m", "x"], 300_000),
            ("rate(m[5m]) > cpu", vec!["cpu", "m"], 300_000),
            ("abs(cpu * memory)", vec!["cpu", "memory"], 0),
            ("cpu + time()", vec!["cpu"], 0),
            ("sum(rate(cpu[5m])) * step()", vec!["cpu"], 300_000),
            (
                "rate(m[5m]) > on (host) group_left (zone) rate(n[5m])",
                vec!["m", "n"],
                300_000,
            ),
            (
                "rate(m[5m]) > bool ignoring (job) rate(n[5m])",
                vec!["m", "n"],
                300_000,
            ),
            (
                "label_replace(rate(m[5m]), \"a\", \"$1\", \"b\", \"(.*)\")",
                vec!["m"],
                300_000,
            ),
            (
                "label_join(rate(m[5m]), \"a\", \",\", \"b\")",
                vec!["m"],
                300_000,
            ),
            ("topk(3, rate(m[5m]))", vec!["m"], 300_000),
            ("histogram_quantile(0.9, rate(m[5m]))", vec!["m"], 300_000),
            ("sort(rate(m[5m]))", vec!["m"], 300_000),
            ("sort_desc(rate(m[5m]))", vec!["m"], 300_000),
            ("count_values(\"a\", rate(m[5m]))", vec!["m"], 300_000),
            ("limitk(1, rate(m[5m]))", vec!["m"], 300_000),
            ("predict_linear(m[5m], 60)", vec!["m"], 300_000),
            (
                "double_exponential_smoothing(m[5m], 0.5, 0.5)",
                vec!["m"],
                300_000,
            ),
            ("abs(absent_over_time(m[5m]))", vec!["m"], 300_000),
            ("round(rate(m[5m]), scalar(x))", vec!["m", "x"], 300_000),
            ("clamp(rate(m[5m]), 0, scalar(x))", vec!["m", "x"], 300_000),
            ("-rate(m[5m])", vec!["m"], 300_000),
            ("rate(m[5m]) * rate(m[5m])", vec!["m"], 300_000),
            (
                "rate(x[5m]) / rate(memory[5m])",
                vec!["memory", "x"],
                300_000,
            ),
            ("absent_over_time(x[5m])", vec!["x"], 300_000),
            ("avg(rate(x[5m]))", vec!["x"], 300_000),
            ("min(rate(x[5m]))", vec!["x"], 300_000),
            ("max(rate(x[5m]))", vec!["x"], 300_000),
            ("count(rate(x[5m]))", vec!["x"], 300_000),
            ("quantile(0.9, rate(x[5m]))", vec!["x"], 300_000),
            ("sum(topk(5, x))", vec!["x"], 0),
            ("topk(5, x)", vec!["x"], 0),
            ("avg(cpu)", vec!["cpu"], 0),
            ("cpu + memory", vec!["cpu", "memory"], 0),
            ("sum(rate(x[5m])) + rate(x[5m])", vec!["x"], 300_000),
            (
                "sum(rate(cpu[5m]) + rate(memory[5m]))",
                vec!["cpu", "memory"],
                300_000,
            ),
            // The widest input sets the range the whole window has to read.
            ("rate(m[1m]) + rate(n[5m])", vec!["m", "n"], 300_000),
        ] {
            assert_eq!(
                windowed_source_tables(&stmt(query).expr),
                Ok(tables),
                "{query}"
            );
            assert_eq!(
                max_input_range_ms(&stmt(query).expr),
                Ok(range_ms),
                "{query}"
            );
        }
    }

    /// Everything a window fails closed on: modifiers, subqueries, dynamic metric
    /// discovery, a selector that qualifies the table it reads (`__name__` names it,
    /// `__schema__`/`__database__` move it, so the table name alone would not be the table
    /// the selector reads), the functions that read the query or an unnamed source, and an
    /// expression with no source at all.
    #[test]
    fn rejects_modifiers_dynamic_selectors_and_unsafe_functions() {
        for query in [
            "x @ 123",
            "x offset 1m",
            "rate(x[5m] @ end())",
            "rate(x[5m] offset 1m)",
            "rate((x[5m] @ end()))",
            "rate((x[5m] offset 1m))",
            "sum(x @ 123)",
            "sum(x offset 1m)",
            "sum(rate(x[5m] @ end()))",
            "sum(rate(x[5m] offset 1m))",
            "rate(x[5m:30s])",
            "irate(x[5m:30s])",
            "avg_over_time(x[5m:1m])",
            "irate(x[5m] offset 1m)",
            "avg_over_time((x[5m] @ end()))",
            "sum(irate(x[5m] offset 1m))",
            "rate(x{a=\"a\" or b=\"b\"}[5m])",
            "{host=\"a\"}",
            "{__name__=\"x\"}",
            "cpu{__schema__=\"archive\"}",
            "cpu{__database__=\"other\"}",
            "((cpu{__schema__=\"archive\"}))",
            "rate(cpu{__schema__=\"archive\"}[5m])",
            "sum(rate(cpu{__database__=\"other\"}[5m]))",
            "sum((rate(cpu{__schema__=\"archive\"}[5m])))",
            "{__schema__=\"archive\"}",
            "{__database__=\"other\"}",
            "range()",
            // `step()` is safe, but names no source.
            "step()",
            "cpu + range()",
            "info(cpu)",
            "info(cpu, {host=\"a\"})",
            "sum(info(cpu))",
            "1",
            "1 + 2",
            "pi()",
            "time()",
            "vector(1)",
        ] {
            assert_eq!(
                windowed_source_tables(&stmt(query).expr),
                Err(WindowError::NotEligible),
                "{query}"
            );
        }

        // The statement entry point refuses them too, not only the table reader.
        assert_eq!(
            windowed_eval_stmt(&stmt("sum(rate(x[5m] offset 1m))"), 0, 1).unwrap_err(),
            WindowError::NotEligible
        );
    }
}
