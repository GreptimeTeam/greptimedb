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

use std::fmt;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use datatypes::series::time::GridSpec;
use promql_parser::parser::{
    AggregateExpr, BinaryExpr, Call, EvalStmt, Expr as PromExpr, MatrixSelector, ParenExpr,
    VectorSelector, token,
};

use crate::promql::label_values::signed_millis_since_epoch;

/// A statement span that cannot be turned into an evaluation window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowError {
    /// The expression is outside the deliberately small v1 allowlist.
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

/// Whether `expr` is in the deliberately small allowlist:
/// - a named instant vector selector with no `@`, no `offset`, and no `__name__`,
///   `__schema__`, or `__database__` matcher;
/// - one of [`MATRIX_FUNCTIONS`] over a named matrix selector with no `@` and no
///   `offset`, whose only other arguments are number literals;
/// - one of [`POINTWISE_FUNCTIONS`], one of [`CLAMP_FUNCTIONS`], or a binary an admitted
///   expression is folded through with a number literal, over the same source and matrix
///   its admitted child reads;
/// - `sum(<admitted expr>)`, with or without a `by (...)`/`without (...)` grouping
///   clause.
///
/// Parentheses are transparent. Everything else fails closed: every other aggregate, the
/// set operators and binaries between two vectors, subqueries, other functions, dynamic
/// metric discovery, and any `@`/`offset` modifier.
pub fn is_windowable(expr: &PromExpr) -> bool {
    admit(expr).is_some()
}

/// The named source table of an expression admitted by the window allowlist.
///
/// Selectors name the table directly; a matrix function uses its matrix selector's
/// name, `sum` uses its child's name, and parentheses are transparent. Multi-input,
/// unnamed, and other expressions outside the allowlist fail closed, and so does a
/// selector that qualifies its table with a `__name__`, `__schema__`, or
/// `__database__` matcher: only the table name comes back, and a window tracking a
/// differently-qualified table than the selector reads would answer for the wrong
/// one.
pub fn windowed_source_table(expr: &PromExpr) -> Result<&str, WindowError> {
    admit(expr)
        .map(|admitted| admitted.source_table)
        .ok_or(WindowError::NotEligible)
}

/// The range of an admitted matrix function's selector in milliseconds, or zero for a selector.
///
/// [`WindowGrid::of`] runs this to refuse what planning refuses; the frontend's sequence-probe
/// cache also reads the value to bound the input a chunk depends on.
pub fn max_input_range_ms(expr: &PromExpr) -> Result<i64, WindowError> {
    let admitted = admit(expr).ok_or(WindowError::NotEligible)?;
    match admitted.matrix {
        Some(matrix) => range_millis(matrix.range),
        None => Ok(0),
    }
}

/// The functions a window may fold a matrix selector with, sorted: the value of each
/// at `t` is a pure function of the samples in `(t - range, t]`.
///
/// Planning keeps the range and the lookback across a window, so the samples every point
/// of a subgrid reads are the ones it reads on the whole grid. `quantile_over_time` states
/// its quantile as a leading number literal, which [`folded_matrix`] admits like any other
/// literal parameter.
const MATRIX_FUNCTIONS: &[&str] = &[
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
];

/// The pointwise functions of one vector argument, sorted: each answers a row at `t` by
/// looking at its child's row at `t` alone.
///
/// `round` also takes a precision, which [`pointwise_input`] admits as a number literal.
const POINTWISE_FUNCTIONS: &[&str] = &[
    "abs", "ceil", "deg", "exp", "floor", "ln", "log10", "log2", "rad", "round", "sgn", "sqrt",
];

/// The pointwise functions of one vector argument and literal bounds, sorted.
const CLAMP_FUNCTIONS: &[&str] = &["clamp", "clamp_max", "clamp_min"];

/// What the allowlist admits, beyond the expression being windowable at all.
struct Admitted<'a> {
    /// The named selector's source table.
    source_table: &'a str,
    /// The range of an admitted matrix function's selector, which planning narrows
    /// to milliseconds before it folds a window of them.
    matrix: Option<&'a MatrixSelector>,
}

/// The allowlist, in one place: `None` outside it.
///
/// A parent is admitted when it is a pointwise function of its admitted child at the same
/// evaluation time: it keeps the child's [`Admitted`], so a chunk of the parent reads the
/// source the child names and folds the same range.
fn admit(expr: &PromExpr) -> Option<Admitted<'_>> {
    match expr {
        PromExpr::Paren(ParenExpr { expr }) => admit(expr),
        PromExpr::VectorSelector(selector) => Some(Admitted {
            source_table: named_selector(selector)?,
            matrix: None,
        }),
        PromExpr::Call(Call { func, args }) if MATRIX_FUNCTIONS.contains(&func.name) => {
            let matrix = folded_matrix(&args.args)?;
            Some(Admitted {
                source_table: named_selector(&matrix.vs)?,
                matrix: Some(matrix),
            })
        }
        PromExpr::Call(Call { func, args })
            if POINTWISE_FUNCTIONS.contains(&func.name) || CLAMP_FUNCTIONS.contains(&func.name) =>
        {
            pointwise_input(&args.args)
        }
        PromExpr::Binary(binary) => admitted_binary(binary),
        PromExpr::Aggregate(AggregateExpr {
            op,
            expr,
            param: None,
            ..
        }) if op.id() == token::T_SUM => admit(expr),
        _ => None,
    }
}

fn unparen(mut expr: &PromExpr) -> &PromExpr {
    while let PromExpr::Paren(ParenExpr { expr: inner }) = expr {
        expr = inner;
    }
    expr
}

/// Whether `expr` is a number literal, however it is parenthesised.
fn is_number_literal(expr: &PromExpr) -> bool {
    matches!(unparen(expr), PromExpr::NumberLiteral(_))
}

/// The matrix selector a function folds: its last argument, with every argument before
/// it a number literal the function reads as a parameter.
fn folded_matrix(args: &[Box<PromExpr>]) -> Option<&MatrixSelector> {
    let (matrix, params) = args.split_last()?;
    if params.iter().any(|param| !is_number_literal(param)) {
        return None;
    }
    match unparen(matrix) {
        PromExpr::MatrixSelector(selector) => Some(selector),
        _ => None,
    }
}

/// The admitted input of a pointwise call: its vector, with every argument after it a
/// number literal the function reads as a parameter (`round(e, 0.5)`, `clamp(e, 0, 1)`).
fn pointwise_input(args: &[Box<PromExpr>]) -> Option<Admitted<'_>> {
    let (vector, params) = args.split_first()?;
    if params.iter().any(|param| !is_number_literal(param)) {
        return None;
    }
    admit(vector)
}

/// The admitted side of a binary that folds it with a literal scalar, on either side.
fn admitted_binary(binary: &BinaryExpr) -> Option<Admitted<'_>> {
    if !pointwise_binary(binary.op) {
        return None;
    }
    if is_number_literal(&binary.rhs) {
        return admit(&binary.lhs);
    }
    if is_number_literal(&binary.lhs) {
        return admit(&binary.rhs);
    }
    None
}

/// Whether `op` combines its two operands at one evaluation time.
///
/// The set operators (`and`, `or`, `unless`) decide which rows exist by matching both sides'
/// label sets, and `atan2` is outside what the allowlist is proven for.
fn pointwise_binary(op: token::TokenType) -> bool {
    matches!(
        op.id(),
        token::T_ADD
            | token::T_SUB
            | token::T_MUL
            | token::T_DIV
            | token::T_MOD
            | token::T_POW
            | token::T_EQLC
            | token::T_NEQ
            | token::T_GTR
            | token::T_LSS
            | token::T_GTE
            | token::T_LTE
    )
}

/// The table `selector` names, or `None` for `@`/`offset`, `or` matchers, or a
/// `__name__`/`__schema__`/`__database__` matcher (see [`windowed_source_table`]).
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

    /// The v1 allowlist, row by row: what each admitted expression reads and how far back
    /// it has to read it.
    #[test]
    fn source_table_follows_the_window_allowlist() {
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
                windowed_source_table(&stmt(query).expr),
                Ok(table),
                "{query}"
            );
            assert_eq!(
                max_input_range_ms(&stmt(query).expr),
                Ok(range_ms),
                "{query}"
            );
        }
    }

    /// Every [`MATRIX_FUNCTIONS`] name is admitted over one named matrix selector, and the
    /// range it folds comes back with it.
    ///
    /// `quantile_over_time` is the one fold that states a parameter, and it states it as a
    /// leading number literal.
    #[test]
    fn admits_every_matrix_function() {
        for name in MATRIX_FUNCTIONS {
            let query = if *name == "quantile_over_time" {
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
                    windowed_source_table(&stmt(&wrapped).expr),
                    Ok("cpu"),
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

    /// A fold's parameter has to be a literal: a fold that reads a scalar expression of its
    /// own is outside the allowlist, because its value would depend on more than its samples.
    #[test]
    fn matrix_functions_admit_only_literal_parameters() {
        for query in [
            "quantile_over_time(scalar(x), cpu[5m])",
            "quantile_over_time((0.9 + 0.1), cpu[5m])",
            "quantile_over_time(0.9 + 0.1, cpu[5m])",
        ] {
            assert_eq!(
                windowed_source_table(&stmt(query).expr),
                Err(WindowError::NotEligible),
                "{query}"
            );
        }

        // The only literal form is admitted, however it is parenthesised.
        for query in [
            "quantile_over_time(0.9, cpu[5m])",
            "quantile_over_time(((0.9)), (cpu[5m]))",
        ] {
            assert_eq!(
                windowed_source_table(&stmt(query).expr),
                Ok("cpu"),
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
                windowed_source_table(&stmt(query).expr),
                Ok(table),
                "{query}"
            );
            assert_eq!(
                max_input_range_ms(&stmt(query).expr),
                Ok(range_ms),
                "{query}"
            );
        }
    }

    /// What pointwise composition does not admit: a second source, the set operators, a
    /// parameter that is not a literal, and the functions the proof does not cover.
    #[test]
    fn rejects_pointwise_composition_over_two_sources() {
        for query in [
            "rate(m[5m]) / rate(n[5m])",
            "rate(m[5m]) and rate(n[5m])",
            "rate(m[5m]) or rate(m[5m])",
            "rate(m[5m]) unless rate(n[5m])",
            "rate(m[5m]) > scalar(x)",
            "rate(m[5m]) > cpu",
            "abs(cpu * memory)",
            "abs(m @ 123)",
            "label_replace(rate(m[5m]), \"a\", \"$1\", \"b\", \"(.*)\")",
            "label_join(rate(m[5m]), \"a\", \",\", \"b\")",
            "topk(3, rate(m[5m]))",
            "histogram_quantile(0.9, rate(m[5m]))",
            "sort(rate(m[5m]))",
            "sort_desc(rate(m[5m]))",
            "count_values(\"a\", rate(m[5m]))",
            "limitk(1, rate(m[5m]))",
            "predict_linear(m[5m], 60)",
            "double_exponential_smoothing(m[5m], 0.5, 0.5)",
            "abs(absent_over_time(m[5m]))",
            "round(rate(m[5m]), scalar(x))",
            "clamp(rate(m[5m]), 0, scalar(x))",
            "-rate(m[5m])",
            "rate(m[5m]) * rate(m[5m])",
        ] {
            assert_eq!(
                windowed_source_table(&stmt(query).expr),
                Err(WindowError::NotEligible),
                "{query}"
            );
        }
    }

    /// Everything the allowlist fails closed on: modifiers, other aggregates, binaries,
    /// subqueries, other functions, dynamic metric discovery, and a selector that qualifies
    /// the table it reads (`__name__` names it, `__schema__`/`__database__` move it, so the
    /// table name alone would not be the table the selector reads).
    #[test]
    fn rejects_modifiers_and_non_allowlisted_expressions() {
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
            "absent_over_time(x[5m])",
            "predict_linear(x[5m], 60)",
            "rate(x[5m]) / rate(memory[5m])",
            "avg(rate(x[5m]))",
            "min(rate(x[5m]))",
            "max(rate(x[5m]))",
            "count(rate(x[5m]))",
            "quantile(0.9, rate(x[5m]))",
            "sum(topk(5, x))",
            "topk(5, x)",
            "avg(cpu)",
            "cpu + memory",
            "sum(rate(cpu[5m]) + rate(memory[5m]))",
            "sum(rate(x[5m])) + rate(x[5m])",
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
        ] {
            assert_eq!(
                windowed_source_table(&stmt(query).expr),
                Err(WindowError::NotEligible),
                "{query}"
            );
        }

        // The statement entry point refuses them too, not only the table reader.
        assert_eq!(
            windowed_eval_stmt(&stmt("avg(rate(x[5m]))"), 0, 1).unwrap_err(),
            WindowError::NotEligible
        );
    }
}
