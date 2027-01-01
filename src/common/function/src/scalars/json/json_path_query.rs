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

mod access;
mod item;
mod parser;
mod predicate;
mod temporal;

use std::collections::HashMap;
use std::fmt::{self, Display};
use std::sync::{Arc, LazyLock};

use arrow::array::{Array, ArrayBuilder, AsArray, BinaryViewBuilder, BooleanBuilder, ListBuilder};
use arrow::compute;
use arrow_schema::{DataType, Field, FieldRef};
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, plan_err};
use datafusion_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, Signature, TypeSignature,
    Volatility, lit,
};
use datatypes::extension::json::is_json2_extension_type;
use datatypes::types::json_type::JsonProjection;
use jsonb::{OwnedJsonb, RawJsonb};
use regex::Regex;
use snafu::Snafu;

use self::temporal::{SessionZone, Temporal, TemporalMethod};
use crate::function::{Function, find_function_context};
use crate::scalars::json::json_path_exists::JsonPathExistsFunction;
use crate::scalars::json::json_path_match::JsonPathMatchFunction;
use crate::scalars::json::json_path_query::item::{Method, Operator};
use crate::scalars::json::{JSON_PATH_QUERY, JSON_PATH_QUERY_TZ};
use crate::scalars::udf::create_udf;

/// Consumes an ordered SQL/JSON item sequence without converting items to SQL scalars.
#[derive(Debug, Clone, Copy)]
pub(crate) enum JsonPathQuery {
    Array,
    First,
}

impl Display for JsonPathQuery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.name().to_ascii_uppercase())
    }
}

impl Function for JsonPathQuery {
    fn name(&self) -> &str {
        match self {
            Self::Array => "json_path_query_array",
            Self::First => "json_path_query_first",
        }
    }

    fn signature(&self) -> &Signature {
        &QUERY_SIGNATURE
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        validate_types(self.name(), types)?;
        Ok(DataType::BinaryView)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs<'_>) -> Result<FieldRef> {
        path_field(self.name(), args, DataType::BinaryView)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        self.invoke(self.name(), args, None)
    }
}

impl JsonPathQuery {
    fn invoke(
        &self,
        name: &str,
        args: ScalarFunctionArgs,
        session: Option<SessionZone>,
    ) -> Result<ColumnarValue> {
        let output = BinaryViewBuilder::with_capacity(args.number_rows);
        map_paths(name, args, session, output, |path, root, vars, silent| {
            path.query(root, vars, *self, silent)
        })
    }
}

// JSON2 is still an unresolved Struct when DataFusion checks the signature.
static QUERY_SIGNATURE: LazyLock<Signature> = LazyLock::new(|| {
    Signature::one_of(
        vec![
            TypeSignature::Any(2),
            TypeSignature::Any(3),
            TypeSignature::Any(4),
        ],
        Volatility::Immutable,
    )
});

/// Produces one Arrow list per input row for the planner's non-outer UNNEST.
/// Each child is a complete binary JSON item, including arrays and JSON nulls.
#[derive(Debug)]
pub(crate) struct JsonPathRows;

impl Display for JsonPathRows {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("JSON_PATH_QUERY")
    }
}

impl Function for JsonPathRows {
    fn name(&self) -> &str {
        JSON_PATH_QUERY
    }

    fn signature(&self) -> &Signature {
        &QUERY_SIGNATURE
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        validate_types(self.name(), types)?;
        Ok(DataType::new_list(DataType::BinaryView, true))
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs<'_>) -> Result<FieldRef> {
        path_field(
            self.name(),
            args,
            DataType::new_list(DataType::BinaryView, true),
        )
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        Self::invoke(self.name(), args, None)
    }
}

impl JsonPathRows {
    fn invoke(
        name: &str,
        args: ScalarFunctionArgs,
        session: Option<SessionZone>,
    ) -> Result<ColumnarValue> {
        let output = ListBuilder::with_capacity(BinaryViewBuilder::new(), args.number_rows);
        map_paths(name, args, session, output, |path, root, vars, silent| {
            let items = path.items(root, vars, silent)?;
            Ok(Some(items.into_iter().map(Some)))
        })
    }
}

/// Session-aware SQL/JSON functions are stable, not immutable. Unlike the
/// legacy Boolean overloads, even two arguments select SQL/JSON semantics.
#[derive(Debug, Clone, Copy)]
pub(super) enum TzFunction {
    Query(JsonPathQuery),
    Rows,
    Check(JsonPathCheck),
}

impl Display for TzFunction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.name().to_ascii_uppercase())
    }
}

impl Function for TzFunction {
    fn name(&self) -> &str {
        match self {
            Self::Query(JsonPathQuery::Array) => "json_path_query_array_tz",
            Self::Query(JsonPathQuery::First) => "json_path_query_first_tz",
            Self::Rows => JSON_PATH_QUERY_TZ,
            Self::Check(JsonPathCheck::Exists) => "json_path_exists_tz",
            Self::Check(JsonPathCheck::Match) => "json_path_match_tz",
        }
    }

    fn signature(&self) -> &Signature {
        static SIGNATURE: LazyLock<Signature> = LazyLock::new(|| Signature {
            volatility: Volatility::Stable,
            ..QUERY_SIGNATURE.clone()
        });
        &SIGNATURE
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        validate_types(self.name(), types)?;
        Ok(self.output_type())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs<'_>) -> Result<FieldRef> {
        path_field(self.name(), args, self.output_type())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let session = Some(SessionZone::new(
            find_function_context(&args)?.query_ctx.timezone(),
        ));
        match self {
            Self::Query(query) => query.invoke(self.name(), args, session),
            Self::Rows => JsonPathRows::invoke(self.name(), args, session),
            Self::Check(check) => check.invoke_with_session(self.name(), args, session),
        }
    }
}

impl TzFunction {
    fn output_type(self) -> DataType {
        match self {
            Self::Query(_) => DataType::BinaryView,
            Self::Rows => DataType::new_list(DataType::BinaryView, true),
            Self::Check(_) => DataType::Boolean,
        }
    }
}

/// Passing variables opts in to SQL/JSON. The two-argument calls still
/// use their original JSONB parser, coercions and error policies.
#[derive(Debug, Clone, Copy)]
pub enum JsonPathCheck {
    Exists,
    Match,
}

static EMPTY_VARIABLES: LazyLock<ScalarValue> =
    LazyLock::new(|| ScalarValue::Binary(Some(jsonb::Value::Object(Default::default()).to_vec())));

impl JsonPathCheck {
    /// Possible SQL/JSON operands before scan concretization. The return-field
    /// check also verifies that struct arguments have JSON2 metadata.
    pub fn accepts_document(t: &DataType) -> bool {
        matches!(
            t,
            DataType::Binary
                | DataType::LargeBinary
                | DataType::BinaryView
                | DataType::Struct(_)
                | DataType::Null
        )
    }

    /// PostgreSQL's `@?` and `@@` supply no variables and always use silent
    /// evaluation. Emit the registered four-argument calls, not the legacy
    /// two-argument JSONB overloads, so remote plans use the same semantics.
    pub fn operator(self, doc: Expr, path: Expr) -> Expr {
        static EXISTS: LazyLock<ScalarUDF> =
            LazyLock::new(|| create_udf(Arc::new(JsonPathExistsFunction::default())));
        static MATCH: LazyLock<ScalarUDF> =
            LazyLock::new(|| create_udf(Arc::new(JsonPathMatchFunction::default())));
        let check = match self {
            Self::Exists => &*EXISTS,
            Self::Match => &*MATCH,
        };
        check.call(vec![doc, path, lit(EMPTY_VARIABLES.clone()), lit(true)])
    }

    /// Preserves all legacy signatures, including their coercion order.
    pub(crate) fn signature(legacy: Signature) -> Signature {
        let mut types = match legacy.type_signature {
            TypeSignature::OneOf(types) => types,
            other => vec![other],
        };
        types.extend([TypeSignature::Any(3), TypeSignature::Any(4)]);
        Signature::one_of(types, legacy.volatility)
    }

    /// Only the SQL/JSON overloads need to validate unresolved JSON2 fields.
    pub(crate) fn return_field(name: &str, args: ReturnFieldArgs<'_>) -> Result<FieldRef> {
        if args.arg_fields.len() == 2 {
            Ok(Arc::new(Field::new(name, DataType::Boolean, true)))
        } else {
            path_field(name, args, DataType::Boolean)
        }
    }

    /// Applies the Boolean consumer to each SQL/JSON sequence in the batch.
    pub(crate) fn invoke(self, name: &str, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        self.invoke_with_session(name, args, None)
    }

    fn invoke_with_session(
        self,
        name: &str,
        args: ScalarFunctionArgs,
        session: Option<SessionZone>,
    ) -> Result<ColumnarValue> {
        let output = BooleanBuilder::with_capacity(args.number_rows);
        map_paths(name, args, session, output, |path, root, vars, silent| {
            self.check(path, root, vars, silent)
        })
    }

    fn check(
        self,
        path: &QueryPath,
        root: RawJsonb<'_>,
        vars: Option<RawJsonb<'_>>,
        silent: bool,
    ) -> EvalResult<Option<bool>> {
        let (mut eval, scope) = path.context(root, vars, silent)?;
        if matches!(self, Self::Exists) {
            return match eval.exists(&path.expression, scope) {
                Err(e) if silent && e.suppressible() => Ok(None),
                result => result.map(Some),
            };
        }
        // A predicate always emits exactly one Boolean or JSON null. Use its
        // truth value directly instead of encoding and decoding a JSON item.
        if let Expression::Predicate(predicate) = &path.expression {
            return eval.test(predicate, scope);
        }
        let items = eval.results(&path.expression, scope)?;
        if let [item] = items.as_slice() {
            let raw = item.as_raw();
            if raw.is_null()? {
                return Ok(None);
            }
            if let Some(value) = raw.as_bool()? {
                return Ok(Some(value));
            }
        }
        if silent {
            Ok(None)
        } else {
            Err(PathError::ExpectedBoolean)
        }
    }
}

fn validate_types(name: &str, types: &[DataType]) -> Result<()> {
    if let [doc, path, optional @ ..] = types
        && JsonPathCheck::accepts_document(doc)
        && (path.is_string() || *path == DataType::Null)
        && optional.len() <= 2
        && optional.first().is_none_or(JsonPathCheck::accepts_document)
        && optional
            .get(1)
            .is_none_or(|t| matches!(t, DataType::Boolean | DataType::Null))
    {
        Ok(())
    } else {
        plan_err!(
            "{name} expects a JSON value, a string path, an optional JSON variables object and an optional Boolean silent flag"
        )
    }
}

fn path_field(name: &str, args: ReturnFieldArgs<'_>, output: DataType) -> Result<FieldRef> {
    if args.arg_fields.iter().any(|field| {
        matches!(field.data_type(), DataType::Struct(_)) && !is_json2_extension_type(field)
    }) {
        return plan_err!("{name} expects JSON2, not a plain struct");
    }
    let types = args
        .arg_fields
        .iter()
        .map(|field| field.data_type().clone())
        .collect::<Vec<_>>();
    validate_types(name, &types)?;
    Ok(Arc::new(Field::new(name, output, true)))
}

fn map_paths<T>(
    name: &str,
    args: ScalarFunctionArgs,
    session: Option<SessionZone>,
    mut output: impl ArrayBuilder + Extend<Option<T>>,
    consume: impl Fn(&QueryPath, RawJsonb<'_>, Option<RawJsonb<'_>>, bool) -> EvalResult<Option<T>>,
) -> Result<ColumnarValue> {
    let arrays = ColumnarValue::values_to_arrays(&args.args)?;
    let (docs, paths, vars, silent) = match arrays.as_slice() {
        [docs, paths] => (docs, paths, None, None),
        [docs, paths, vars] => (docs, paths, Some(vars), None),
        [docs, paths, vars, silent] => (
            docs,
            paths,
            Some(vars),
            Some(compute::cast(silent, &DataType::Boolean)?),
        ),
        _ => return datafusion_common::exec_err!("{name} expects two to four arguments"),
    };
    // Both whole and member-projected JSON2 documents arrive as binary JSON.
    let docs = compute::cast(docs, &DataType::BinaryView)?;
    let paths = compute::cast(paths, &DataType::Utf8View)?;
    let vars = vars
        .map(|v| compute::cast(v, &DataType::BinaryView))
        .transpose()?;
    let mut cached = None;
    let values = docs
        .as_binary_view()
        .iter()
        .zip(paths.as_string_view().iter())
        .enumerate()
        .map(|(row, (doc, path))| {
            let (Some(doc), Some(path)) = (doc, path) else {
                return Ok(None);
            };
            let parameters = match &vars {
                Some(array) if array.is_null(row) => return Ok(None),
                Some(array) => Some(RawJsonb::new(array.as_binary_view().value(row))),
                None => None,
            };
            let silent = match &silent {
                Some(array) if array.is_null(row) => return Ok(None),
                Some(array) => array.as_boolean().value(row),
                None => false,
            };
            // Reuse a literal path across the batch without retaining arbitrary path columns.
            let compiled = match &cached {
                Some((previous, compiled)) if *previous == path => compiled,
                _ => {
                    let mut compiled = QueryPath::parse(path)?;
                    compiled.session = session.clone();
                    &cached.insert((path, compiled)).1
                }
            };
            consume(compiled, RawJsonb::new(doc), parameters, silent)
                .map_err(|e| exec_datafusion_err!("Failed to evaluate JSONPath {path:?}: {e}"))
        });
    for value in values {
        output.extend([value?]);
    }
    Ok(ColumnarValue::Array(output.finish()))
}

/// Root projection needed by a literal SQL/JSON path. Legacy Boolean
/// calls use a different grammar. Leave validation errors to normal execution.
pub fn projected_json_path_members(
    function: &str,
    arity: usize,
    path: &str,
) -> Option<JsonProjection> {
    match function {
        JSON_PATH_QUERY
        | JSON_PATH_QUERY_TZ
        | "json_path_query_first"
        | "json_path_query_array"
        | "json_path_query_first_tz"
        | "json_path_query_array_tz"
        | "json_path_exists_tz"
        | "json_path_match_tz" => (),
        "json_path_exists" | "json_path_match" if arity >= 3 => (),
        _ => return None,
    }
    QueryPath::projected_members(
        path,
        matches!(function, "json_path_exists" | "json_path_exists_tz"),
    )
}

/// A necessary condition for a direct `@@` filter to be true, **only** if the
/// file stores `path` as one scalar of exactly `value.data_type()`. This is
/// not an equivalent scalar expression: a missing member and JSON null may
/// produce different truth values. Keep the original predicate as a residual.
pub struct JsonPathFilter {
    pub column: String,
    pub path: Vec<String>,
    pub op: datafusion_expr::Operator,
    pub value: ScalarValue,
}

impl JsonPathFilter {
    /// Cheap check for direct operator calls before setting up leaf bindings.
    pub fn is_candidate(expr: &Expr) -> bool {
        Self::inputs(expr).is_some()
    }

    // Check the operator's exact signature. Do not skip validation of
    // user-supplied variables or per-row flags.
    fn inputs(expr: &Expr) -> Option<(&str, &str)> {
        let Expr::ScalarFunction(function) = expr else {
            return None;
        };
        let [Expr::Column(column), path, vars, silent] = function.args.as_slice() else {
            return None;
        };
        if function.func.name() != "json_path_match"
            || silent.as_literal()? != &ScalarValue::Boolean(Some(true))
            || vars.as_literal()? != &*EMPTY_VARIABLES
        {
            return None;
        }
        Some((&column.name, path.as_literal()?.try_as_str()??))
    }

    /// Extract a scalar comparison using the evaluator's AST, not a second grammar.
    pub fn from_expr(expr: &Expr) -> Option<Self> {
        use datafusion_expr::Operator as Op;

        let (column, path) = Self::inputs(expr)?;
        let parsed = QueryPath::parse(path).ok()?;
        let Expression::Predicate(predicate) = parsed.expression else {
            return None;
        };
        let Predicate::Compare(
            Expression::Path(Source::Root, steps),
            op,
            Expression::Literal(value),
        ) = *predicate
        else {
            return None;
        };
        let path = steps
            .into_iter()
            .map(|step| match step {
                Accessor::Member(key) => key,
                _ => None,
            })
            .collect::<Option<Vec<_>>>()?;
        if path.is_empty() {
            return None;
        }
        let raw = value.as_raw();
        let value = if let Some(n) = raw.as_i64().ok()? {
            ScalarValue::Int64(Some(n))
        } else if let Some(s) = raw.as_str().ok()? {
            ScalarValue::Utf8View(Some(s.into_owned()))
        } else {
            ScalarValue::Boolean(Some(raw.as_bool().ok()??))
        };
        // JSON null != a non-null literal is true, even though a null Arrow
        // leaf cannot pass an SQL comparison. Never bind inequality.
        let op = match op {
            Comparison::Eq => Op::Eq,
            _ if !matches!(value, ScalarValue::Int64(_)) => return None,
            Comparison::Lt => Op::Lt,
            Comparison::Le => Op::LtEq,
            Comparison::Gt => Op::Gt,
            Comparison::Ge => Op::GtEq,
            _ => return None,
        };
        Some(Self {
            column: column.to_string(),
            path,
            op,
            value,
        })
    }
}

struct QueryPath {
    needs_identity: bool,
    needs_temporal: bool,
    session: Option<SessionZone>,
    strict: bool,
    expression: Expression,
}

enum Source {
    Root,
    Current,
    Variable(String),
    Computed(Box<Expression>),
}

enum Expression {
    Path(Source, Vec<Accessor>),
    Literal(OwnedJsonb),
    Last,
    Unary {
        negative: bool,
        operand: Box<Expression>,
    },
    // Keep left-associative chains flat, including when evaluating and dropping them.
    Arithmetic(Box<Expression>, Vec<(Operator, Expression)>),
    Predicate(Box<Predicate>),
}

/// `None` denotes the wildcard of the corresponding accessor (`.*` or `[*]`).
enum Accessor {
    Member(Option<String>),
    Array(Option<Vec<Subscript>>),
    Descendants(Levels),
    Method(Method),
    Temporal(TemporalMethod),
    Filter(Predicate),
}

impl Accessor {
    fn includes_self(&self) -> bool {
        matches!(self, Self::Descendants(Levels::Range(range)) if range.contains(&0))
    }

    fn unwraps_array(&self) -> bool {
        match self {
            Self::Method(Method::Type | Method::Size) => false,
            Self::Method(_) | Self::Temporal(_) | Self::Member(_) | Self::Filter(_) => true,
            Self::Array(_) | Self::Descendants(_) => false,
        }
    }
}

struct Subscript {
    start: Index,
    end: Option<Index>,
}

enum Index {
    Position(i32),
    Computed(Expression),
}

enum Levels {
    Range(std::ops::RangeInclusive<usize>),
    Leaves,
}

enum Predicate {
    And(Vec<Predicate>),
    Or(Vec<Predicate>),
    Not(Box<Predicate>),
    IsUnknown(Box<Predicate>),
    Exists(Expression),
    Compare(Expression, Comparison, Expression),
    Regex(Expression, Regex),
}

#[derive(Clone, Copy)]
enum Comparison {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    StartsWith,
}

#[derive(Debug, Snafu)]
enum PathError {
    #[snafu(display("{reason}"))]
    Structural { reason: String },
    #[snafu(display("{reason}"))]
    Item { reason: &'static str },
    #[snafu(display("{reason}"))]
    Parameters { reason: String },
    #[snafu(display("conversion requires a session time zone; use a json_path_*_tz function"))]
    TimezoneRequired,
    #[snafu(display("expected a single Boolean result"))]
    ExpectedBoolean,
    #[snafu(display("JSONPath evaluation limit exceeded"))]
    Limit,
    #[snafu(context(false), display("{source}"))]
    Json { source: jsonb::Error },
}

impl PathError {
    fn suppressible(&self) -> bool {
        matches!(self, Self::Structural { .. } | Self::Item { .. })
    }
}

type EvalResult<T> = Result<T, PathError>;

/// Lexical state inherited by filters and subscript expressions. It must not
/// escape into another operand of the same predicate.
#[derive(Clone, Copy)]
struct Scope<'a> {
    current: RawJsonb<'a>,
    current_id: u64,
    current_time: Option<Temporal>,
    last: Option<i64>,
    descended: bool,
    /// The caller handles evaluation errors (a predicate or a silent query).
    suppress_errors: bool,
}

struct Evaluation<'a> {
    strict: bool,
    root: RawJsonb<'a>,
    vars: Option<RawJsonb<'a>>,
    remaining: usize,
    identities: Option<Box<ObjectIds>>,
    needs_temporal: bool,
    session: Option<&'a SessionZone>,
}

// Binary accessors return owned copies. Neither their addresses nor their
// contents identify the source object. Intern each navigation edge per row,
// sharing the same namespace between all operands and filter candidates.
#[derive(Hash, Eq, PartialEq)]
enum Edge {
    Variable(String),
    Member(u64, String),
    Index(u64, usize),
}

#[derive(Default)]
struct ObjectIds {
    next: u64,
    locations: HashMap<Edge, u64>,
}

impl ObjectIds {
    fn child(&mut self, edge: Edge) -> u64 {
        *self.locations.entry(edge).or_insert_with(|| {
            self.next += 1;
            self.next
        })
    }

    fn generated(&mut self) -> u64 {
        self.next += 1;
        self.next
    }
}

/// Metadata preserved by filters, recursive descent and lax singleton wrapping.
/// Only paths containing keyvalue() allocate child IDs. A temporal scalar carries
/// its type alongside the ISO string, never inside stored JSON.
#[derive(Default)]
struct Lineage {
    parent: u64,
    children: Vec<u64>,
    temporal: Option<Temporal>,
}

impl QueryPath {
    fn context<'a>(
        &'a self,
        root: RawJsonb<'a>,
        vars: Option<RawJsonb<'a>>,
        silent: bool,
    ) -> EvalResult<(Evaluation<'a>, Scope<'a>)> {
        if let Some(vars) = vars
            && !vars.is_object()?
        {
            return ParametersSnafu {
                reason: "variables must be a JSON object",
            }
            .fail();
        }
        let evaluation = Evaluation {
            strict: self.strict,
            root,
            vars,
            remaining: 1 << 20,
            identities: self.needs_identity.then(Box::default),
            needs_temporal: self.needs_temporal,
            session: self.session.as_ref(),
        };
        let scope = Scope {
            current: root,
            current_id: 0,
            current_time: None,
            last: None,
            descended: false,
            suppress_errors: silent,
        };
        Ok((evaluation, scope))
    }

    fn items(
        &self,
        root: RawJsonb<'_>,
        vars: Option<RawJsonb<'_>>,
        silent: bool,
    ) -> EvalResult<Vec<OwnedJsonb>> {
        let (mut eval, scope) = self.context(root, vars, silent)?;
        eval.results(&self.expression, scope)
    }

    fn query(
        &self,
        root: RawJsonb<'_>,
        vars: Option<RawJsonb<'_>>,
        result: JsonPathQuery,
        silent: bool,
    ) -> EvalResult<Option<OwnedJsonb>> {
        let (mut eval, scope) = self.context(root, vars, silent)?;
        if matches!(result, JsonPathQuery::First)
            && let Expression::Path(Source::Root, steps) = &self.expression
            && let Some(first) = eval.first_branch(steps)?
        {
            return Ok(Some(first));
        }
        let items = eval.results(&self.expression, scope)?;
        match result {
            JsonPathQuery::First => Ok(items.into_iter().next()),
            JsonPathQuery::Array => Ok(Some(OwnedJsonb::build_array(
                items.iter().map(OwnedJsonb::as_raw),
            )?)),
        }
    }
}

impl Evaluation<'_> {
    // A single row can multiply work through nested filters, sequence comparisons,
    // duplicate subscripts or recursive descent. All subexpressions share this budget.
    fn charge(&mut self, units: usize) -> EvalResult<()> {
        self.remaining = self.remaining.checked_sub(units).ok_or(PathError::Limit)?;
        Ok(())
    }

    /// Bound bulk identity allocations before expanding a wildcard or range.
    fn track_children(&mut self, count: usize) -> EvalResult<Option<&mut ObjectIds>> {
        if self.identities.is_some() {
            self.charge(count)?;
        }
        Ok(self.identities.as_deref_mut())
    }

    /// Follow just the leftmost branch of a simple lax path. A miss (including
    /// implicit array unwrapping) needs the general evaluator to find later
    /// matches. Never skip a step that can raise a deferred evaluation error.
    fn first_branch(&mut self, steps: &[Accessor]) -> EvalResult<Option<OwnedJsonb>> {
        if self.strict || steps.is_empty() {
            return Ok(None);
        }
        let mut value: Option<OwnedJsonb> = None;
        let mut cost = 1 + self.root.len() / 64;
        for step in steps {
            let item = value.as_ref().map(OwnedJsonb::as_raw).unwrap_or(self.root);
            cost += 1;
            if cost > self.remaining {
                return Err(PathError::Limit);
            }
            value = match step {
                Accessor::Member(Some(key)) => item.get_by_name(key, false)?,
                Accessor::Array(None) => item.get_by_index(0)?,
                Accessor::Array(Some(indices)) => {
                    let [
                        Subscript {
                            start: Index::Position(i),
                            end: None,
                        },
                    ] = indices.as_slice()
                    else {
                        return Ok(None);
                    };
                    if *i < 0 {
                        return Ok(None);
                    }
                    cost += 1;
                    item.get_by_index(*i as usize)?
                }
                _ => return Ok(None),
            };
            if value.is_none() {
                return Ok(None);
            }
        }
        self.charge(cost)?;
        Ok(value)
    }

    /// Only completed top-level items survive a suppressed error. Operands and
    /// predicates still evaluate atomically, never against a truncated input.
    fn results(&mut self, expr: &Expression, scope: Scope<'_>) -> EvalResult<Vec<OwnedJsonb>> {
        if !scope.suppress_errors {
            return self.evaluate(expr, scope);
        }
        let mut items = Vec::new();
        let result = self.visit(expr, scope, &mut |item, _| {
            items.push(item);
            false
        });
        match result {
            Err(e) if !e.suppressible() => Err(e),
            _ => Ok(items),
        }
    }

    fn evaluate(&mut self, expr: &Expression, scope: Scope<'_>) -> EvalResult<Vec<OwnedJsonb>> {
        match expr {
            Expression::Literal(value) => {
                self.charge(1 + value.len() / 64)?;
                Ok(vec![value.clone()])
            }
            Expression::Predicate(predicate) => {
                Ok(vec![jsonb::to_owned_jsonb(&self.test(predicate, scope)?)?])
            }
            Expression::Last => {
                let last = scope.last.ok_or_else(|| PathError::Structural {
                    reason: "last requires an array subscript".into(),
                })?;
                Ok(vec![jsonb::to_owned_jsonb(&last)?])
            }
            Expression::Unary { negative, operand } => self.unary(*negative, operand, scope),
            Expression::Arithmetic(first, rest) => self.arithmetic(first, rest, scope),
            // The visitor carries object identity across branches. It also
            // handles level-zero recovery in recursive predicate operands.
            Expression::Path(_, steps)
                if self.identities.is_some()
                    || self.needs_temporal
                    || (scope.suppress_errors && steps.iter().any(Accessor::includes_self)) =>
            {
                let mut items = Vec::new();
                self.visit(expr, scope, &mut |item, _| {
                    items.push(item);
                    false
                })?;
                Ok(items)
            }
            Expression::Path(source, steps) => match source {
                Source::Computed(expr) => {
                    let mut result = Vec::new();
                    for value in self.evaluate(expr, scope)? {
                        result.extend(self.walk(value.as_raw(), steps, scope)?);
                    }
                    Ok(result)
                }
                Source::Root => self.walk(self.root, steps, scope),
                Source::Current => self.walk(scope.current, steps, scope),
                Source::Variable(name) => {
                    let value = self.variable(name)?;
                    self.walk(value.as_raw(), steps, scope)
                }
            },
        }
    }

    fn variable(&self, name: &str) -> EvalResult<OwnedJsonb> {
        self.vars
            .map(|vars| vars.get_by_name(name, false))
            .transpose()?
            .flatten()
            .ok_or_else(|| PathError::Parameters {
                reason: format!("undefined JSONPath variable {name:?}"),
            })
    }

    fn walk(
        &mut self,
        root: RawJsonb<'_>,
        steps: &[Accessor],
        mut scope: Scope<'_>,
    ) -> EvalResult<Vec<OwnedJsonb>> {
        let mut items = Vec::new();
        self.charge(1 + root.len() / 64)?;
        if let Some((first, rest)) = steps.split_first() {
            self.apply(first, root, scope, &mut items)?;
            // PostgreSQL suppresses structural mismatches following .** even in
            // strict mode, but does not turn on lax array wrapping or unwrapping.
            scope.descended |= matches!(first, Accessor::Descendants(_));
            // Even query_first must check later items for structural errors in strict mode.
            let mut next = Vec::new();
            for step in rest {
                // A named member commonly yields one result per input object.
                if matches!(step, Accessor::Member(Some(_))) {
                    next.reserve(items.len());
                }
                for item in items.drain(..) {
                    self.apply(step, item.as_raw(), scope, &mut next)?;
                }
                scope.descended |= matches!(step, Accessor::Descendants(_));
                std::mem::swap(&mut items, &mut next);
            }
        } else {
            root.jsonb_item_type()?;
            items.push(root.to_owned());
        }
        Ok(items)
    }

    fn apply(
        &mut self,
        step: &Accessor,
        item: RawJsonb<'_>,
        scope: Scope<'_>,
        out: &mut Vec<OwnedJsonb>,
    ) -> EvalResult<()> {
        if !self.strict
            && step.unwraps_array()
            && let Some(values) = item.array_values()?
        {
            for value in values {
                self.apply_one(step, value.as_raw(), scope, out, &mut Lineage::default())?;
            }
            Ok(())
        } else {
            self.apply_one(step, item, scope, out, &mut Lineage::default())
        }
    }

    fn apply_one(
        &mut self,
        step: &Accessor,
        item: RawJsonb<'_>,
        scope: Scope<'_>,
        out: &mut Vec<OwnedJsonb>,
        lineage: &mut Lineage,
    ) -> EvalResult<()> {
        self.charge(1)?;
        match step {
            Accessor::Filter(condition) => {
                if self.test(
                    condition,
                    Scope {
                        current: item,
                        current_id: lineage.parent,
                        current_time: lineage.temporal,
                        ..scope
                    },
                )? == Some(true)
                {
                    out.push(item.to_owned());
                }
                Ok(())
            }
            Accessor::Member(name) => self.member(
                name.as_deref(),
                item,
                self.strict && !scope.descended,
                out,
                lineage,
            ),
            Accessor::Temporal(method) => {
                self.charge(1 + item.len() / 64 + method.cost())?;
                let value = method.convert(item, lineage.temporal, self.session)?;
                lineage.temporal = Some(value);
                out.push(jsonb::to_owned_jsonb(&value.to_string())?);
                Ok(())
            }
            Accessor::Method(Method::KeyValue) => self.key_value(item, out, lineage),
            Accessor::Method(method) => match (method, lineage.temporal.take()) {
                (Method::Type, Some(value)) => {
                    out.push(jsonb::to_owned_jsonb(&value.type_name())?);
                    Ok(())
                }
                (Method::String, Some(_)) => {
                    out.push(item.to_owned());
                    Ok(())
                }
                (_, Some(_)) if !matches!(method, Method::Size) => Err(PathError::Item {
                    reason: "cannot convert a temporal scalar to a number or Boolean",
                }),
                _ => self.method(*method, item, scope, out),
            },
            Accessor::Array(indices) => self.array(indices.as_deref(), item, scope, out, lineage),
            Accessor::Descendants(levels) => self.descendants(levels, item, out, lineage),
        }
    }

    fn member(
        &mut self,
        name: Option<&str>,
        item: RawJsonb<'_>,
        strict: bool,
        out: &mut Vec<OwnedJsonb>,
        lineage: &mut Lineage,
    ) -> EvalResult<()> {
        // Both jsonb accessors already return None for a non-object. Only
        // strict mode needs to distinguish that from a missing member.
        if strict && !item.is_object()? {
            return StructuralSnafu {
                reason: "expected an object",
            }
            .fail();
        }
        if let Some(name) = name {
            if let Some(value) = item.get_by_name(name, false)? {
                if let Some(ids) = &mut self.identities {
                    lineage
                        .children
                        .push(ids.child(Edge::Member(lineage.parent, name.to_owned())));
                }
                out.push(value);
            } else if strict {
                return StructuralSnafu {
                    reason: format!("object has no member {name:?}"),
                }
                .fail();
            }
        } else if let Some(entries) = item.object_each()? {
            let mut tracking = self.track_children(entries.len())?;
            for (name, value) in entries {
                if let Some(ids) = &mut tracking {
                    lineage
                        .children
                        .push(ids.child(Edge::Member(lineage.parent, name)));
                }
                out.push(value);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{BinaryArray, StringArray};
    use datatypes::extension::json::Json2ExtensionType;

    use super::*;

    fn query(doc: &str, path: &str, kind: JsonPathQuery) -> Option<String> {
        let root = doc.parse::<OwnedJsonb>().unwrap();
        QueryPath::parse(path)
            .unwrap()
            .query(root.as_raw(), None, kind, false)
            .unwrap()
            .map(|v| v.to_string())
    }

    #[test]
    fn test_json_path_filter() {
        use datafusion_expr::{Operator as Op, col};

        let filter = |path: &str| JsonPathCheck::Match.operator(col("j"), lit(path));
        for (path, op, value) in [
            (
                r#"strict $."a.b".c == "x""#,
                Op::Eq,
                ScalarValue::Utf8View(Some("x".into())),
            ),
            (
                r#"$."a.b".c == false"#,
                Op::Eq,
                ScalarValue::Boolean(Some(false)),
            ),
            (
                r#"lax $."a.b".c >= 9007199254740993"#,
                Op::GtEq,
                ScalarValue::Int64(Some(9007199254740993)),
            ),
        ] {
            let candidate = JsonPathFilter::from_expr(&filter(path)).unwrap();
            assert_eq!(candidate.column, "j");
            assert_eq!(candidate.path, ["a.b", "c"]);
            assert_eq!(candidate.op, op);
            assert_eq!(candidate.value, value);
        }
        for path in [
            "$[",
            "$ == 1",
            "$.x",
            "$.x == null",
            "$.x != 1",
            "$.x == 1.5",
            "$.x == $n",
            "$.x == $.y",
            "$.x[*] == 1",
            "$.x.number() == 1",
            "$.x == 1 || $.y == 2",
            "($.x == 1) is unknown",
            "$.x > true",
            "$.x == 9223372036854775808",
        ] {
            assert!(JsonPathFilter::from_expr(&filter(path)).is_none(), "{path}");
        }
        let expr = filter("$.x == 1");
        assert!(JsonPathFilter::from_expr(&expr.clone().is_false()).is_none());
        let Expr::ScalarFunction(mut func) = expr else {
            unreachable!()
        };
        for (i, arg) in [
            (1, col("p")),
            (2, col("v")),
            (2, lit(vec![1_u8])),
            (3, lit(false)),
            (3, col("quiet")),
        ] {
            let mut changed = func.clone();
            changed.args[i] = arg;
            assert!(JsonPathFilter::from_expr(&Expr::ScalarFunction(changed)).is_none());
        }
        func.args.truncate(2);
        assert!(JsonPathFilter::from_expr(&Expr::ScalarFunction(func)).is_none());
    }

    #[test]
    fn test_query_array() {
        for (doc, path, expected) in [
            ("[1,2]", "$", "[[1,2]]"),
            ("null", "$", "[null]"),
            (r#"{"a.b":[1,2,2]}"#, r#"$."a.b"[*]"#, "[1,2,2]"),
            (r#"{"x":{"a":1},"y":{"a":2}}"#, "strict $.*.a", "[1,2]"),
            (
                r#"[{"a":1},{},{"a":null},[{"a":2}]]"#,
                "lax $.a",
                "[1,null]",
            ),
            (r#"{"x":42}"#, "$.x[0]", "[42]"),
            ("42", "$[*]", "[42]"),
            ("42", "$[1]", "[]"),
            ("[10,20,30]", "strict $[last - 1 to last]", "[20,30]"),
            ("[10,20,30]", "$[-1 to last + 1]", "[10,20,30]"),
            ("[1]", "$[0 to last - 2]", "[]"),
            ("[1]", "$[last + 2147483647]", "[]"),
            ("[]", "$[0 to last]", "[]"),
            ("[]", "strict $[*]", "[]"),
            ("[1]", "STRICT$[0]", "[1]"),
        ] {
            assert_eq!(
                query(doc, path, JsonPathQuery::Array).as_deref(),
                Some(expected),
                "{doc} {path}"
            );
        }
    }

    #[test]
    fn test_query_first() {
        assert_eq!(
            query("[null,2]", "$[*]", JsonPathQuery::First).as_deref(),
            Some("null")
        );
        assert_eq!(query("[]", "$[*]", JsonPathQuery::First), None);
        assert_eq!(
            query("[1,2,3]", "$[1 to last]", JsonPathQuery::First).as_deref(),
            Some("2")
        );
    }

    #[test]
    fn test_first_branch_matches_full_evaluation() {
        for (doc, path) in [
            (r#"{"a":[{"x":null},{"x":2}]}"#, "$.a[*].x"),
            (r#"{"a":[{}, {"x":2}]}"#, "$.a[*].x"),
            (r#"{"a":[{"x":2}]}"#, "$.a.x"),
            (r#"{"a":{"x":3}}"#, "$.a[0].x"),
            (r#"{"a":{"0":"key"}}"#, "$.a[0]"),
            (r#"{"a":[[1,2],[3]]}"#, "$.a[0][*]"),
            (r#"{"a":[1,2]}"#, "$.a[-1]"),
            ("[]", "$"),
        ] {
            let doc = doc.parse::<OwnedJsonb>().unwrap();
            let path = QueryPath::parse(path).unwrap();
            let full = path.items(doc.as_raw(), None, false).unwrap();
            let first = path
                .query(doc.as_raw(), None, JsonPathQuery::First, false)
                .unwrap();
            assert_eq!(full.first(), first.as_ref());
        }
        for (doc, path) in [
            (r#"[{"x":1},{}]"#, "strict $[*].x"),
            (r#"[1,"bad"]"#, "$[*].number()"),
            ("[1]", "$[0,1/0]"),
        ] {
            let doc = doc.parse::<OwnedJsonb>().unwrap();
            let path = QueryPath::parse(path).unwrap();
            assert!(
                path.query(doc.as_raw(), None, JsonPathQuery::First, false)
                    .is_err()
            );
        }
    }

    #[test]
    fn test_ordered_subscripts() {
        for (doc, path, expected) in [
            ("[1,2,3]", "$[last,0,1 to last,1]", "[3,1,2,3,2]"),
            ("[1,2,3]", "$[0,5,0,-1 to 1]", "[1,1,1,2]"),
            (
                "[1,2,3]",
                "$[0.99999999999999999,1.8,-0.9,1e0]",
                "[1,2,1,2]",
            ),
            ("[]", "$[last,0 to last]", "[]"),
            ("5", "$[0,0]", "[5,5]"),
            (
                r#"{"pos":1,"list":[2,3,4]}"#,
                "$.list[$.pos to last]",
                "[3,4]",
            ),
            (r#"{"pos":[1],"list":[2,3,4]}"#, "$.list[$.pos[0]]", "[3]"),
            (
                r#"[{"pos":1,"list":[2,3]},{"pos":0,"list":[2,3]}]"#,
                "$[*] ? (@.list[@.pos] == 3).pos",
                "[1]",
            ),
        ] {
            assert_eq!(
                query(doc, path, JsonPathQuery::Array).as_deref(),
                Some(expected),
                "{doc} {path}"
            );
        }
        let root = "[1,2]".parse::<OwnedJsonb>().unwrap();
        let vars = r#"{"i":1}"#.parse::<OwnedJsonb>().unwrap();
        let expr = QueryPath::parse("$[$i,0]").unwrap();
        assert_eq!(
            expr.query(
                root.as_raw(),
                Some(vars.as_raw()),
                JsonPathQuery::First,
                false
            )
            .unwrap()
            .unwrap()
            .to_string(),
            "2"
        );
        for path in [
            "strict $[0,2]",
            "$[$[*]]",
            "$[$.missing]",
            "$[last + 2147483647]",
        ] {
            let expr = QueryPath::parse(path).unwrap();
            assert!(
                expr.query(root.as_raw(), None, JsonPathQuery::First, false)
                    .is_err()
            );
        }
    }

    #[test]
    fn test_recursive_descent() {
        let doc = r#"{"a":[{"x":1},{"x":2}],"x":0}"#;
        for (path, expected) in [
            ("$.**.x", "[0,1,2,1,2]"),
            ("strict $.**.x", "[0,1,2]"),
            ("strict $.**{0}.x", "[0]"),
            ("strict $.**{1 to 2}.x", "[1,2]"),
            ("strict $.**{2 to last}.x", "[1,2]"),
            ("$.**{last}", "[1,2,0]"),
            ("strict $.**.x[0]", "[]"),
            ("strict $.**.missing", "[]"),
            ("strict $.** ? ((@.missing == 1) is unknown)", "[]"),
            ("strict exists($.**.missing) || exists($.missing)", "[null]"),
        ] {
            assert_eq!(
                query(doc, path, JsonPathQuery::Array).as_deref(),
                Some(expected),
                "{path}"
            );
        }
        assert_eq!(
            query("[[],{},[1,null],2]", "$.**{last}", JsonPathQuery::Array).as_deref(),
            Some("[1,null,2]")
        );
        assert_eq!(
            query("[1,2]", "strict $.**{0}[1,5,0]", JsonPathQuery::Array).as_deref(),
            Some("[2,1]")
        );
    }

    #[test]
    fn test_evaluation_limit() {
        let doc = "[1,2,3]".parse::<OwnedJsonb>().unwrap();
        for path in [
            "$[0,0,0,0,0]",
            "$.**.**",
            "$[*] ? (@ > 1)",
            "strict $[*] == $[*]",
        ] {
            let expr = QueryPath::parse(path).unwrap();
            let (mut evaluation, scope) = expr.context(doc.as_raw(), None, false).unwrap();
            evaluation.remaining = 5;
            assert!(
                matches!(
                    evaluation.evaluate(&expr.expression, scope),
                    Err(PathError::Limit)
                ),
                "{path}"
            );
        }
    }

    #[test]
    fn test_filter_scope_and_precedence() {
        for (doc, path, expected) in [
            (
                r#"{"limit":3,"events":[{"n":1},{"n":4},{"n":5}]}"#,
                "$.events[*] ? (@.n > $.limit) ? (@.n < 5).n",
                "[4]",
            ),
            (
                r#"[{"x":[1,2]},{"x":[0]},{}]"#,
                "$[*] ? (exists(@.x[*] ? (@ > 1))).x",
                "[[1,2]]",
            ),
            ("[[1,2],[3],4]", "$[*] ? (@ > 1)", "[2,3,4]"),
            ("[[1,2],[3],4]", "strict $[*] ? (@ > 1)", "[4]"),
            ("[1,2,3]", "$ ? (@ == 1 || @ >= 2 && @ < 3)", "[1,2]"),
            ("[1,2,3]", "$[*] ? (!(@ <= 1 || @ >= 3))", "[2]"),
            (r#"[{}, {"x":1}]"#, "$[*] ? (!exists(@.x))", "[{}]"),
            (
                "[-1.25,0.1,6]",
                "$[*] ? (@ >= -1.25 && @ < 1e-1)",
                "[-1.25]",
            ),
            (
                "[9007199254740992,9007199254740993]",
                "$[*] ? (@ == 9007199254740993)",
                "[9007199254740993]",
            ),
            (
                r#"["ab","ab.1","Ab.1",42]"#,
                r#"$[*] ? (@ starts with "ab")"#,
                r#"["ab","ab.1"]"#,
            ),
            (
                r#"["ab","a.b","A.B",42]"#,
                r#"$[*] ? (@ like_regex "a.b" flag "iq")"#,
                r#"["a.b","A.B"]"#,
            ),
        ] {
            assert_eq!(
                query(doc, path, JsonPathQuery::Array).as_deref(),
                Some(expected),
                "{doc} {path}"
            );
        }
    }

    #[test]
    fn test_three_valued_predicates() {
        for (doc, path, expected) in [
            ("{}", "$.missing == 1", "[false]"),
            ("{}", "strict $.missing == 1", "[null]"),
            ("{}", "strict exists($.missing)", "[null]"),
            ("{}", "strict exists($.missing) || 2 == 2", "[true]"),
            ("{}", "strict exists($.missing) && 1 == 2", "[false]"),
            ("{}", "strict $ ? (exists(@.missing))", "[]"),
            (r#"[1,"a"]"#, "$[*] == 1", "[true]"),
            (r#"[1,"a"]"#, "strict $[*] == 1", "[null]"),
            (r#"[1,"a"]"#, "$[*] == 2", "[null]"),
            (
                r#"[1,"a",2,null]"#,
                "$[*] ? ((@ < 0) is unknown)",
                r#"["a"]"#,
            ),
            (r#"[1,"a",2,null]"#, "$[*] ? (@ <> 1)", "[2,null]"),
            ("[1,null]", "$[*] ? (@ == null)", "[null]"),
            ("[[1]]", "$ == 1", "[null]"),
            ("false", "$ < true", "[true]"),
            ("[1,2]", "exists($[*] ? (@ > 2))", "[false]"),
        ] {
            assert_eq!(
                query(doc, path, JsonPathQuery::Array).as_deref(),
                Some(expected),
                "{doc} {path}"
            );
        }
    }

    #[test]
    fn test_variables() {
        let path = QueryPath::parse("$[*] ? (@ >= $min && @ <= $bounds.max)").unwrap();
        let root = "[1,2,3,4]".parse::<OwnedJsonb>().unwrap();
        let vars = r#"{"min":2,"bounds":{"max":3}}"#.parse::<OwnedJsonb>().unwrap();
        let run = |vars: Option<&OwnedJsonb>| {
            path.query(
                root.as_raw(),
                vars.map(OwnedJsonb::as_raw),
                JsonPathQuery::Array,
                false,
            )
        };
        assert_eq!(run(Some(&vars)).unwrap().unwrap().to_string(), "[2,3]");
        assert!(run(Some(&root)).is_err());
        assert!(run(None).is_err());

        let path = QueryPath::parse(r#"$ starts with $"my prefix""#).unwrap();
        let root = r#"["abc"]"#.parse::<OwnedJsonb>().unwrap();
        let vars = r#"{"my prefix":["a"]}"#.parse::<OwnedJsonb>().unwrap();
        let value = path
            .query(
                root.as_raw(),
                Some(vars.as_raw()),
                JsonPathQuery::First,
                false,
            )
            .unwrap()
            .unwrap();
        assert_eq!(value.to_string(), "null");
    }

    #[test]
    fn test_invalid_predicate() {
        for path in [
            "@.x == 1",
            "$.x ? (@)",
            "$ ? (1)",
            "$ ? (exists(@.x)",
            "$ ? (@ == )",
            "$ ? (@ == 1 &&)",
            "$ ? (@ like_regex \"[\")",
            "$ ? (@ like_regex \"x\" flag \"z\")",
            "$.a == @",
            "$ ? (@ starts with 5)",
            "$ ? (@ starts with $param.prefix)",
            "$ ? (@ < 5 is unknown)",
            "strictlax $",
            "$.a > 1 || $.b",
        ] {
            assert!(QueryPath::parse(path).is_err(), "{path}");
        }
        let deep = format!("{}$ == 1{}", "(".repeat(1000), ")".repeat(1000));
        assert!(QueryPath::parse(&deep).is_err());
    }

    #[test]
    fn test_errors() {
        for path in [
            "",
            "a.b",
            "wrong $.a",
            "$.a[",
            "$.missing.**{bad}",
            "$.**{-1}",
            "$.**{1 to}",
            "$[last +]",
            "$[1e99999]",
            "$[1e-]",
            "$[2147483648]",
            "$[1,2 to]",
            "$[$.a",
            "$[@]",
            "$[$[@]]",
            "$[0,]",
            "$[]",
            "$[*] ? (@ > )",
            "$.a == 1 trailing",
        ] {
            assert!(QueryPath::parse(path).is_err(), "{path}");
        }
        for (doc, path) in [
            ("{}", "strict $.missing"),
            ("1", "strict $[*]"),
            ("[]", "strict $[last]"),
            ("[1]", "strict $[0 to 1]"),
            ("[1]", "strict $.x"),
            (r#"[{"x":1},{}]"#, "strict $[*].x"),
        ] {
            let root = doc.parse::<OwnedJsonb>().unwrap();
            let path = QueryPath::parse(path).unwrap();
            assert!(
                path.query(root.as_raw(), None, JsonPathQuery::First, false)
                    .is_err()
            );
        }
    }

    #[test]
    fn test_item_methods() {
        for (doc, path, expected) in [
            (
                r#"[null,1,true,"abc",{},[]]"#,
                "$[*].type()",
                r#"["null","number","boolean","string","object","array"]"#,
            ),
            ("[[],[1,2],1]", "$.size()", "[3]"),
            ("[[],[1,2],1]", "$[*].size()", "[0,2,1]"),
            ("[[],[1,2],1]", "strict $.**.size()", "[3,0,2]"),
            (
                r#"{"size":5,"type":"abc"}"#,
                "$.size.type()",
                r#"["number"]"#,
            ),
            (
                r#"["-4","1.25",-2]"#,
                "$.number().abs().ceiling()",
                "[4,2,2]",
            ),
            ("[-1.5,-1.1,2.5]", "$.integer()", "[-2,-1,3]"),
            ("[-1.5,-1.1,2.5]", "$.floor()", "[-2,-2,2]"),
            (r#""9007199254740993""#, "$.bigint()", "[9007199254740993]"),
            (r#"["-1.25", "2.91"]"#, "$.decimal(3,1)", "[-1.3,2.9]"),
            (
                r#"["1.2", "bad",null,3]"#,
                "$[*] ? (@.double() > 1)",
                r#"["1.2",3]"#,
            ),
            (
                r#"["1.2", "bad",null,3]"#,
                "$[*] ? ((@.number() > 1) is unknown)",
                r#"["bad",null]"#,
            ),
            ("1", "strict $.size() == 1", "[null]"),
            ("1", "(1 == 2).type()", r#"["boolean"]"#),
        ] {
            assert_eq!(
                query(doc, path, JsonPathQuery::Array).as_deref(),
                Some(expected),
                "{doc} {path}"
            );
        }
    }

    #[test]
    fn test_temporal_values() {
        for (input, path, expected) in [
            ("2024-02-29", "$.datetime().type()", r#"["date"]"#),
            ("2024-02-29", r#"$.date() == "2024-02-29""#, "[null]"),
            (
                "2024-02-29",
                r#"$.date() == "2024-02-29T00:00:00".datetime()"#,
                "[true]",
            ),
            (
                "2024-02-29",
                r#"$.date() ? (@ == $.date())[0].type()"#,
                r#"["date"]"#,
            ),
            ("2024-02-29", r#"$.date() like_regex "2024""#, "[null]"),
            (
                "2024-02-29",
                r#"$.date().string() like_regex "2024""#,
                "[true]",
            ),
            (
                "2024-02-29T23:59:59.995",
                "$.timestamp(2)",
                r#"["2024-03-01T00:00:00"]"#,
            ),
            (
                "1999-12-31 23:59:59.5",
                "$.timestamp(0)",
                r#"["1999-12-31T23:59:59"]"#,
            ),
            (
                "2000-01-01 00:00:00.5",
                "$.timestamp(0)",
                r#"["2000-01-01T00:00:01"]"#,
            ),
            ("23:59:59.999999", "$.time(2)", r#"["24:00:00"]"#),
            (
                "12:34:56.000001-00:30",
                "$.time_tz(9)",
                r#"["12:34:56.000001-00:30"]"#,
            ),
            (
                "12:00:00+02",
                r#"$.time_tz() < "10:00:00Z".time_tz()"#,
                "[true]",
            ),
            (
                "2024-02-29T23:30:00-02:00",
                r#"$.timestamp_tz() == "2024-03-01T01:30:00Z".datetime()"#,
                "[true]",
            ),
            ("20240229", r#"$.datetime("YYYYMMDD")"#, r#"["2024-02-29"]"#),
            ("20240229", r#"$.datetime("YYYYDDD")"#, r#"["2024-08-16"]"#),
            (
                "23:59:59.9999",
                r#"$.datetime("HH24:MI:SS.FF3")"#,
                r#"["24:00:00"]"#,
            ),
            (
                "29-Feb-24 01:12 PM",
                r#"$.datetime("DD-Mon-YY HH12:MI AM")"#,
                r#"["2024-02-29T13:12:00"]"#,
            ),
            (
                "2024-02-29T12:00:00Z",
                r#"$.datetime("YYYY-MM-DD\"T\"HH24:MI:SSTZ")"#,
                r#"["2024-02-29T12:00:00+00:00"]"#,
            ),
            (
                "2024/02/29 12:00:00.12+0530",
                r#"$.datetime("YYYY/MM/DD HH24:MI:SS.MSTZHTZM")"#,
                r#"["2024-02-29T12:00:00.12+05:30"]"#,
            ),
        ] {
            let doc = serde_json::to_string(input).unwrap();
            assert_eq!(
                query(&doc, path, JsonPathQuery::Array).as_deref(),
                Some(expected),
                "{input} {path}"
            );
        }
    }

    #[test]
    fn test_temporal_errors() {
        for path in [
            "$.time(-1)",
            "$.time(1.5)",
            "$.date(0)",
            "$.datetime(1)",
            r#"$.datetime("bogus")"#,
        ] {
            assert!(QueryPath::parse(path).is_err(), "{path}");
        }
        for text in [
            "2023-02-29",
            "2024-01-32",
            "12:00",
            "24:00:00",
            "12:00:60",
            "12:00:00+16",
            "12:00:00+00:60",
            "12:00:00.1234567",
            "2024-01-01T12:00:00junk",
        ] {
            let input = jsonb::to_owned_jsonb(&text).unwrap();
            let path = QueryPath::parse("$.datetime()").unwrap();
            assert!(
                matches!(
                    path.items(input.as_raw(), None, false),
                    Err(PathError::Item { .. })
                ),
                "{text}"
            );
            assert!(path.items(input.as_raw(), None, true).unwrap().is_empty());
        }
        let doc = r#"["2024-01-01","bad","2024-03-01"]"#.parse::<OwnedJsonb>().unwrap();
        let path = QueryPath::parse("strict $[*].date()").unwrap();
        let prefix = path
            .query(doc.as_raw(), None, JsonPathQuery::Array, true)
            .unwrap()
            .unwrap();
        assert_eq!(prefix.to_string(), r#"["2024-01-01"]"#);
        assert_eq!(
            JsonPathCheck::Exists
                .check(&path, doc.as_raw(), None, true)
                .unwrap(),
            None
        );
    }

    #[test]
    fn test_temporal_timezone_boundary() {
        use common_time::Timezone;
        assert_eq!(TzFunction::Rows.signature().volatility, Volatility::Stable);
        assert_eq!(JsonPathRows.signature().volatility, Volatility::Immutable);
        let zone = SessionZone::new(Timezone::from_tz_string("America/New_York").unwrap());
        for (input, path, expected) in [
            (
                "2024-01-01",
                "$.timestamp_tz()",
                r#"["2024-01-01T00:00:00-05:00"]"#,
            ),
            (
                "2024-07-01",
                "$.timestamp_tz()",
                r#"["2024-07-01T00:00:00-04:00"]"#,
            ),
            (
                "2024-03-10T02:30:00",
                "$.timestamp_tz()",
                r#"["2024-03-10T02:30:00-05:00"]"#,
            ),
            (
                "2024-11-03T01:30:00",
                "$.timestamp_tz()",
                r#"["2024-11-03T01:30:00-05:00"]"#,
            ),
            ("2024-03-01T02:30:00Z", "$.date()", r#"["2024-02-29"]"#),
            ("2024-03-01T02:30:00Z", "$.time()", r#"["21:30:00"]"#),
            (
                "2024-03-01",
                r#"$.date() == "2024-03-01T05:00:00Z".datetime()"#,
                "[true]",
            ),
        ] {
            let input = jsonb::to_owned_jsonb(&input).unwrap();
            let mut path = QueryPath::parse(path).unwrap();
            assert!(matches!(
                path.items(input.as_raw(), None, true),
                Err(PathError::TimezoneRequired)
            ));
            path.session = Some(zone.clone());
            let result = path
                .query(input.as_raw(), None, JsonPathQuery::Array, false)
                .unwrap()
                .unwrap();
            assert_eq!(result.to_string(), expected);
        }
    }

    #[test]
    fn test_key_value_pairs() {
        let array = |doc, path| query(doc, path, JsonPathQuery::Array).unwrap();
        assert_eq!(array("{}", "$.keyvalue()"), "[]");
        assert_eq!(
            array(r#"{"long":[1,null],"x":true}"#, "$.keyvalue()"),
            r#"[{"id":0,"key":"x","value":true},{"id":0,"key":"long","value":[1,null]}]"#
        );
        assert_eq!(
            array(
                r#"{"a.b":null,"c":{"x":1}}"#,
                r#"$.keyvalue() ? (@.key == "a.b").value"#
            ),
            "[null]"
        );
        assert!(QueryPath::parse("$.keyvalue(1)").is_err());
        assert!(!QueryPath::parse("$.keyvalue").unwrap().needs_identity);
        let empty = "{}".parse::<OwnedJsonb>().unwrap();
        let path = QueryPath::parse("$.keyvalue()").unwrap();
        let (mut eval, _) = path.context(empty.as_raw(), None, true).unwrap();
        eval.remaining = 2;
        assert!(matches!(eval.track_children(3), Err(PathError::Limit)));
        let path = QueryPath::parse("strict $[*].keyvalue().value").unwrap();
        let root = r#"[{"x":true},2,{"y":false}]"#.parse::<OwnedJsonb>().unwrap();
        assert!(matches!(
            path.items(root.as_raw(), None, false),
            Err(PathError::Item { .. })
        ));
        assert_eq!(
            path.items(root.as_raw(), None, true).unwrap(),
            vec!["true".parse::<OwnedJsonb>().unwrap()]
        );
    }

    #[test]
    fn test_key_value_locations() {
        let root = r#"[{"x":1},{"x":1}]"#.parse::<OwnedJsonb>().unwrap();
        for path in [
            "$[1,0,1].keyvalue().id",
            "$[last,0 to last].keyvalue().id",
            "$[1,0,1] ? (@.x == 1).keyvalue().id",
        ] {
            let path = QueryPath::parse(path).unwrap();
            for silent in [false, true] {
                let ids = path.items(root.as_raw(), None, silent).unwrap();
                assert_eq!(ids.len(), 3);
                assert_eq!(ids[0], ids[2]);
                assert_ne!(ids[0], ids[1]);
            }
        }
        for path in [
            "$[0].keyvalue().id != $[1].keyvalue().id",
            "$.keyvalue().id == $[1].keyvalue().id",
            "strict $.**{1}.keyvalue().id == $[0].keyvalue().id",
            "$[*] ? (@.keyvalue().id == $[1].keyvalue().id).keyvalue().id == $[1].keyvalue().id",
        ] {
            let expr = QueryPath::parse(path).unwrap();
            assert_eq!(
                JsonPathCheck::Match
                    .check(&expr, root.as_raw(), None, false)
                    .unwrap(),
                Some(true),
                "{path}"
            );
        }
        let generated = QueryPath::parse("$[1,1].keyvalue().keyvalue().id").unwrap();
        let ids = generated.items(root.as_raw(), None, false).unwrap();
        assert_eq!(ids.len(), 6);
        assert_eq!(ids[0], ids[2]);
        assert_ne!(ids[0], ids[3]);
    }

    #[test]
    fn test_boolean_prefixes() {
        for (word, expected) in [
            ("TRUE", "[true]"),
            ("YeS", "[true]"),
            ("ON", "[true]"),
            ("false", "[false]"),
            ("No", "[false]"),
            ("oFf", "[false]"),
        ] {
            // Only on/off share a one-letter prefix.
            let first = if word.starts_with(['o', 'O']) { 2 } else { 1 };
            for len in first..=word.len() {
                let doc = format!("\"{}\"", &word[..len]);
                assert_eq!(
                    query(&doc, "$.boolean()", JsonPathQuery::Array).as_deref(),
                    Some(expected),
                    "{doc}"
                );
            }
        }
    }

    #[test]
    fn test_scalar_conversions() {
        for (doc, path, expected) in [
            (
                r#"[true,false,0,1,-2,2147483647,-2147483648]"#,
                "$.boolean()",
                "[true,false,false,true,true,true,true]",
            ),
            (
                r#"["Tr","1","0","OFF"]"#,
                "$.boolean()",
                "[true,true,false,false]",
            ),
            (
                r#"["no",0,true,"YES",null,{},"unknown"]"#,
                "$[*] ? (@.boolean() == true)",
                r#"[true,"YES"]"#,
            ),
            (
                r#"[true,2.5,-42,"abc","a\nb"]"#,
                "$.string()",
                r#"["true","2.5","-42","abc","a\nb"]"#,
            ),
            (
                "9007199254740993",
                "($/2).string()",
                r#"["4503599627370496.5"]"#,
            ),
            (r#"["yes","bad"]"#, "exists($.boolean())", "[true]"),
            (
                r#"["yes","bad"]"#,
                "strict exists($[*].boolean())",
                "[null]",
            ),
            (
                r#"[1,false,null,{}]"#,
                "$[*] ? ((@.string() == \"x\") is unknown)",
                "[null,{}]",
            ),
            (
                r#"{"boolean":"OFF"}"#,
                "$.boolean.boolean().string()",
                r#"["false"]"#,
            ),
        ] {
            assert_eq!(
                query(doc, path, JsonPathQuery::Array).as_deref(),
                Some(expected),
                "{doc} {path}"
            );
        }
    }

    #[test]
    fn test_invalid_scalar_conversions() {
        for doc in [
            r#""o""#,
            r#""O""#,
            r#""truex""#,
            r#"" t ""#,
            r#""2""#,
            r#""""#,
            "1.5",
            "2147483648",
            "-2147483649",
            "null",
            "{}",
            "[[true]]",
        ] {
            assert_eq!(
                query(doc, "exists($.boolean())", JsonPathQuery::Array).as_deref(),
                Some("[null]"),
                "{doc}"
            );
        }
        for (doc, path) in [
            ("[true]", "strict $.boolean()"),
            ("[1]", "strict $.string()"),
            ("null", "$.string()"),
            ("{}", "$.string()"),
            (r#"["yes","bad"]"#, "$.boolean()"),
        ] {
            let doc = doc.parse::<OwnedJsonb>().unwrap();
            assert!(
                matches!(
                    QueryPath::parse(path).unwrap().query(
                        doc.as_raw(),
                        None,
                        JsonPathQuery::First,
                        false
                    ),
                    Err(PathError::Item { .. })
                ),
                "{doc} {path}"
            );
        }
    }

    #[test]
    fn test_arithmetic() {
        for (doc, path, expected) in [
            ("[2,3]", "$[0]+$[1]*4-1", "[13]"),
            ("[2,3]", "($[0]+$[1])*4-1", "[19]"),
            ("[2,3]", "10 - 3 - 2", "[5]"),
            ("[2,3]", "(-$[*]).abs()", "[2,3]"),
            ("[2,3]", "$[last/2]", "[2]"),
            ("[2,3,4,5]", "$[last - 1.9, $.size()-1]", "[3,5]"),
            ("[1,2,3]", "$[*] ? ((@+1)*2 >= 6)", "[2,3]"),
            ("[1,2,3]", "$[*] ? (@%2 == 1)", "[1,3]"),
            ("[1]", "$+1", "[2]"),
            ("[1]", "strict $+1 == 2", "[null]"),
            ("[1,2]", "exists($[*]+1)", "[null]"),
            ("[1,2]", "1/0 == 1", "[null]"),
            ("[1,2]", "0.1+0.2 == 0.3", "[true]"),
            ("1", "-5.5 % 2", "[-1.5]"),
            ("[1,2,3]", "$[last-$[0]]", "[2]"),
            ("[0,1,2]", "$[$[last]-1 to last]", "[1,2]"),
            ("[1,2]", "$.size()/2", "[1]"),
            ("[0,1]", "$[*] ? (1/@ > 0)", "[1]"),
            ("[]", "-$.missing", "[]"),
            ("1", "(1/0 == 0) is unknown", "[true]"),
            ("1", "1+2*3==7 && !(1>2)", "[true]"),
            ("1", "1e-1+2e-1", "[0.3]"),
            ("9007199254740993", "$+1", "[9007199254740994]"),
        ] {
            assert_eq!(
                query(doc, path, JsonPathQuery::Array).as_deref(),
                Some(expected),
                "{doc} {path}"
            );
        }
    }

    #[test]
    fn test_lazy_existence() {
        let doc = r#"[1,"bad"]"#.parse::<OwnedJsonb>().unwrap();
        let exists = |path| {
            JsonPathCheck::Exists.check(&QueryPath::parse(path).unwrap(), doc.as_raw(), None, false)
        };
        for path in [
            "$.number()",
            "$[*].integer()",
            "(-$).abs()",
            "$[0,1/0]",
            "$.number() ? (@ > 0)",
        ] {
            assert_eq!(exists(path).unwrap(), Some(true), "{path}");
        }
        for path in [
            "strict $[*].integer()",
            "strict $[0,1/0]",
            "$.number() ? (@ > 5)",
        ] {
            assert!(exists(path).is_err(), "{path}");
        }
        assert_eq!(exists("-$[1]").unwrap(), Some(false));
        let long = r#"[0,1,2,3,4,5,6,"bad"]"#.parse::<OwnedJsonb>().unwrap();
        for path in ["$[*].number() ? (@ == 4)", "$.number() ? (@ == 6)"] {
            let path = QueryPath::parse(path).unwrap();
            assert_eq!(
                JsonPathCheck::Exists
                    .check(&path, long.as_raw(), None, false)
                    .unwrap(),
                Some(true)
            );
        }
        for (path, expected) in [
            ("exists($.number())", "true"),
            ("strict exists($[*].number())", "null"),
            ("exists($.number() ? (@ > 5))", "null"),
        ] {
            assert_eq!(
                query(r#"[1,"bad"]"#, path, JsonPathQuery::First).as_deref(),
                Some(expected)
            );
        }
    }

    #[test]
    fn test_exact_binary_decimal() {
        let doc = "9007199254740993".parse::<OwnedJsonb>().unwrap();
        let half = QueryPath::parse("$ / 2")
            .unwrap()
            .query(doc.as_raw(), None, JsonPathQuery::First, false)
            .unwrap()
            .unwrap();
        assert_eq!(
            half.as_raw().as_number().unwrap().unwrap().to_string(),
            "4503599627370496.5"
        );
        let doubled = QueryPath::parse("$ * 2")
            .unwrap()
            .query(half.as_raw(), None, JsonPathQuery::First, false)
            .unwrap()
            .unwrap();
        assert_eq!(doubled.to_string(), "9007199254740993");
    }

    #[test]
    fn test_method_errors() {
        let deep = format!("{}$", "-".repeat(1000));
        assert!(QueryPath::parse(&deep).is_err());
        for path in [
            "last",
            "TRUE",
            "$.3",
            "$ +",
            "1 ** 2",
            "1.2.3",
            "$.*.unknown()",
            "$.type(1)",
            "$.\"type\"()",
            "$.decimal(0)",
            "$.decimal(1,2)",
            "$[last+]",
            "$.missing.bad()",
            "$ + (1 == 2)",
        ] {
            assert!(QueryPath::parse(path).is_err(), "{path}");
        }
        for (doc, path) in [
            ("null", "strict $.size()"),
            ("[1]", "strict $.abs()"),
            ("[1,2]", "$[*]+1"),
            ("1", "$.missing+1"),
            ("1", "$/0"),
            ("1", "$%0"),
            ("2147483648", "$.integer()"),
            (r#""1.5""#, "$.integer()"),
            (r#""NaN""#, "$.double()"),
            ("99.9", "$.decimal(2,1)"),
            (r#"[1,"bad"]"#, "$[*].number()"),
        ] {
            let root = doc.parse::<OwnedJsonb>().unwrap();
            assert!(
                QueryPath::parse(path)
                    .unwrap()
                    .query(root.as_raw(), None, JsonPathQuery::First, false)
                    .is_err(),
                "{doc} {path}"
            );
        }
    }

    #[test]
    fn test_boolean_consumers() {
        let doc = r#"[false,null,true,1]"#.parse::<OwnedJsonb>().unwrap();
        let vars = r#"{"limit":5}"#.parse::<OwnedJsonb>().unwrap();
        for (path, exists, truth) in [
            ("$[0]", true, Some(false)),
            ("$[1]", true, None),
            ("$[2]", true, Some(true)),
            ("$[3] > $limit", true, Some(false)),
            ("strict $[4] == 1", true, None),
            ("exists($[4])", true, Some(false)),
        ] {
            let expr = QueryPath::parse(path).unwrap();
            let run = |kind: JsonPathCheck| {
                kind.check(&expr, doc.as_raw(), Some(vars.as_raw()), false)
                    .unwrap()
            };
            assert_eq!(run(JsonPathCheck::Exists), Some(exists), "{path}");
            assert_eq!(run(JsonPathCheck::Match), truth, "{path}");
        }
        for (path, exists) in [("$[4]", false), ("$[3]", true), ("$[0,2]", true)] {
            let expr = QueryPath::parse(path).unwrap();
            let run = |kind: JsonPathCheck| kind.check(&expr, doc.as_raw(), None, false);
            assert_eq!(run(JsonPathCheck::Exists).unwrap(), Some(exists), "{path}");
            assert!(
                matches!(run(JsonPathCheck::Match), Err(PathError::ExpectedBoolean)),
                "{path}"
            );
        }
    }

    #[test]
    fn test_silent_prefix() {
        for (doc, path, expected, exists, matched) in [
            (
                r#"[1,"bad",2]"#,
                "strict $[*].number().boolean()",
                "[true]",
                None,
                Some(true),
            ),
            (
                r#"[0,"bad",2]"#,
                "$.number().boolean()",
                "[false]",
                Some(true),
                Some(false),
            ),
            (r#"[1,"bad",2]"#, "-$.number()", "[]", None, None),
            (r#"[1,"bad",2]"#, "(-$).abs()", "[1]", Some(true), None),
            (r#"[1,"bad",2]"#, "strict -$[*]", "[-1]", None, None),
            (
                r#"[{"a":[null,1]}, {}, {"a":[2]}]"#,
                "strict $[*].a[*]",
                "[null,1]",
                None,
                None,
            ),
            ("[true]", "strict $[0,1]", "[true]", None, Some(true)),
            ("[true]", "strict $[0 to 1]", "[]", None, None),
            (
                "[true]",
                "strict $[0,1/0] == true",
                "[null]",
                Some(true),
                None,
            ),
            ("[true]", "$[0,0,1/0]", "[true,true]", Some(true), None),
            ("[true]", "$[1]", "[]", Some(false), None),
            ("[1,2]", "strict $.**.number()", "[1,2]", Some(true), None),
            (
                "[1,2]",
                "strict $.**.number() == 1",
                "[true]",
                Some(true),
                Some(true),
            ),
            (r#"[1,"bad",2]"#, "$.**.number()", "[1,1]", Some(true), None),
            (r#"[1,"bad",2]"#, "strict $.**.number()", "[1]", None, None),
            (r#"{"x":"bad"}"#, "$.**.x.number()", "[]", Some(false), None),
            (r#""bad""#, "$.**.number()", "[]", None, None),
            (
                "[true]",
                "strict $.**{0}[0,1,0]",
                "[true,true]",
                Some(true),
                None,
            ),
            (
                "[1,2,3,4,5,6,7]",
                "$[*] ? (@ > 4)",
                "[5,6,7]",
                Some(true),
                None,
            ),
        ] {
            let root = doc.parse::<OwnedJsonb>().unwrap();
            let expr = QueryPath::parse(path).unwrap();
            let run = |kind| expr.query(root.as_raw(), None, kind, true).unwrap();
            let array = run(JsonPathQuery::Array).unwrap();
            assert_eq!(array.to_string(), expected, "{path}");
            assert_eq!(
                run(JsonPathQuery::First),
                array.as_raw().get_by_index(0).unwrap(),
                "{path}"
            );
            for (check, expected) in [
                (JsonPathCheck::Exists, exists),
                (JsonPathCheck::Match, matched),
            ] {
                assert_eq!(
                    check.check(&expr, root.as_raw(), None, true).unwrap(),
                    expected,
                    "{path}"
                );
            }
        }
    }

    #[test]
    fn test_silent_does_not_hide_invalid_inputs_or_limits() {
        let doc = "[1]".parse::<OwnedJsonb>().unwrap();
        let path = QueryPath::parse("$[0,$missing]").unwrap();
        for vars in [None, Some(doc.as_raw())] {
            assert!(matches!(
                path.items(doc.as_raw(), vars, true),
                Err(PathError::Parameters { .. })
            ));
        }
        let path = QueryPath::parse("strict $[0,0,0]").unwrap();
        let (mut eval, scope) = path.context(doc.as_raw(), None, true).unwrap();
        eval.remaining = 4;
        assert!(matches!(
            eval.results(&path.expression, scope),
            Err(PathError::Limit)
        ));
        assert!(matches!(
            path.items(RawJsonb::new(&[]), None, true),
            Err(PathError::Json { .. })
        ));
    }

    #[test]
    fn test_json2_planning() {
        let field = Field::new("j", DataType::Struct(Default::default()), true);
        let plan = |field| {
            JsonPathQuery::Array.return_field_from_args(ReturnFieldArgs {
                arg_fields: &[
                    Arc::new(field),
                    Arc::new(Field::new("p", DataType::Utf8, true)),
                ],
                scalar_arguments: &[None, None],
            })
        };
        assert!(plan(field.clone()).is_err());
        let json2 = field.with_extension_type(Json2ExtensionType::default());
        assert_eq!(plan(json2).unwrap().data_type(), &DataType::BinaryView);
        assert!(
            JsonPathQuery::First
                .return_type(&[DataType::Binary, DataType::Int64])
                .is_err()
        );
    }

    #[test]
    fn test_query_rows_batch() {
        let doc = r#"[null,[1,2],3]"#.parse::<OwnedJsonb>().unwrap();
        let docs = BinaryArray::from(vec![
            Some(doc.as_ref()),
            Some(doc.as_ref()),
            None,
            Some(doc.as_ref()),
            Some(doc.as_ref()),
        ]);
        let paths = StringArray::from(vec![
            Some("$[2,0,1,2]"),
            Some("$[3]"),
            Some("$"),
            None,
            Some("$"),
        ]);
        let ty = JsonPathRows
            .return_type(&[DataType::Binary, DataType::Utf8])
            .unwrap();
        let args = ScalarFunctionArgs {
            args: vec![
                ColumnarValue::Array(Arc::new(docs)),
                ColumnarValue::Array(Arc::new(paths)),
            ],
            arg_fields: vec![],
            number_rows: 5,
            return_field: Arc::new(Field::new("items", ty.clone(), true)),
            config_options: Arc::default(),
        };
        let result = JsonPathRows
            .invoke_with_args(args)
            .unwrap()
            .to_array(5)
            .unwrap();
        assert_eq!(result.data_type(), &ty);
        let lists = result.as_list::<i32>();
        assert_eq!(lists.value_offsets(), &[0, 4, 4, 4, 4, 5]);
        assert!(lists.is_valid(1)); // Empty match, not SQL NULL.
        assert!(lists.is_null(2) && lists.is_null(3));
        let items = lists.values().as_binary_view();
        assert_eq!(items.null_count(), 0);
        assert_eq!(
            items
                .iter()
                .flatten()
                .map(|b| RawJsonb::new(b).to_string())
                .collect::<Vec<_>>(),
            ["3", "null", "[1,2]", "3", "[null,[1,2],3]"]
        );
    }

    #[test]
    fn test_query_batch() {
        let doc = r#"{"a":null,"b":2}"#.parse::<OwnedJsonb>().unwrap();
        let docs = BinaryArray::from(vec![
            Some(doc.as_ref()),
            Some(doc.as_ref()),
            None,
            Some(doc.as_ref()),
            Some(doc.as_ref()),
        ]);
        let run = |paths| {
            let args = ScalarFunctionArgs {
                args: vec![ColumnarValue::Array(Arc::new(docs.clone())), paths],
                arg_fields: vec![],
                number_rows: docs.len(),
                return_field: Arc::new(Field::new("result", DataType::BinaryView, true)),
                config_options: Arc::default(),
            };
            let result = JsonPathQuery::First
                .invoke_with_args(args)
                .unwrap()
                .to_array(docs.len())
                .unwrap();
            result
                .as_binary_view()
                .iter()
                .map(|v| v.map(|v| RawJsonb::new(v).to_string()))
                .collect::<Vec<_>>()
        };
        let paths = StringArray::from(vec![
            Some("$.a"),
            Some("$.b"),
            Some("$.b"),
            None,
            Some("$.z"),
        ]);
        assert_eq!(
            run(ColumnarValue::Array(Arc::new(paths))),
            [Some("null".into()), Some("2".into()), None, None, None]
        );
        let two = Some("2".to_string());
        assert_eq!(
            run(ColumnarValue::Scalar(ScalarValue::from("$.b"))),
            [two.clone(), two.clone(), None, two.clone(), two]
        );
    }
}
