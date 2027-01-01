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

use std::collections::BTreeSet;

use arrow::compute::kernels::cast_utils;
use arrow::datatypes::Decimal128Type;
use datafusion_common::{Result, exec_datafusion_err, exec_err};
use datatypes::types::json_type::{JsonArrayProjection, JsonProjection};
use regex::RegexBuilder;

use crate::scalars::json::json_path_query::item::{self, Method, Operator};
use crate::scalars::json::json_path_query::temporal::{Template, TemporalMethod};
use crate::scalars::json::json_path_query::{
    Accessor, Comparison, Expression, Index, Levels, Predicate, QueryPath, Source, Subscript,
};
use crate::scalars::json::{JSON_PATH_QUERY, JSON_PATH_QUERY_TZ};

// Limit recursive syntax, not the number of steps in a path or terms in a Boolean chain.
const MAX_NESTING: usize = 16;

/// Parses SQL/JSON expressions with distinct root, filter and subscript scopes.
struct Parser<'a> {
    rest: &'a str,
    in_subscript: bool,
    needs_identity: bool,
    needs_temporal: bool,
    // Only populated at planning time. None disables collection, including
    // after a reference that needs the entire document.
    root_members: Option<BTreeSet<String>>,
}

impl QueryPath {
    pub(crate) fn parse(path: &str) -> Result<Self> {
        Parser::new(path).parse()
    }

    pub(super) fn projected_members(path: &str, function: &str) -> Option<JsonProjection> {
        let mut parser = Parser::new(path);
        parser.root_members = Some(BTreeSet::new());
        let parsed = parser.parse().ok()?;
        let members = parser.root_members.filter(|keys| !keys.is_empty())?;
        let mut projection = JsonProjection::complete(members);
        if !parsed.strict {
            projection.array = parsed.array_projection(function).map(Box::new);
        }
        Some(projection)
    }

    // The exact three steps exclude other root reads and nested consumers.
    fn array_projection(&self, function: &str) -> Option<JsonArrayProjection> {
        let Expression::Path(Source::Root, steps) = &self.expression else {
            return None;
        };
        let [Accessor::Member(Some(_)), Accessor::Array(None), last] = steps.as_slice() else {
            return None;
        };
        let filter = match (function, last) {
            (
                JSON_PATH_QUERY
                | JSON_PATH_QUERY_TZ
                | "json_path_query_array"
                | "json_path_query_array_tz",
                Accessor::Member(Some(field)),
            ) => {
                return Some(JsonArrayProjection::Field(field.clone()));
            }
            ("json_path_exists" | "json_path_exists_tz", Accessor::Filter(filter)) => filter,
            _ => return None,
        };
        let Predicate::Compare(
            Expression::Path(Source::Current, fields),
            Comparison::Eq,
            Expression::Literal(value),
        ) = filter
        else {
            return None;
        };
        let [Accessor::Member(Some(field))] = fields.as_slice() else {
            return None;
        };
        Some(JsonArrayProjection::Probe {
            field: field.clone(),
            value: value.as_raw().as_i64().ok()??,
        })
    }
}

impl<'a> Parser<'a> {
    fn new(path: &'a str) -> Self {
        Self {
            rest: path,
            in_subscript: false,
            needs_identity: false,
            needs_temporal: false,
            root_members: None,
        }
    }

    fn parse(&mut self) -> Result<QueryPath> {
        let path = self.rest;
        self.rest = path.trim();
        let strict = self.take("strict");
        if !strict {
            self.take("lax");
        }
        let expression = self
            .expression(0, false)
            .map_err(|e| exec_datafusion_err!("Invalid JSONPath {path:?}: {}", e.message()))?;
        if !self.rest.is_empty() {
            return exec_err!("Unsupported JSONPath expression {path:?}");
        }
        Ok(QueryPath {
            strict,
            expression,
            needs_identity: self.needs_identity,
            needs_temporal: self.needs_temporal,
            session: None,
        })
    }
}

impl Parser<'_> {
    fn take(&mut self, token: &str) -> bool {
        if let Some(prefix) = self.rest.get(..token.len())
            && prefix.eq_ignore_ascii_case(token)
            && !(token.starts_with(is_identifier_char)
                && self.rest[token.len()..].starts_with(is_identifier_char))
        {
            self.rest = self.rest[token.len()..].trim_start();
            true
        } else {
            false
        }
    }

    fn expect(&mut self, token: &str) -> Result<()> {
        if !self.take(token) {
            return exec_err!("expected {token:?}");
        }
        Ok(())
    }

    fn expression(&mut self, depth: usize, current: bool) -> Result<Expression> {
        if depth > MAX_NESTING {
            return exec_err!("JSONPath nesting exceeds {MAX_NESTING}");
        }
        let mut alternatives = Vec::new();
        loop {
            let mut term = self.term(depth, current)?;
            if self.take("&&") {
                let mut conjuncts = vec![term.into_predicate()?];
                loop {
                    conjuncts.push(self.term(depth, current)?.into_predicate()?);
                    if !self.take("&&") {
                        break;
                    }
                }
                term = Predicate::And(conjuncts).into();
            }
            if !self.take("||") {
                if alternatives.is_empty() {
                    return Ok(term);
                }
                alternatives.push(term.into_predicate()?);
                return Ok(Predicate::Or(alternatives).into());
            }
            alternatives.push(term.into_predicate()?);
        }
    }

    fn term(&mut self, depth: usize, current: bool) -> Result<Expression> {
        let negate = self.take("!");
        let term = if self.take("exists") {
            self.expect("(")?;
            let value = self.arithmetic(depth + 1, current, false)?.into_value()?;
            self.expect(")")?;
            Predicate::Exists(value)
        } else if negate {
            self.expect("(")?;
            let inner = self.expression(depth + 1, current)?.into_predicate()?;
            self.expect(")")?;
            inner
        } else {
            let left = self.arithmetic(depth, current, false)?;
            if matches!(left, Expression::Predicate(_)) {
                if !self.take("is") {
                    return Ok(left);
                }
                self.expect("unknown")?;
                Predicate::IsUnknown(Box::new(left.into_predicate()?))
            } else if self.take("like_regex") {
                Predicate::Regex(left, self.regex()?)
            } else if let Some(op) = self.comparison()? {
                let right = self.arithmetic(depth, current, false)?.into_value()?;
                if matches!(op, Comparison::StartsWith)
                    && !matches!(&right, Expression::Literal(_))
                    && !matches!(&right, Expression::Path(Source::Variable(_), steps) if steps.is_empty())
                {
                    return exec_err!("expected a bare variable after starts with");
                }
                Predicate::Compare(left, op, right)
            } else {
                return Ok(left);
            }
        };
        Ok(if negate {
            Predicate::Not(Box::new(term))
        } else {
            term
        }
        .into())
    }

    fn regex(&mut self) -> Result<regex::Regex> {
        let pattern = self.string()?;
        let flags = if self.take("flag") {
            self.string()?
        } else {
            String::new()
        };
        if !flags.chars().all(|c| matches!(c, 'i' | 'm' | 's' | 'q')) {
            return exec_err!("invalid like_regex flags {flags:?}");
        }
        let pattern = if flags.contains('q') {
            regex::escape(&pattern)
        } else {
            pattern
        };
        RegexBuilder::new(&pattern)
            .case_insensitive(flags.contains('i'))
            .multi_line(flags.contains('m'))
            .dot_matches_new_line(flags.contains('s'))
            .build()
            .map_err(|e| exec_datafusion_err!("invalid like_regex pattern: {e}"))
    }

    fn comparison(&mut self) -> Result<Option<Comparison>> {
        if self.take("starts") {
            self.expect("with")?;
            if !self.rest.starts_with('"')
                && !self
                    .rest
                    .strip_prefix('$')
                    .is_some_and(|v| v.starts_with(is_identifier_char) || v.starts_with('"'))
            {
                return exec_err!("expected a string or variable after starts with");
            }
            return Ok(Some(Comparison::StartsWith));
        }
        Ok([
            ("==", Comparison::Eq),
            ("!=", Comparison::Ne),
            ("<>", Comparison::Ne),
            ("<=", Comparison::Le),
            (">=", Comparison::Ge),
            ("<", Comparison::Lt),
            (">", Comparison::Gt),
        ]
        .into_iter()
        .find_map(|(token, op)| self.take(token).then_some(op)))
    }

    // Each precedence level builds one flat, left-associative chain. Only
    // multiplication/division/remainder bind more tightly than addition.
    fn arithmetic(&mut self, depth: usize, current: bool, product: bool) -> Result<Expression> {
        let next = |parser: &mut Self| {
            if product {
                parser.operand(depth, current)
            } else {
                parser.arithmetic(depth, current, true)
            }
        };
        let first = next(self)?;
        let mut rest = Vec::new();
        loop {
            let op = match (product, self.rest.as_bytes().first()) {
                (false, Some(b'+')) => Operator::Add,
                (false, Some(b'-')) => Operator::Subtract,
                (true, Some(b'*')) => Operator::Multiply,
                (true, Some(b'/')) => Operator::Divide,
                (true, Some(b'%')) => Operator::Remainder,
                _ => break,
            };
            self.rest = self.rest[1..].trim_start();
            rest.push((op, next(self)?.into_value()?));
        }
        if rest.is_empty() {
            Ok(first)
        } else {
            Ok(Expression::Arithmetic(Box::new(first.into_value()?), rest))
        }
    }

    fn operand(&mut self, depth: usize, current: bool) -> Result<Expression> {
        if depth > MAX_NESTING {
            return exec_err!("JSONPath nesting exceeds {MAX_NESTING}");
        }
        if self.rest.starts_with(['+', '-']) {
            let negative = self.take("-");
            if !negative {
                self.expect("+")?;
            }
            let operand = self.operand(depth + 1, current)?.into_value()?;
            return Ok(Expression::Unary {
                negative,
                operand: Box::new(operand),
            });
        }
        let base = if let Some(rest) = self.rest.strip_prefix('$') {
            self.rest = rest;
            if rest.starts_with('"') || rest.starts_with(is_identifier_char) {
                Expression::Path(Source::Variable(self.name()?), Vec::new())
            } else {
                self.rest = rest.trim_start();
                Expression::Path(Source::Root, Vec::new())
            }
        } else if current && self.take("@") {
            Expression::Path(Source::Current, Vec::new())
        } else if self.in_subscript && self.take("last") {
            Expression::Last
        } else if self.take("(") {
            let inner = self.expression(depth + 1, current)?;
            self.expect(")")?;
            inner
        } else if self.rest.starts_with('"') {
            Expression::Literal(jsonb::Value::from(self.string()?).to_vec().into())
        } else if self.rest.starts_with(['t', 'f', 'n']) {
            let end = self
                .rest
                .find(|c| !is_identifier_char(c))
                .unwrap_or(self.rest.len());
            let (text, rest) = self.rest.split_at(end);
            self.rest = rest.trim_start();
            Expression::Literal(
                jsonb::parse_owned_jsonb_standard_mode(text.as_bytes())
                    .map_err(|_| exec_datafusion_err!("expected a path or JSON scalar"))?,
            )
        } else if self
            .rest
            .starts_with(|c: char| c.is_ascii_digit() || c == '.')
        {
            let token = self.number_token();
            Expression::Literal(
                item::literal(token)
                    .ok_or_else(|| exec_datafusion_err!("invalid numeric literal"))?,
            )
        } else {
            return exec_err!("expected a path or JSON scalar");
        };
        let expr = self.accessors(base, depth, current)?;
        // Every `$` passes through operand(), including those in filters,
        // subscript bounds and arithmetic. `@` and variables aren't roots.
        if let Some(keys) = &mut self.root_members
            && let Expression::Path(Source::Root, steps) = &expr
        {
            if let Some(Accessor::Member(Some(key))) = steps.first() {
                keys.insert(key.clone());
            } else {
                self.root_members = None;
            }
        }
        Ok(expr)
    }

    fn accessors(&mut self, base: Expression, depth: usize, current: bool) -> Result<Expression> {
        let mut steps = Vec::new();
        loop {
            let step = if self.take(".**") {
                Accessor::Descendants(self.levels()?)
            } else if self.take(".") {
                if self.take("*") {
                    Accessor::Member(None)
                } else {
                    if self.rest.starts_with(|c: char| c.is_ascii_digit()) {
                        return exec_err!("member names beginning with a digit must be quoted");
                    }
                    let quoted = self.rest.starts_with('"');
                    let name = self.name()?;
                    if !quoted && self.take("(") {
                        let method = self.method(&name.to_ascii_lowercase())?;
                        self.expect(")")?;
                        method
                    } else {
                        Accessor::Member(Some(name))
                    }
                }
            } else if self.take("[") {
                if self.rest.is_empty() {
                    return exec_err!("unterminated subscript");
                }
                let indices = if self.take("*") {
                    None
                } else {
                    Some(self.subscripts(depth, current)?)
                };
                self.expect("]")?;
                Accessor::Array(indices)
            } else if self.take("?") {
                self.expect("(")?;
                let condition = self.expression(depth + 1, true)?.into_predicate()?;
                self.expect(")")?;
                Accessor::Filter(condition)
            } else {
                break;
            };
            steps.push(step);
        }
        if steps.is_empty() {
            return Ok(base);
        }
        match base {
            Expression::Path(source, mut previous) => {
                previous.extend(steps);
                Ok(Expression::Path(source, previous))
            }
            other => Ok(Expression::Path(Source::Computed(Box::new(other)), steps)),
        }
    }

    fn method(&mut self, name: &str) -> Result<Accessor> {
        let temporal = match name {
            "datetime" => {
                let template = if self.rest.starts_with(')') {
                    None
                } else {
                    Some(Template::compile(&self.string()?)?)
                };
                Some(TemporalMethod::Infer(template))
            }
            "date" => Some(TemporalMethod::Date),
            "time" | "time_tz" | "timestamp" | "timestamp_tz" => {
                let precision = if self.rest.starts_with(')') {
                    6
                } else {
                    if self.rest.starts_with(['+', '-']) {
                        return exec_err!("time precision must be an unsigned integer");
                    }
                    self.integer()?.min(6) as u32
                };
                Some(TemporalMethod::Clock {
                    timestamp: name.starts_with("timestamp"),
                    zoned: name.ends_with("_tz"),
                    precision,
                })
            }
            _ => None,
        };
        if let Some(method) = temporal {
            self.needs_temporal = true;
            return Ok(Accessor::Temporal(method));
        }
        Ok(Accessor::Method(match name {
            "type" => Method::Type,
            "size" => Method::Size,
            "keyvalue" => {
                self.needs_identity = true;
                Method::KeyValue
            }
            "boolean" => Method::Boolean,
            "string" => Method::String,
            "floor" => Method::Floor,
            "ceiling" => Method::Ceiling,
            "abs" => Method::Abs,
            "double" => Method::Double,
            "integer" => Method::Integer,
            "bigint" => Method::Bigint,
            "number" => Method::Number,
            "decimal" if self.rest.starts_with(')') => Method::Number,
            "decimal" => {
                let precision = self.integer()?;
                let scale = if self.take(",") { self.integer()? } else { 0 };
                if !(1..=28).contains(&precision) || !(0..=precision).contains(&scale) {
                    return exec_err!("decimal requires 0 <= scale <= precision <= 28");
                }
                Method::Decimal {
                    precision: precision as u32,
                    scale: scale as u32,
                }
            }
            _ => return exec_err!("unsupported item method {name:?}"),
        }))
    }

    // A sign belongs to the number only immediately after an exponent marker.
    fn number_token(&mut self) -> &str {
        let digits = |c: char| c.is_ascii_digit();
        let mut rest = self.rest.trim_start_matches(digits);
        if let Some(fraction) = rest.strip_prefix('.') {
            rest = fraction.trim_start_matches(digits);
        }
        if let Some(exponent) = rest.strip_prefix(['e', 'E']) {
            rest = exponent
                .strip_prefix(['+', '-'])
                .unwrap_or(exponent)
                .trim_start_matches(digits);
        }
        let token = &self.rest[..self.rest.len() - rest.len()];
        self.rest = rest.trim_start();
        token
    }

    fn subscripts(&mut self, depth: usize, current: bool) -> Result<Vec<Subscript>> {
        let mut indices = Vec::new();
        loop {
            let start = self.index(depth, current)?;
            let end = if self.take("to") {
                Some(self.index(depth, current)?)
            } else {
                None
            };
            indices.push(Subscript { start, end });
            if !self.take(",") {
                return Ok(indices);
            }
        }
    }

    fn index(&mut self, depth: usize, current: bool) -> Result<Index> {
        // Keep constant positions exact and precomputed, even for long fractions.
        let start = self.rest;
        self.rest = start.strip_prefix(['-', '+']).unwrap_or(start);
        let unsigned = self.number_token();
        let len = unsigned.len() + usize::from(start.starts_with(['-', '+']));
        if len > 0
            && (self.rest.starts_with([',', ']'])
                || self
                    .rest
                    .get(..2)
                    .is_some_and(|s| s.eq_ignore_ascii_case("to")))
        {
            let token = &start[..len];
            let (mantissa, exponent) = token.split_once(['e', 'E']).unwrap_or((token, "0"));
            if mantissa.len() > 38 || !matches!(exponent.parse::<i32>(), Ok(-38..=38)) {
                return exec_err!("numeric subscript exceeds decimal precision");
            }
            let position = cast_utils::parse_decimal::<Decimal128Type>(token, 38, 0)
                .ok()
                .and_then(|n| i32::try_from(n).ok())
                .ok_or_else(|| {
                    exec_datafusion_err!("expected a numeric subscript in integer range")
                })?;
            return Ok(Index::Position(position));
        }
        self.rest = start;
        let outer = std::mem::replace(&mut self.in_subscript, true);
        let expr = self.arithmetic(depth + 1, current, false)?.into_value()?;
        self.in_subscript = outer;
        Ok(Index::Computed(expr))
    }

    fn integer(&mut self) -> Result<i32> {
        let digits = self.rest.strip_prefix(['-', '+']).unwrap_or(self.rest);
        let rest = digits.trim_start_matches(|c: char| c.is_ascii_digit());
        let token = &self.rest[..self.rest.len() - rest.len()];
        let n = token
            .parse()
            .map_err(|_| exec_datafusion_err!("expected a 32-bit integer"))?;
        self.rest = rest.trim_start();
        Ok(n)
    }

    fn levels(&mut self) -> Result<Levels> {
        if !self.take("{") {
            return Ok(Levels::Range(0..=usize::MAX));
        }
        let level = |parser: &mut Self| {
            if parser.take("last") {
                Ok(usize::MAX)
            } else {
                usize::try_from(parser.integer()?)
                    .map_err(|_| exec_datafusion_err!("negative JSONPath depth"))
            }
        };
        let start = level(self)?;
        let end = if self.take("to") { level(self)? } else { start };
        self.expect("}")?;
        if start == usize::MAX && end == usize::MAX {
            Ok(Levels::Leaves)
        } else {
            Ok(Levels::Range(start..=end))
        }
    }

    fn name(&mut self) -> Result<String> {
        if self.rest.starts_with('"') {
            return self.string();
        }
        let end = self
            .rest
            .find(|c| !is_identifier_char(c))
            .unwrap_or(self.rest.len());
        if end == 0 {
            return exec_err!("expected a member name");
        }
        let (name, rest) = self.rest.split_at(end);
        self.rest = rest.trim_start();
        Ok(name.to_string())
    }

    fn string(&mut self) -> Result<String> {
        let mut stream = serde_json::Deserializer::from_str(self.rest).into_iter::<String>();
        let value = stream
            .next()
            .transpose()
            .map_err(|e| exec_datafusion_err!("invalid string literal: {e}"))?
            .ok_or_else(|| exec_datafusion_err!("expected a string literal"))?;
        self.rest = self.rest[stream.byte_offset()..].trim_start();
        Ok(value)
    }
}

fn is_identifier_char(c: char) -> bool {
    c.is_alphanumeric() || c == '_'
}

impl Expression {
    fn into_value(self) -> Result<Self> {
        if matches!(self, Self::Predicate(_)) {
            return exec_err!("expected a value expression");
        }
        Ok(self)
    }

    fn into_predicate(self) -> Result<Predicate> {
        match self {
            Self::Predicate(predicate) => Ok(*predicate),
            _ => exec_err!("expected a predicate"),
        }
    }
}

impl From<Predicate> for Expression {
    fn from(value: Predicate) -> Self {
        Self::Predicate(Box::new(value))
    }
}
