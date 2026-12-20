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

use arrow::compute::kernels::cast_utils;
use arrow::datatypes::Decimal128Type;
use datafusion_common::{Result, exec_datafusion_err, exec_err};
use regex::RegexBuilder;

use crate::scalars::json::json_path_query::{
    Accessor, Comparison, Expression, Index, Levels, Predicate, QueryPath, Source, Subscript,
};

// Limit recursive syntax, not the number of steps in a path or terms in a Boolean chain.
const MAX_NESTING: usize = 16;

/// Parses SQL/JSON expressions with distinct root, filter and subscript scopes.
struct Parser<'a> {
    rest: &'a str,
}

impl QueryPath {
    pub(crate) fn parse(path: &str) -> Result<Self> {
        let mut parser = Parser { rest: path.trim() };
        let strict = parser.take("strict");
        if !strict {
            parser.take("lax");
        }
        let expression = parser
            .expression(0, false)
            .map_err(|e| exec_datafusion_err!("Invalid JSONPath {path:?}: {}", e.message()))?;
        if !parser.rest.is_empty() || matches!(expression, Expression::Literal(_)) {
            return exec_err!("Unsupported JSONPath expression {path:?}");
        }
        Ok(Self { strict, expression })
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
            let path = self.path(depth + 1, current)?;
            self.expect(")")?;
            Predicate::Exists(path)
        } else if self.take("(") {
            let inner = self.expression(depth + 1, current)?.into_predicate()?;
            self.expect(")")?;
            if self.take("is") {
                self.expect("unknown")?;
                Predicate::IsUnknown(Box::new(inner))
            } else {
                inner
            }
        } else if negate {
            return exec_err!("expected a parenthesized predicate or exists after '!'");
        } else {
            let left = self.operand(depth, current)?;
            if self.take("like_regex") {
                Predicate::Regex(left, self.regex()?)
            } else if let Some(op) = self.comparison()? {
                let right = self.operand(depth, current)?;
                if matches!(op, Comparison::StartsWith)
                    && let Expression::Path(_, steps) = &right
                    && !steps.is_empty()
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

    fn operand(&mut self, depth: usize, current: bool) -> Result<Expression> {
        if self.rest.starts_with(['$', '@']) {
            return self.path(depth, current);
        }
        if self.rest.starts_with('"') {
            return Ok(Expression::Literal(
                jsonb::Value::from(self.string()?).to_vec().into(),
            ));
        }
        jsonb::parse_owned_jsonb_standard_mode(self.scalar_token().as_bytes())
            .map(Expression::Literal)
            .map_err(|_| exec_datafusion_err!("expected a path or JSON scalar"))
    }

    fn scalar_token(&mut self) -> &str {
        let end = self
            .rest
            .find(|c: char| !c.is_ascii_alphanumeric() && !matches!(c, '.' | '-' | '+'))
            .unwrap_or(self.rest.len());
        let (literal, rest) = self.rest.split_at(end);
        self.rest = rest.trim_start();
        literal
    }

    fn path(&mut self, depth: usize, current: bool) -> Result<Expression> {
        if depth > MAX_NESTING {
            return exec_err!("JSONPath nesting exceeds {MAX_NESTING}");
        }
        let source = if let Some(rest) = self.rest.strip_prefix('$') {
            self.rest = rest;
            if rest.starts_with('"') || rest.starts_with(is_identifier_char) {
                Source::Variable(self.name()?)
            } else {
                self.rest = rest.trim_start();
                Source::Root
            }
        } else if current && self.take("@") {
            Source::Current
        } else {
            return exec_err!("expected a path");
        };
        let mut steps = Vec::new();
        loop {
            let step = if self.take(".**") {
                Accessor::Descendants(self.levels()?)
            } else if self.take(".") {
                Accessor::Member(if self.take("*") {
                    None
                } else {
                    Some(self.name()?)
                })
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
        Ok(Expression::Path(source, steps))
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
        if self.take("last") {
            let offset = if self.take("-") {
                -i64::from(self.integer()?)
            } else if self.take("+") {
                i64::from(self.integer()?)
            } else {
                0
            };
            Ok(Index::Last(offset))
        } else if self.rest.starts_with(['$', '@']) {
            self.path(depth + 1, current).map(Index::Path)
        } else {
            // Bound the mantissa and exponent before Arrow's fixed-width decimal
            // arithmetic. Scale zero truncates without first rounding through f64.
            let token = self.scalar_token();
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
            Ok(Index::Position(position))
        }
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
