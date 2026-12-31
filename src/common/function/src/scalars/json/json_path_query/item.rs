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

use jsonb::core::JsonbItemType;
use jsonb::{Number, OwnedJsonb, RawJsonb, Value};
use rust_decimal::{Decimal, RoundingStrategy};

use crate::scalars::json::json_path_query::{
    EvalResult, Evaluation, Expression, Lineage, PathError, Scope, StructuralSnafu,
};

/// SQL/JSON item methods supported by the binary evaluator.
#[derive(Clone, Copy)]
pub(crate) enum Method {
    Type,
    Size,
    KeyValue,
    Boolean,
    String,
    Abs,
    Ceiling,
    Floor,
    Integer,
    Bigint,
    Double,
    Number,
    Decimal { precision: u32, scale: u32 },
}

/// Binary arithmetic operations in order of increasing precedence.
#[derive(Clone, Copy)]
pub(crate) enum Operator {
    Add,
    Subtract,
    Multiply,
    Divide,
    Remainder,
}

const INVALID_NUMBER: PathError = PathError::Item {
    reason: "expected a finite number in decimal range",
};
const OVERFLOW: PathError = PathError::Item {
    reason: "numeric result out of range",
};

/// Parses a decimal literal without passing through a floating point value.
pub(crate) fn literal(text: &str) -> Option<OwnedJsonb> {
    parse_decimal(text).map(encode)
}

fn parse_decimal(text: &str) -> Option<Decimal> {
    let text = text.trim();
    if text.contains(['e', 'E']) {
        Decimal::from_scientific(text).ok()
    } else {
        Decimal::from_str_exact(text).ok()
    }
}

fn decimal(number: Number) -> Option<Decimal> {
    match number {
        Number::Int64(n) => Some(n.into()),
        Number::UInt64(n) => Some(n.into()),
        // Use the shortest round-tripping decimal for a stored float. In particular,
        // don't propagate binary representation noise into decimal arithmetic.
        Number::Float64(n) => parse_decimal(&n.to_string()),
        Number::Decimal64(n) => {
            Decimal::try_from_i128_with_scale(n.value.into(), n.scale.into()).ok()
        }
        Number::Decimal128(n) => Decimal::try_from_i128_with_scale(n.value, n.scale.into()).ok(),
        Number::Decimal256(n) => {
            Decimal::try_from_i128_with_scale(n.value.try_into().ok()?, n.scale.into()).ok()
        }
    }
}

fn encode(value: Decimal) -> OwnedJsonb {
    let value = value.normalize();
    let n = value.mantissa();
    let number = if value.scale() == 0
        && let Ok(i) = i64::try_from(n)
    {
        Number::Int64(i)
    } else if value.scale() == 0
        && let Ok(i) = u64::try_from(n)
    {
        Number::UInt64(i)
    } else {
        Number::Decimal128(jsonb::Decimal128 {
            value: n,
            scale: value.scale() as u8,
        })
    };
    Value::Number(number).to_vec().into()
}

/// Applies one unary sign after the operand has been unwrapped.
pub(crate) fn sign(item: &mut OwnedJsonb, negative: bool) -> EvalResult<()> {
    let value = item
        .as_raw()
        .as_number()?
        .and_then(decimal)
        .ok_or(INVALID_NUMBER)?;
    if negative {
        *item = encode(-value);
    }
    Ok(())
}

impl Evaluation<'_> {
    /// Unary signs apply to every numeric item; an empty operand stays empty.
    pub(crate) fn unary(
        &mut self,
        negative: bool,
        expr: &Expression,
        scope: Scope<'_>,
    ) -> EvalResult<Vec<OwnedJsonb>> {
        let mut items = self.operands(expr, scope)?;
        self.charge(items.len())?;
        for item in &mut items {
            sign(item, negative)?;
        }
        Ok(items)
    }

    /// Binary arithmetic requires exactly one number on each side.
    pub(crate) fn arithmetic(
        &mut self,
        first: &Expression,
        rest: &[(Operator, Expression)],
        scope: Scope<'_>,
    ) -> EvalResult<Vec<OwnedJsonb>> {
        self.charge(rest.len())?;
        let mut result = self.single_number(first, scope)?;
        for (op, expr) in rest {
            let right = self.single_number(expr, scope)?;
            result = match op {
                Operator::Add => result.checked_add(right),
                Operator::Subtract => result.checked_sub(right),
                Operator::Multiply => result.checked_mul(right),
                Operator::Divide | Operator::Remainder if right.is_zero() => {
                    return Err(PathError::Item {
                        reason: "division by zero",
                    });
                }
                Operator::Divide => result.checked_div(right),
                Operator::Remainder => result.checked_rem(right),
            }
            .ok_or(OVERFLOW)?;
        }
        Ok(vec![encode(result)])
    }

    fn single_number(&mut self, expr: &Expression, scope: Scope<'_>) -> EvalResult<Decimal> {
        let items = self.operands(expr, scope)?;
        let [item] = items.as_slice() else {
            return Err(PathError::Item {
                reason: "arithmetic requires a single numeric operand",
            });
        };
        item.as_raw()
            .as_number()?
            .and_then(decimal)
            .ok_or(INVALID_NUMBER)
    }

    /// Emit one object per member, keeping the original binary value intact.
    pub(super) fn key_value(
        &mut self,
        item: RawJsonb<'_>,
        out: &mut Vec<OwnedJsonb>,
        lineage: &mut Lineage,
    ) -> EvalResult<()> {
        let mut entries = item.object_each()?.ok_or(PathError::Item {
            reason: "keyvalue() requires an object",
        })?;
        self.charge(entries.len() + item.len() / 64)?;
        // PostgreSQL JSONB enumerates keys by byte length, then byte order.
        entries.sort_unstable_by(|(a, _), (b, _)| a.len().cmp(&b.len()).then_with(|| a.cmp(b)));
        let id = jsonb::to_owned_jsonb(&lineage.parent)?;
        let ids = self
            .identities
            .as_mut()
            .ok_or(jsonb::Error::InvalidJsonPath)?;
        for (key, value) in entries {
            let key = jsonb::to_owned_jsonb(&key)?;
            out.push(OwnedJsonb::build_object([
                ("id", id.as_raw()),
                ("key", key.as_raw()),
                ("value", value.as_raw()),
            ])?);
            // The pair itself is a new object, even for repeated selections.
            lineage.children.push(ids.generated());
        }
        Ok(())
    }

    /// Unlike conversion methods, type and size inspect the input itself in both modes.
    pub(crate) fn method(
        &mut self,
        method: Method,
        item: RawJsonb<'_>,
        scope: Scope<'_>,
        out: &mut Vec<OwnedJsonb>,
    ) -> EvalResult<()> {
        match method {
            Method::Type => {
                let name = match item.jsonb_item_type()? {
                    JsonbItemType::Null => "null",
                    JsonbItemType::Boolean => "boolean",
                    JsonbItemType::Number => "number",
                    JsonbItemType::String => "string",
                    JsonbItemType::Array(_) => "array",
                    JsonbItemType::Object(_) => "object",
                    JsonbItemType::Extension => return Err(jsonb::Error::InvalidJsonb.into()),
                };
                out.push(Value::from(name).to_vec().into());
            }
            Method::Size => {
                let len = match item.array_length()? {
                    Some(n) => n,
                    None if !self.strict => 1,
                    None if scope.descended => return Ok(()),
                    None => {
                        return StructuralSnafu {
                            reason: "size() requires an array",
                        }
                        .fail();
                    }
                };
                out.push(jsonb::to_owned_jsonb(&len)?);
            }
            _ => out.push(method.convert(item)?),
        }
        Ok(())
    }
}

/// PostgreSQL accepts unambiguous prefixes, but not `o` (on/off) or
/// surrounding whitespace in a JSON string.
fn boolean_text(text: &str) -> Option<bool> {
    if text.is_empty() || text.eq_ignore_ascii_case("o") {
        return None;
    }
    let matches = |word: &str| {
        word.get(..text.len())
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(text))
    };
    if text == "1" || matches("true") || matches("yes") || matches("on") {
        Some(true)
    } else if text == "0" || matches("false") || matches("no") || matches("off") {
        Some(false)
    } else {
        None
    }
}

impl Method {
    fn convert(self, item: RawJsonb<'_>) -> EvalResult<OwnedJsonb> {
        let number = item.as_number()?;
        let converted = match self {
            Self::Boolean => {
                // PostgreSQL parses the numeric spelling as int4, without the
                // rounding performed by .integer(). Strings use Boolean syntax.
                let value = if let Some(b) = item.as_bool()? {
                    Some(b)
                } else if let Some(n) = number {
                    n.to_string().parse::<i32>().ok().map(|v| v != 0)
                } else {
                    item.as_str()?.and_then(|s| boolean_text(&s))
                }
                .ok_or(PathError::Item {
                    reason: "invalid input for boolean()",
                })?;
                return Ok(jsonb::to_owned_jsonb(&value)?);
            }
            Self::String => {
                if item.is_string()? {
                    return Ok(item.to_owned());
                }
                // Format the number directly; serde_json rounds binary decimals via f64.
                let text = if let Some(n) = number {
                    n.to_string()
                } else if let Some(b) = item.as_bool()? {
                    b.to_string()
                } else {
                    return Err(PathError::Item {
                        reason: "string() requires a string, Boolean or number",
                    });
                };
                return Ok(Value::from(text.as_str()).to_vec().into());
            }
            Self::Integer | Self::Bigint => {
                // PostgreSQL rounds numeric inputs, but strings must be integer syntax.
                let n = if let Some(n) = number {
                    n.to_i64()
                } else {
                    item.as_str()?.and_then(|s| s.trim().parse::<i64>().ok())
                }
                .ok_or(PathError::Item {
                    reason: "invalid or out-of-range integer",
                })?;
                if matches!(self, Self::Integer) && i32::try_from(n).is_err() {
                    return Err(OVERFLOW);
                }
                Decimal::from(n)
            }
            Self::Double => {
                if let Some(n) = number
                    && n.as_f64().is_finite()
                {
                    return Ok(item.to_owned());
                }
                let n = item
                    .as_str()?
                    .and_then(|s| s.trim().parse::<f64>().ok())
                    .filter(|v| v.is_finite())
                    .ok_or(INVALID_NUMBER)?;
                return Ok(Value::Number(Number::Float64(n)).to_vec().into());
            }
            Self::Number | Self::Decimal { .. } => {
                let n = if let Some(n) = number {
                    decimal(n)
                } else {
                    item.as_str()?.and_then(|s| parse_decimal(&s))
                }
                .ok_or(INVALID_NUMBER)?;
                if let Self::Decimal { precision, scale } = self {
                    let rounded =
                        n.round_dp_with_strategy(scale, RoundingStrategy::MidpointAwayFromZero);
                    if rounded.abs()
                        >= Decimal::from_i128_with_scale(10_i128.pow(precision - scale), 0)
                    {
                        return Err(OVERFLOW);
                    }
                    rounded
                } else {
                    n
                }
            }
            Self::Abs => number.and_then(decimal).ok_or(INVALID_NUMBER)?.abs(),
            Self::Ceiling => number.and_then(decimal).ok_or(INVALID_NUMBER)?.ceil(),
            Self::Floor => number.and_then(decimal).ok_or(INVALID_NUMBER)?.floor(),
            Self::Type | Self::Size | Self::KeyValue => {
                return Err(jsonb::Error::InvalidJsonPath.into());
            }
        };
        Ok(encode(converted))
    }
}
