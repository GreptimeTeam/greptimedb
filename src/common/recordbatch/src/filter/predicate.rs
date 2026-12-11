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

//! Predicate recognition, execution, and lazily compiled regular expressions.

use std::collections::HashSet;
use std::fmt;
#[cfg(test)]
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use datafusion::logical_expr::{Expr, Operator};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{
    Column as PhysicalColumn, InListExpr, Literal as PhysicalLiteral,
};
use datafusion_common::ScalarValue;
use datafusion_common::arrow::array::{ArrayRef, Datum, Scalar};
use datafusion_common::arrow::buffer::BooleanBuffer;
use datafusion_common::arrow::compute::kernels::cmp;
use datafusion_common::cast::as_string_array;
use datatypes::arrow::array::{
    Array, ArrayAccessor, ArrayData, AsArray, BooleanArray, BooleanBufferBuilder, DictionaryArray,
    RecordBatch, StringArrayType,
};
use datatypes::arrow::compute::take;
use datatypes::arrow::datatypes::{DataType, Field, Schema, UInt32Type};
use datatypes::arrow::error::ArrowError;
use datatypes::compute::or_kleene;
use regex_automata::Input;
use regex_automata::meta;
use regex_automata::util::pool::{Pool, PoolGuard};
use snafu::ResultExt;

use crate::error::{ArrowComputeSnafu, Result, UnsupportedOperationSnafu};

#[derive(Debug, Clone)]
pub(crate) enum SimplePredicate {
    Comparison {
        literal: Scalar<ArrayRef>,
        op: Operator,
        regex: Option<Arc<CompiledRegex>>,
        regex_negative: bool,
    },
    OrEqChain(EqChain),
    IsNull {
        negated: bool,
    },
    Constant(Option<bool>),
    And(Box<Self>, Box<Self>),
    Or(Box<Self>, Box<Self>),
}

impl SimplePredicate {
    pub(crate) fn try_new(expr: &Expr, column_type: Option<&DataType>) -> Option<Self> {
        match expr {
            Expr::BinaryExpr(binary) if matches!(binary.op, Operator::And | Operator::Or) => {
                let left = Self::try_new(&binary.left, column_type)?;
                let right = Self::try_new(&binary.right, column_type)?;
                if binary.op == Operator::And {
                    return Some(Self::And(Box::new(left), Box::new(right)));
                }
                // Preserve the encoded-key IN-list fast path for pure equality disjunctions.
                if let (Some(mut lhs), Some(rhs)) =
                    (left.equality_literals(), right.equality_literals())
                {
                    lhs.extend(rhs);
                    let merged = EqChain::new(lhs, column_type);
                    // A member that cannot join a set must not cost an admitted child its set:
                    // keep the disjunction so each side keeps its own evaluation.
                    if merged.has_membership() || !(left.has_membership() || right.has_membership())
                    {
                        return Some(Self::OrEqChain(merged));
                    }
                }
                Some(Self::Or(Box::new(left), Box::new(right)))
            }
            Expr::BinaryExpr(binary) => {
                let mut op = binary.op;
                if !matches!(
                    op,
                    Operator::Eq
                        | Operator::NotEq
                        | Operator::Lt
                        | Operator::LtEq
                        | Operator::Gt
                        | Operator::GtEq
                        | Operator::RegexMatch
                        | Operator::RegexIMatch
                        | Operator::RegexNotMatch
                        | Operator::RegexNotIMatch
                ) {
                    return None;
                }
                let literal = if let Expr::Literal(literal, _) = &*binary.right {
                    Self::check_column(&binary.left, column_type)?;
                    literal
                } else if let Expr::Literal(literal, _) = &*binary.left {
                    Self::check_column(&binary.right, column_type)?;
                    op = op.swap()?;
                    literal
                } else {
                    return None;
                };
                let (regex, regex_negative) = Self::maybe_build_regex(op, literal).ok()?;
                Some(Self::Comparison {
                    literal: Self::literal_scalar(literal)?,
                    op,
                    regex,
                    regex_negative,
                })
            }
            Expr::InList(in_list) if !in_list.negated => {
                return None; // TEMP: emulate main, which has no InList arm.
                #[allow(unreachable_code)]
                Self::check_column(&in_list.expr, column_type)?;
                let mut literals = Vec::with_capacity(in_list.list.len());
                for member in &in_list.list {
                    let Expr::Literal(literal, _) = member else {
                        return None;
                    };
                    literals.push(Self::literal_scalar(literal)?);
                }
                if literals.is_empty() {
                    return None;
                }
                // A recognized `InList` must beat the hash set DataFusion already evaluates: only
                // lower the list when its literals have an exact membership set. Otherwise leave
                // the hash `InListExpr` in place instead of comparing once per member here.
                //
                // This is also where a float list is declined: this evaluator normalizes signed
                // zero before comparing, so `-0.0` and `+0.0` are equal here, while DataFusion's
                // float filter compares `to_bits()`. A `NULL` literal is declined for a different
                // reason: it leaves unmatched rows `NULL` rather than `false`.
                let chain = EqChain::with_membership(literals, column_type)?;
                // With a resolved column type the set must be able to answer for that column, or
                // the chain would fall through to comparisons of mismatched types.
                if let Some(column_type) = column_type
                    && !chain.accepts_column(column_type)
                {
                    return None;
                }
                Some(Self::OrEqChain(chain))
            }
            Expr::IsNull(column) | Expr::IsNotNull(column) => {
                Self::check_column(column, column_type)?;
                Some(Self::IsNull {
                    negated: matches!(expr, Expr::IsNotNull(_)),
                })
            }
            Expr::Literal(ScalarValue::Boolean(value), _) => Some(Self::Constant(*value)),
            _ => None,
        }
    }

    fn check_column(expr: &Expr, column_type: Option<&DataType>) -> Option<()> {
        match expr {
            Expr::Column(_) => Some(()),
            Expr::Cast(cast) if cast.field.data_type() == &DataType::Utf8 => {
                let Expr::Column(_) = &*cast.expr else {
                    return None;
                };
                match column_type? {
                    DataType::Utf8 => Some(()),
                    DataType::Dictionary(key, value)
                        if **key == DataType::UInt32 && **value == DataType::Utf8 =>
                    {
                        Some(())
                    }
                    _ => None,
                }
            }
            _ => None,
        }
    }

    fn literal_scalar(literal: &ScalarValue) -> Option<Scalar<ArrayRef>> {
        datafusion_common::utils::normalize_float_zero_scalar(literal.clone())
            .to_scalar()
            .ok()
    }

    /// Whether this predicate can already answer its rows from a membership set.
    fn has_membership(&self) -> bool {
        matches!(self, Self::OrEqChain(chain) if chain.has_membership())
    }

    /// The equality literals of a pure equality subtree, looking through retained `Or` nodes.
    ///
    /// Unlike [`Self::equality_literals`] this one recurses, so the primary-key codec can still
    /// compare encoded keys for a disjunction kept as an `Or`. It is deliberately not used by the
    /// `Or` merge in [`Self::try_new`]: an ancestor that flattened through a retained node would
    /// discard the membership set that node keeps, which is exactly why this shape is retained.
    pub(crate) fn equality_literals_recursive(&self) -> Option<Vec<Scalar<ArrayRef>>> {
        match self {
            Self::Comparison {
                literal,
                op: Operator::Eq,
                ..
            } => Some(vec![literal.clone()]),
            Self::OrEqChain(chain) => Some(chain.literals().to_vec()),
            Self::Or(left, right) => {
                let mut literals = left.equality_literals_recursive()?;
                literals.extend(right.equality_literals_recursive()?);
                Some(literals)
            }
            _ => None,
        }
    }

    /// The literals a disjunction merge may flatten, without looking through a retained `Or`.
    fn equality_literals(&self) -> Option<Vec<Scalar<ArrayRef>>> {
        match self {
            Self::Comparison {
                literal,
                op: Operator::Eq,
                ..
            } => Some(vec![literal.clone()]),
            Self::OrEqChain(chain) => Some(chain.literals().to_vec()),
            _ => None,
        }
    }

    pub(crate) fn evaluate(&self, input: &impl Datum, len: usize) -> Result<BooleanArray> {
        match self {
            Self::Comparison {
                literal,
                op,
                regex,
                regex_negative,
            } => match op {
                Operator::Eq => cmp::eq(input, literal),
                Operator::NotEq => cmp::neq(input, literal),
                Operator::Lt => cmp::lt(input, literal),
                Operator::LtEq => cmp::lt_eq(input, literal),
                Operator::Gt => cmp::gt(input, literal),
                Operator::GtEq => cmp::gt_eq(input, literal),
                Operator::RegexMatch
                | Operator::RegexIMatch
                | Operator::RegexNotMatch
                | Operator::RegexNotIMatch => {
                    Self::regex_match(input, regex.as_deref(), *regex_negative)
                }
                _ => {
                    return UnsupportedOperationSnafu {
                        reason: format!("{op:?}"),
                    }
                    .fail();
                }
            }
            .context(ArrowComputeSnafu),
            Self::OrEqChain(chain) => chain.evaluate(input, len),
            Self::IsNull { negated } => {
                let values = match input.get().0.logical_nulls() {
                    Some(nulls) if *negated => nulls.inner().clone(),
                    Some(nulls) => !nulls.inner(),
                    None if *negated => BooleanBuffer::new_set(len),
                    None => BooleanBuffer::new_unset(len),
                };
                Ok(BooleanArray::new(values, None))
            }
            Self::Constant(value) => Ok(BooleanArray::from(vec![*value; len])),
            Self::And(left, right) => datatypes::compute::and_kleene(
                &left.evaluate(input, len)?,
                &right.evaluate(input, len)?,
            )
            .context(ArrowComputeSnafu),
            Self::Or(left, right) => {
                or_kleene(&left.evaluate(input, len)?, &right.evaluate(input, len)?)
                    .context(ArrowComputeSnafu)
            }
        }
    }

    /// Builds a regex pattern from a scalar value and operator.
    /// Returns the `(regex, negative)` and if successful.
    ///
    /// Returns `Err` if
    /// - the value is not a string
    ///
    /// The regex is `None` if
    /// - the operator is not a regex operator
    /// - the pattern is empty
    ///
    /// A non-empty pattern is stored without compiling. The first evaluation compiles it and
    /// initializes its cache pool; pruning can construct the evaluator without paying that cost.
    fn maybe_build_regex(
        operator: Operator,
        value: &ScalarValue,
    ) -> Result<(Option<Arc<CompiledRegex>>, bool), ArrowError> {
        let (ignore_case, negative) = match operator {
            Operator::RegexMatch => (false, false),
            Operator::RegexIMatch => (true, false),
            Operator::RegexNotMatch => (false, true),
            Operator::RegexNotIMatch => (true, true),
            _ => return Ok((None, false)),
        };
        let flag = if ignore_case { Some("i") } else { None };
        let regex = value
            .try_as_str()
            .ok_or_else(|| ArrowError::CastError(format!("Cannot cast {:?} to str", value)))?
            .ok_or_else(|| ArrowError::CastError("Regex should not be null".to_string()))?;
        let pattern = match flag {
            Some(flag) => format!("(?{flag}){regex}"),
            None => regex.to_string(),
        };
        if pattern.is_empty() {
            Ok((None, negative))
        } else {
            CompiledRegex::new(&pattern).map(|regex| (Some(Arc::new(regex)), negative))
        }
    }

    fn regex_match(
        input: &impl Datum,
        regex: Option<&CompiledRegex>,
        negative: bool,
    ) -> std::result::Result<BooleanArray, ArrowError> {
        let array = input.get().0;

        // Try to cast to StringArray first
        if let Ok(string_array) = as_string_array(array) {
            let mut result = regexp_is_match_scalar(string_array, regex)?;
            if negative {
                result = datatypes::compute::not(&result)?;
            }
            return Ok(result);
        }

        // Try to cast to StringDictionaryArray
        if let Some(dict_array) = array.as_any().downcast_ref::<DictionaryArray<UInt32Type>>() {
            let mut result = regexp_is_match_dictionary(dict_array, regex)?;
            if negative {
                result = datatypes::compute::not(&result)?;
            }
            return Ok(result);
        }

        Err(ArrowError::CastError(format!(
            "Cannot cast {:?} to StringArray or StringDictionaryArray",
            array.data_type()
        )))
    }
}

/// An equality chain on one column, evaluated as the disjunction of its literals.
///
/// Batches go through the `InListExpr` DataFusion builds, which is constructed once here for the
/// resolved column type and answers a dictionary column through its value hash set. A chain without
/// a column type, or whose set could not be built, keeps the per-literal comparison. Singles
/// (metadata pruning, one primary key at a time) use the literal hash sets instead of a one-row
/// batch.
#[derive(Debug, Clone)]
pub(crate) struct EqChain {
    literals: Vec<Scalar<ArrayRef>>,
    membership: Option<EqMembership>,
    in_list: Option<InList>,
}

/// The batch evaluator of a chain, built once per predicate.
#[derive(Debug, Clone)]
struct InList {
    expr: Arc<dyn PhysicalExpr>,
    schema: Arc<Schema>,
}

impl EqChain {
    /// Builds a chain whose literals may have no exact membership set, which keeps the per-literal
    /// comparison. An explicit `OR` of equalities is already evaluated here, so it stays.
    pub(crate) fn new(literals: Vec<Scalar<ArrayRef>>, column_type: Option<&DataType>) -> Self {
        let membership = EqMembership::try_new(&literals);
        let in_list = match (&membership, column_type) {
            // The expression works on the logical value type; a dictionary batch is gathered
            // through its keys here, so DataFusion never sees the dictionary indirection.
            (Some(membership), Some(column_type)) if membership.accepts(column_type) => {
                Self::build_in_list(&literals, &membership.value_type)
            }
            _ => None,
        };
        Self {
            literals,
            membership,
            in_list,
        }
    }

    /// Builds a chain only when its literals have an exact membership set.
    pub(crate) fn with_membership(
        literals: Vec<Scalar<ArrayRef>>,
        column_type: Option<&DataType>,
    ) -> Option<Self> {
        let chain = Self::new(literals, column_type);
        chain.membership.as_ref()?;
        Some(chain)
    }

    /// Builds the `InListExpr` DataFusion evaluates batches of this chain with.
    ///
    /// The column type is the resolved one, so the expression can pick its static filter (a
    /// dictionary column filters its value hash set) once instead of per batch.
    fn build_in_list(literals: &[Scalar<ArrayRef>], column_type: &DataType) -> Option<InList> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            IN_LIST_COLUMN,
            column_type.clone(),
            true,
        )]));
        let list = literals
            .iter()
            .map(|literal| {
                let value = ScalarValue::try_from_array(literal.get().0, 0).ok()?;
                Some(Arc::new(PhysicalLiteral::new(value)) as Arc<dyn PhysicalExpr>)
            })
            .collect::<Option<Vec<_>>>()?;
        let column = Arc::new(PhysicalColumn::new(IN_LIST_COLUMN, 0));
        let expr = InListExpr::try_new(column, list, false, &schema).ok()?;
        Some(InList {
            expr: Arc::new(expr),
            schema,
        })
    }

    pub(crate) fn literals(&self) -> &[Scalar<ArrayRef>] {
        &self.literals
    }

    pub(crate) fn has_membership(&self) -> bool {
        self.membership.is_some()
    }

    #[cfg(test)]
    pub(crate) fn has_in_list(&self) -> bool {
        self.in_list.is_some()
    }

    #[cfg(test)]
    pub(crate) fn in_list_accepts(&self, data_type: &DataType) -> bool {
        self.in_list
            .as_ref()
            .is_some_and(|in_list| in_list.accepts(data_type))
    }

    /// Whether the set can answer for a column of `column_type`, directly or through the supported
    /// dictionary wrapper. `true` for a chain with no set, which never probes.
    fn accepts_column(&self, column_type: &DataType) -> bool {
        self.membership
            .as_ref()
            .is_none_or(|membership| membership.accepts(column_type))
    }

    fn evaluate(&self, input: &impl Datum, len: usize) -> Result<BooleanArray> {
        debug_assert!(
            !self.literals.is_empty(),
            "an equality chain is never empty"
        );
        let array = input.get().0;
        if len == 1 {
            // One value: a hash probe beats building a one-row batch for `InListExpr`.
            if let Some(membership) = &self.membership
                && let Some(matched) = membership.probe_single(array)
            {
                return Ok(matched);
            }
        } else if let Some(in_list) = &self.in_list
            && in_list.accepts(array.data_type())
        {
            return in_list.evaluate(array, len);
        }

        // The reference semantics: `NULL` propagates through every comparison and stays `NULL`
        // for rows no literal matches.
        let mut result = BooleanArray::from(vec![false; len]);
        for literal in &self.literals {
            let rhs = cmp::eq(input, literal).context(ArrowComputeSnafu)?;
            result = or_kleene(&result, &rhs).context(ArrowComputeSnafu)?;
        }
        Ok(result)
    }
}

/// Column name of the one-column batch the `InListExpr` is evaluated on.
const IN_LIST_COLUMN: &str = "value";

impl InList {
    /// Whether a batch of `data_type` can be evaluated by this expression.
    ///
    /// A dictionary batch holds the expression's value type, so it is evaluated through its value
    /// array instead of falling back to one comparison per literal.
    fn accepts(&self, data_type: &DataType) -> bool {
        if data_type == self.schema.field(0).data_type() {
            return true;
        }
        match data_type {
            DataType::Dictionary(_, value_type) => {
                value_type.as_ref() == self.schema.field(0).data_type()
            }
            _ => false,
        }
    }

    fn evaluate(&self, array: &dyn Array, len: usize) -> Result<BooleanArray> {
        let DataType::Dictionary(..) = array.data_type() else {
            return self.evaluate_values(array.slice(0, len), len);
        };
        // A tag column arrives dictionary encoded: mask the distinct values once, then gather that
        // mask through the keys. `take` carries a `NULL` key and a `NULL` value through as `NULL`.
        let dictionary = array.as_any_dictionary();
        let values = dictionary.values();
        let mask = self.evaluate_values(values.clone(), values.len())?;
        let gathered = take(&mask, dictionary.keys(), None).context(ArrowComputeSnafu)?;
        let gathered = gathered
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| ArrowError::CastError(format!("take gave {:?}", gathered.data_type())))
            .context(ArrowComputeSnafu)?;
        Ok(gathered.clone())
    }

    /// Evaluates the expression on a batch of the expression's own value type.
    fn evaluate_values(&self, array: ArrayRef, len: usize) -> Result<BooleanArray> {
        let batch =
            RecordBatch::try_new(self.schema.clone(), vec![array]).context(ArrowComputeSnafu)?;
        let matched = self
            .expr
            .evaluate(&batch)
            .map_err(datafusion_error_to_arrow)
            .context(ArrowComputeSnafu)?
            .into_array(len)
            .map_err(datafusion_error_to_arrow)
            .context(ArrowComputeSnafu)?;
        let matched = matched
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| ArrowError::CastError(format!("InList gave {:?}", matched.data_type())))
            .context(ArrowComputeSnafu)?;
        Ok(matched.clone())
    }
}

fn datafusion_error_to_arrow(error: datafusion_common::DataFusionError) -> ArrowError {
    ArrowError::ComputeError(error.to_string())
}

/// Membership structure for an equality chain over a type whose equality is exact set membership.
///
/// The sets answer single values, which metadata pruning and the primary-key codec evaluate one at a
/// time. Batches are DataFusion's job ([`InListExpr`]), so nothing here re-implements array hashing.
/// Floats are absent on purpose: this evaluator normalizes signed zero before comparing, so `-0.0`
/// and `+0.0` are equal here, while DataFusion's float filter compares `to_bits()`; those chains
/// keep the per-literal comparison.
#[derive(Debug, Clone)]
struct EqMembership {
    /// The value type the set holds, taken from the literals; a dictionary column matches it through
    /// the dictionary's value type.
    value_type: DataType,
    values: EqValues,
}

#[derive(Debug, Clone)]
enum EqValues {
    Str(HashSet<String>),
    Int(HashSet<i128>),
    Bool(HashSet<bool>),
}

impl EqMembership {
    /// Builds the set from the literals alone, or `None` when they have no exact set.
    ///
    /// Every literal must be a non-`NULL` scalar holding exactly one value, and all of them must
    /// share one value type; a dictionary literal contributes its value. A `NULL` literal makes
    /// every row no other literal matches `NULL` rather than `false`, which a gathered mask cannot
    /// express, so such a chain keeps the per-literal comparison.
    fn try_new(literals: &[Scalar<ArrayRef>]) -> Option<Self> {
        let literals = literals
            .iter()
            .map(literal_value)
            .collect::<Option<Vec<_>>>()?;
        let value_type = literals.first()?.data_type().clone();
        if literals
            .iter()
            .any(|literal| literal.data_type() != value_type)
        {
            return None;
        }
        let values = match &value_type {
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
                let mut set = HashSet::with_capacity(literals.len());
                for literal in &literals {
                    set.insert(literal_str(literal)?);
                }
                EqValues::Str(set)
            }
            DataType::Boolean => {
                let mut set = HashSet::with_capacity(literals.len());
                for literal in &literals {
                    set.insert(literal_bool(literal)?);
                }
                EqValues::Bool(set)
            }
            _ => {
                let mut set = HashSet::with_capacity(literals.len());
                for literal in &literals {
                    set.insert(scalar_int(literal)??);
                }
                EqValues::Int(set)
            }
        };
        Some(Self { value_type, values })
    }

    /// The type whose values a column of `data_type` holds.
    fn value_type_of(data_type: &DataType) -> &DataType {
        match data_type {
            DataType::Dictionary(_, value_type) => value_type,
            data_type => data_type,
        }
    }

    /// Whether a column of `column_type` can be probed against this set.
    fn accepts(&self, column_type: &DataType) -> bool {
        Self::value_type_of(column_type) == &self.value_type
    }

    /// Probes one value, or `None` when it is not of the set's value type.
    ///
    /// `Some(None)` is a `NULL` value of the set's type, which the comparison yields as `NULL`. The
    /// type is checked first: Arrow rejects a comparison of different types before it looks at
    /// nulls, so a `NULL` of another type must reach the same rejection instead of becoming a
    /// non-match.
    fn contains(&self, value: &ScalarValue) -> Option<Option<bool>> {
        let value = match value {
            ScalarValue::Dictionary(_, value) => value.as_ref(),
            value => value,
        };
        if value.data_type() != self.value_type {
            return None;
        }
        if value.is_null() {
            return Some(None);
        }
        let matched = match &self.values {
            EqValues::Str(set) => match value {
                ScalarValue::Utf8(value)
                | ScalarValue::LargeUtf8(value)
                | ScalarValue::Utf8View(value) => {
                    value.as_ref().map(|value| set.contains(value.as_str()))
                }
                _ => return None,
            },
            EqValues::Bool(set) => match value {
                ScalarValue::Boolean(value) => value.map(|value| set.contains(&value)),
                _ => return None,
            },
            EqValues::Int(set) => scalar_int(value)?.map(|value| set.contains(&value)),
        };
        Some(matched)
    }

    /// Probes one row, or `None` when the value is not of the set's value type.
    fn probe_single(&self, array: &dyn Array) -> Option<BooleanArray> {
        let value = ScalarValue::try_from_array(array, 0).ok()?;
        let matched = self.contains(&value)?;
        Some(BooleanArray::from(vec![matched]))
    }
}

/// Returns the literal's single value, unwrapping a dictionary literal, or `None` when it is `NULL`
/// or holds more than one value.
fn literal_value(literal: &Scalar<ArrayRef>) -> Option<ScalarValue> {
    let array = literal.get().0;
    if array.len() != 1 || array.is_null(0) {
        return None;
    }
    let value = ScalarValue::try_from_array(array, 0).ok()?;
    let value = match value {
        ScalarValue::Dictionary(_, value) => *value,
        value => value,
    };
    (!value.is_null()).then_some(value)
}

fn literal_str(value: &ScalarValue) -> Option<String> {
    match value {
        ScalarValue::Utf8(value) | ScalarValue::LargeUtf8(value) | ScalarValue::Utf8View(value) => {
            value.clone()
        }
        _ => None,
    }
}

fn literal_bool(value: &ScalarValue) -> Option<bool> {
    match value {
        ScalarValue::Boolean(value) => *value,
        _ => None,
    }
}

/// Widens an integer-like value to `i128`, or `None` for a `NULL` of that type. The outer `None`
/// means the value is not an integer-like scalar at all.
///
/// Every listed Arrow type compares by integer value, so a widened key preserves equality.
fn scalar_int(value: &ScalarValue) -> Option<Option<i128>> {
    Some(match value {
        ScalarValue::Int8(value) => value.map(i128::from),
        ScalarValue::Int16(value) => value.map(i128::from),
        ScalarValue::Int32(value) => value.map(i128::from),
        ScalarValue::Int64(value) => value.map(i128::from),
        ScalarValue::UInt8(value) => value.map(i128::from),
        ScalarValue::UInt16(value) => value.map(i128::from),
        ScalarValue::UInt32(value) => value.map(i128::from),
        ScalarValue::UInt64(value) => value.map(i128::from),
        ScalarValue::Date32(value) => value.map(i128::from),
        ScalarValue::Date64(value) => value.map(i128::from),
        ScalarValue::TimestampSecond(value, _) => value.map(i128::from),
        ScalarValue::TimestampMillisecond(value, _) => value.map(i128::from),
        ScalarValue::TimestampMicrosecond(value, _) => value.map(i128::from),
        ScalarValue::TimestampNanosecond(value, _) => value.map(i128::from),
        _ => return None,
    })
}

/// A regular expression compiled on first use with a pool of per-array scratch spaces.
///
/// `search_half_with` bypasses the regex's internal per-search cache pool. Each array borrows one
/// cache from our pool and uses it for all its rows; different arrays can search concurrently.
/// The compilation uses the same `meta::Regex` defaults as [`regex::Regex`].
pub struct CompiledRegex {
    pattern: String,
    // Cache compilation errors as well: a malformed pattern must not be rebuilt per batch.
    compiled: OnceLock<std::result::Result<RegexProgram, String>>,
    #[cfg(test)]
    compilations: AtomicUsize,
    #[cfg(test)]
    cache_acquisitions: AtomicUsize,
    // The hook runs after checkout and before entering the array loop, without holding a pool lock.
    #[cfg(test)]
    after_cache_acquired: OnceLock<Arc<dyn Fn() + Send + Sync>>,
}

type CacheFactory = Box<dyn Fn() -> meta::Cache + Send + Sync>;
type CachePool = Pool<meta::Cache, CacheFactory>;

struct RegexProgram {
    regex: Arc<meta::Regex>,
    caches: CachePool,
}

impl CompiledRegex {
    /// Stores `pattern`. Compilation and syntax errors are deferred until first evaluation.
    ///
    /// Returns `Ok` for compatibility with the prior eager constructor.
    pub fn new(pattern: &str) -> Result<Self, ArrowError> {
        Ok(Self {
            pattern: pattern.to_string(),
            compiled: OnceLock::new(),
            #[cfg(test)]
            compilations: AtomicUsize::new(0),
            #[cfg(test)]
            cache_acquisitions: AtomicUsize::new(0),
            #[cfg(test)]
            after_cache_acquired: OnceLock::new(),
        })
    }

    /// Compiles the pattern at most once, even if several arrays first evaluate it concurrently.
    fn program(&self) -> Result<&RegexProgram, ArrowError> {
        self.compiled
            .get_or_init(|| {
                #[cfg(test)]
                self.compilations.fetch_add(1, Ordering::Relaxed);
                let regex = Arc::new(
                    meta::Regex::new(&self.pattern)
                        .map_err(|e| format!("Regular expression did not compile: {e:?}"))?,
                );
                let pooled_regex = Arc::clone(&regex);
                let factory: CacheFactory = Box::new(move || pooled_regex.create_cache());
                Ok(RegexProgram {
                    regex,
                    caches: Pool::new(factory),
                })
            })
            .as_ref()
            .map_err(|message| ArrowError::ComputeError(message.clone()))
    }

    /// Returns whether `value` matches, or a compilation error for an invalid pattern.
    pub fn is_match(&self, value: &str) -> Result<bool, ArrowError> {
        let program = self.program()?;
        let mut cache = self.get_cache(program);
        Ok(program.is_match_with(&mut cache, value))
    }

    /// Checks out one cache; its guard returns it to the pool when the array loop exits.
    fn get_cache<'a>(&self, program: &'a RegexProgram) -> PoolGuard<'a, meta::Cache, CacheFactory> {
        let cache = program.caches.get();
        #[cfg(test)]
        {
            self.cache_acquisitions.fetch_add(1, Ordering::Relaxed);
            if let Some(hook) = self.after_cache_acquired.get() {
                hook();
            }
        }
        cache
    }

    #[cfg(test)]
    fn cache_acquisitions(&self) -> usize {
        self.cache_acquisitions.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    fn compilations(&self) -> usize {
        self.compilations.load(Ordering::Relaxed)
    }
}

impl RegexProgram {
    fn is_match_with(&self, cache: &mut meta::Cache, value: &str) -> bool {
        self.regex
            .search_half_with(cache, &Input::new(value).earliest(true))
            .is_some()
    }
}

impl fmt::Debug for CompiledRegex {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Expose initialization state, not the (potentially large) program or cache pool.
        f.debug_struct("CompiledRegex")
            .field("pattern", &self.pattern)
            .field("initialized", &self.compiled.get().is_some())
            .finish_non_exhaustive()
    }
}

/// The same as arrow [regexp_is_match_scalar()](datatypes::compute::kernels::regexp::regexp_is_match_scalar())
/// with a reusable, lazily compiled regex.
/// See <https://github.com/apache/arrow-rs/blob/54.2.0/arrow-string/src/regexp.rs#L204-L246> for the implementation details.
pub fn regexp_is_match_scalar<'a, S>(
    array: &'a S,
    regex: Option<&CompiledRegex>,
) -> Result<BooleanArray, ArrowError>
where
    &'a S: StringArrayType<'a>,
{
    let null_bit_buffer = array.nulls().map(|x| x.inner().sliced());
    let mut result = BooleanBufferBuilder::new(array.len());

    if let Some(re) = regex {
        let program = re.program()?;
        // One checkout for the entire array. The guard returns the cache on drop.
        let mut cache = re.get_cache(program);
        for i in 0..array.len() {
            result.append(program.is_match_with(&mut cache, array.value(i)));
        }
    } else {
        result.append_n(array.len(), true);
    }

    let buffer = result.into();
    let data = unsafe {
        ArrayData::new_unchecked(
            DataType::Boolean,
            array.len(),
            None,
            null_bit_buffer,
            0,
            vec![buffer],
            vec![],
        )
    };

    Ok(BooleanArray::from(data))
}

/// Similar to [regexp_is_match_scalar] but for StringDictionaryArray.
/// Iterates through dictionary keys to get string values and applies regex matching.
pub fn regexp_is_match_dictionary(
    dict_array: &DictionaryArray<UInt32Type>,
    regex: Option<&CompiledRegex>,
) -> Result<BooleanArray, ArrowError> {
    // Get the string values from the dictionary
    let string_values = dict_array
        .values()
        .as_any()
        .downcast_ref::<datatypes::arrow::array::StringArray>()
        .ok_or_else(|| {
            ArrowError::CastError("Dictionary values must be StringArray".to_string())
        })?;

    // Dictionary logical nulls include both null keys and keys whose dictionary value is null.
    let logical_nulls = dict_array.logical_nulls();
    let null_bit_buffer = logical_nulls.as_ref().map(|x| x.inner().sliced());
    let mut result = BooleanBufferBuilder::new(dict_array.len());

    if let Some(re) = regex {
        let program = re.program()?;
        // One checkout for the entire array, as in `regexp_is_match_scalar`.
        let mut cache = re.get_cache(program);
        let keys = dict_array.keys().values();
        for i in 0..dict_array.len() {
            if logical_nulls.as_ref().is_some_and(|nulls| nulls.is_null(i)) {
                result.append(false);
            } else {
                let key = keys[i] as usize;
                let string_value = string_values.value(key);
                result.append(program.is_match_with(&mut cache, string_value));
            }
        }
    } else {
        result.append_n(dict_array.len(), true);
    }

    let buffer = result.into();
    let data = unsafe {
        ArrayData::new_unchecked(
            DataType::Boolean,
            dict_array.len(),
            None,
            null_bit_buffer,
            0,
            vec![buffer],
            vec![],
        )
    };

    Ok(BooleanArray::from(data))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::execution::context::ExecutionProps;
    use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
    use datafusion::logical_expr::{BinaryExpr, Expr, Literal, Operator, col, lit};
    use datafusion::physical_expr::create_physical_expr;
    use datafusion_common::arrow::array::{ArrayRef, Datum, Scalar};
    use datafusion_common::arrow::buffer::BooleanBuffer;
    use datafusion_common::{Column, DFSchema, ScalarValue};
    use datatypes::arrow::array::{
        Array, BooleanArray, Date32Array, Date64Array, DictionaryArray, Float64Array, Int8Array,
        Int32Array, LargeStringArray, RecordBatch, StringArray, StringArrayType, StringViewArray,
        TimestampMillisecondArray, TimestampNanosecondArray, UInt32Array, UInt64Array,
    };
    use datatypes::arrow::datatypes::{
        DataType, Field, Int8Type, Int32Type, Schema, TimeUnit, UInt32Type,
    };
    use datatypes::value::Value;
    use regex::Regex;

    use crate::filter::predicate::{
        CompiledRegex, EqChain, EqMembership, SimplePredicate, regexp_is_match_dictionary,
        regexp_is_match_scalar,
    };
    use crate::filter::{SimpleFilterEvaluator, batch_filter};

    #[test]
    fn unsupported_filter_op() {
        // `+` is not supported
        let expr = Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::from_name("foo"))),
            op: Operator::Plus,
            right: Box::new(1.lit()),
        });
        assert!(SimpleFilterEvaluator::try_new(&expr).is_none());

        // two literal is not supported
        let expr = Expr::BinaryExpr(BinaryExpr {
            left: Box::new(1.lit()),
            op: Operator::Eq,
            right: Box::new(1.lit()),
        });
        assert!(SimpleFilterEvaluator::try_new(&expr).is_none());

        // two column is not supported
        let expr = Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::from_name("foo"))),
            op: Operator::Eq,
            right: Box::new(Expr::Column(Column::from_name("bar"))),
        });
        assert!(SimpleFilterEvaluator::try_new(&expr).is_none());

        // compound expr is not supported
        let expr = Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::BinaryExpr(BinaryExpr {
                left: Box::new(Expr::Column(Column::from_name("foo"))),
                op: Operator::Eq,
                right: Box::new(1.lit()),
            })),
            op: Operator::Eq,
            right: Box::new(1.lit()),
        });
        assert!(SimpleFilterEvaluator::try_new(&expr).is_none());
        // `NOT IN` is not an equality disjunction.
        let not_in = col("label").in_list(vec![lit(""), lit("lo")], true);
        assert!(SimpleFilterEvaluator::try_new(&not_in).is_none());
        assert!(SimpleFilterEvaluator::try_new(&col("label").is_null().or(not_in)).is_none());
        for expr in [
            col("other").is_null().or(col("label").not_eq(lit("lo"))),
            col("a.label")
                .is_null()
                .or(col("b.label").not_eq(lit("lo"))),
            col("label").is_null().or(col("label").eq(col("other"))),
            col("label")
                .is_null()
                .or(Expr::Cast(datafusion::logical_expr::Cast::new(
                    Box::new(col("label")),
                    DataType::Int64,
                ))
                .eq(lit("lo"))),
        ] {
            assert!(SimpleFilterEvaluator::try_new(&expr).is_none(), "{expr}");
        }
    }

    #[test]
    fn string_cast_requires_matching_column_type() {
        let cast = Expr::Cast(datafusion::logical_expr::Cast::new(
            Box::new(col("label")),
            DataType::Utf8,
        ));
        let expr = col("label").is_null().or(cast.not_eq(lit("lo")));
        for data_type in [
            DataType::Int64,
            DataType::Timestamp(TimeUnit::Millisecond, None),
            DataType::Binary,
        ] {
            assert!(
                SimpleFilterEvaluator::try_new_with_column_type(&expr, &|_| Some(
                    data_type.clone()
                ))
                .is_none()
            );
        }
        assert!(SimpleFilterEvaluator::try_new(&expr).is_none());
    }

    fn chain_literals(predicate: &SimplePredicate) -> Vec<ScalarValue> {
        let SimplePredicate::OrEqChain(chain) = predicate else {
            panic!("expected an equality chain, got {predicate:?}");
        };
        chain
            .literals()
            .iter()
            .map(|literal| ScalarValue::try_from_array(literal.get().0, 0).unwrap())
            .collect()
    }

    #[test]
    fn in_list_becomes_equality_chain() {
        let column_type = DataType::Utf8;
        let in_list = col("label").in_list(vec![lit("a"), lit("b"), lit("c")], false);
        let or_chain = col("label")
            .eq(lit("a"))
            .or(col("label").eq(lit("b")))
            .or(col("label").eq(lit("c")));

        let predicate = SimplePredicate::try_new(&in_list, Some(&column_type)).unwrap();
        assert_eq!(
            vec![
                ScalarValue::Utf8(Some("a".to_string())),
                ScalarValue::Utf8(Some("b".to_string())),
                ScalarValue::Utf8(Some("c".to_string())),
            ],
            chain_literals(&predicate)
        );

        let chain_predicate = SimplePredicate::try_new(&or_chain, Some(&column_type)).unwrap();
        assert_eq!(chain_literals(&chain_predicate), chain_literals(&predicate));

        let input: ArrayRef = Arc::new(StringArray::from(vec![
            Some("b"),
            Some("c"),
            None,
            Some("a"),
            Some("d"),
        ]));
        let expected = BooleanBuffer::from(vec![true, true, false, true, false]);
        let in_evaluator = SimpleFilterEvaluator::try_new(&in_list).unwrap();
        assert_eq!(expected, in_evaluator.evaluate_array(&input).unwrap());
        let chain_evaluator = SimpleFilterEvaluator::try_new(&or_chain).unwrap();
        assert_eq!(
            chain_evaluator.evaluate_array(&input).unwrap(),
            in_evaluator.evaluate_array(&input).unwrap()
        );
    }

    #[test]
    fn in_list_rejects_float_columns() {
        let float = |value: f64| lit(ScalarValue::Float64(Some(value)));

        for in_list in [
            col("f").in_list(vec![float(0.0), float(1.0), float(2.0), float(3.0)], false),
            col("f").in_list(vec![float(-0.0), float(1.0), float(2.0), float(3.0)], false),
            col("f").in_list(vec![float(f64::NAN), float(1.0)], false),
            col("f").in_list(vec![float(1.0), float(2.0), float(3.0), float(4.0)], false),
        ] {
            assert!(
                SimplePredicate::try_new(&in_list, Some(&DataType::Float64)).is_none(),
                "{in_list}"
            );
        }

        // Float literals decline the lowering even without a resolved column type.
        let float_literal = col("f").in_list(vec![float(1.0), float(2.0)], false);
        assert!(
            SimplePredicate::try_new(&float_literal, None).is_none(),
            "{float_literal}"
        );
        assert!(
            SimplePredicate::try_new(&float_literal, Some(&DataType::Int64)).is_none(),
            "{float_literal}"
        );

        let float32_literal = col("f").in_list(
            vec![
                lit(ScalarValue::Float32(Some(1.0))),
                lit(ScalarValue::Float32(Some(2.0))),
            ],
            false,
        );
        for data_type in [DataType::Float16, DataType::Float32, DataType::Float64] {
            assert!(
                SimplePredicate::try_new(&float32_literal, Some(&data_type)).is_none(),
                "{float32_literal} on {data_type:?}"
            );
        }
    }

    #[test]
    fn in_list_rejects_nested_literals() {
        let column_type = DataType::List(Arc::new(Field::new("item", DataType::Int32, true)));
        let list = |value: i32| {
            lit(ScalarValue::List(ScalarValue::new_list(
                &[ScalarValue::Int32(Some(value))],
                &DataType::Int32,
                true,
            )))
        };
        let in_list = col("l").in_list(vec![list(1), list(2), list(3), list(4)], false);

        // `to_scalar` accepts nested literals, so the type itself must be rejected.
        let Expr::InList(in_list_expr) = &in_list else {
            panic!("expected an IN list, got {in_list}");
        };
        let Expr::Literal(member, _) = &in_list_expr.list[0] else {
            panic!("expected a literal, got {}", in_list_expr.list[0]);
        };
        assert!(SimplePredicate::literal_scalar(member).is_some());

        assert!(
            SimplePredicate::try_new(&in_list, Some(&column_type)).is_none(),
            "{in_list}"
        );
        assert!(
            SimpleFilterEvaluator::try_new_with_column_type(&in_list, &|_| Some(
                column_type.clone()
            ))
            .is_none(),
            "{in_list}"
        );
    }

    #[test]
    fn in_list_rejects_non_equality_disjunctions() {
        let column_type = DataType::Utf8;
        for expr in [
            col("label").in_list(vec![lit("a"), lit("b")], true),
            col("label").in_list(vec![lit("a"), col("other")], false),
            col("label").in_list(vec![lit("a"), lit(ScalarValue::Utf8(None))], false),
            col("label").in_list(Vec::<Expr>::new(), false),
        ] {
            assert!(
                SimplePredicate::try_new(&expr, Some(&column_type)).is_none(),
                "{expr}"
            );
        }

        // A cast column is only supported when its type can be resolved.
        let cast = Expr::Cast(datafusion::logical_expr::Cast::new(
            Box::new(col("absent")),
            DataType::Utf8,
        ));
        let expr = cast.in_list(vec![lit("a"), lit("b")], false);
        assert!(
            SimpleFilterEvaluator::try_new_with_column_type(&expr, &|_| None).is_none(),
            "{expr}"
        );
        assert!(
            SimpleFilterEvaluator::try_new_with_column_type(&expr, &|_| Some(DataType::Utf8))
                .is_some(),
            "{expr}"
        );
    }

    /// The per-literal comparison the membership path replaces, kept as the reference mask.
    fn linear_equality_chain(literals: &[Scalar<ArrayRef>], input: &ArrayRef) -> BooleanArray {
        use datafusion_common::arrow::compute::kernels::cmp;
        use datatypes::compute::or_kleene;

        let mut result = BooleanArray::from(vec![false; input.len()]);
        for literal in literals {
            let rhs = cmp::eq(input, literal).unwrap();
            result = or_kleene(&result, &rhs).unwrap();
        }
        result
    }

    fn assert_chain_equivalence(name: &str, input: ArrayRef, literals: Vec<ScalarValue>) {
        let literals = literals
            .iter()
            .map(|literal| literal.to_scalar().unwrap())
            .collect::<Vec<_>>();
        EqMembership::try_new(&literals)
            .unwrap_or_else(|| panic!("{name}: the membership path must apply"));
        let expected = linear_equality_chain(&literals, &input);

        // A resolved column type takes the prebuilt `InListExpr` route.
        let typed = EqChain::new(literals.clone(), Some(input.data_type()));
        assert!(typed.has_in_list(), "{name}: the batch route must be built");
        assert_eq!(
            expected,
            SimplePredicate::OrEqChain(typed)
                .evaluate(&input, input.len())
                .unwrap(),
            "{name}: the batch route must match the per-literal comparison"
        );

        // Without a column type the chain keeps the per-literal comparison.
        let typeless = EqChain::new(literals, None);
        assert!(
            !typeless.has_in_list(),
            "{name}: a typeless chain has no batch route"
        );
        assert_eq!(
            expected,
            SimplePredicate::OrEqChain(typeless)
                .evaluate(&input, input.len())
                .unwrap(),
            "{name}: the typeless route must match the per-literal comparison"
        );
    }

    #[test]
    fn equality_chain_membership_matches_per_literal_comparison() {
        let strings = vec![Some("lo"), Some("eth0"), None, Some(""), Some("lo")];
        let utf8 = |value: &str| ScalarValue::Utf8(Some(value.to_string()));
        let large_utf8 = |value: &str| ScalarValue::LargeUtf8(Some(value.to_string()));
        let utf8_view = |value: &str| ScalarValue::Utf8View(Some(value.to_string()));
        // A duplicate literal, a literal no row carries, and the empty string.
        let members = |literal: &dyn Fn(&str) -> ScalarValue| {
            ["eth0", "eth0", "absent", ""].map(literal).to_vec()
        };
        for (name, input, literal) in [
            (
                "utf8",
                Arc::new(StringArray::from(strings.clone())) as ArrayRef,
                &utf8 as &dyn Fn(&str) -> ScalarValue,
            ),
            (
                "large_utf8",
                Arc::new(LargeStringArray::from(strings.clone())) as ArrayRef,
                &large_utf8,
            ),
            (
                "utf8_view",
                Arc::new(StringViewArray::from(strings.clone())) as ArrayRef,
                &utf8_view,
            ),
        ] {
            assert_chain_equivalence(name, input, members(literal));
        }
        // Dictionary columns: a `NULL` key, a repeated key, and a value no literal carries.
        assert_chain_equivalence(
            "dictionary uint32 keys",
            Arc::new(DictionaryArray::<UInt32Type>::new(
                UInt32Array::from(vec![Some(0), Some(1), None, Some(2), Some(0)]),
                Arc::new(StringArray::from(vec![
                    Some("lo"),
                    Some("eth0"),
                    Some("unused"),
                    Some(""),
                ])),
            )),
            vec![utf8("eth0"), utf8("eth0"), utf8("absent"), utf8("")],
        );
        assert_chain_equivalence(
            "dictionary int8 keys",
            Arc::new(DictionaryArray::<Int8Type>::new(
                Int8Array::from(vec![Some(1), Some(0), None, Some(0)]),
                Arc::new(StringArray::from(vec![Some("lo"), Some("eth0")])),
            )),
            vec![
                utf8("eth0"),
                utf8("lo"),
                ScalarValue::Dictionary(Box::new(DataType::Int8), Box::new(utf8("absent"))),
            ],
        );
        assert_chain_equivalence(
            "int32",
            Arc::new(Int32Array::from(vec![Some(1), Some(-2), None, Some(7)])),
            vec![
                ScalarValue::Int32(Some(-2)),
                ScalarValue::Int32(Some(7)),
                ScalarValue::Int32(Some(7)),
            ],
        );
        assert_chain_equivalence(
            "uint64 above i64::MAX",
            Arc::new(UInt64Array::from(vec![
                Some(u64::MAX),
                Some(0),
                None,
                Some(42),
            ])),
            vec![
                ScalarValue::UInt64(Some(u64::MAX)),
                ScalarValue::UInt64(Some(42)),
            ],
        );
        assert_chain_equivalence(
            "boolean",
            Arc::new(BooleanArray::from(vec![Some(true), Some(false), None])),
            vec![ScalarValue::Boolean(Some(true))],
        );
        assert_chain_equivalence(
            "date32",
            Arc::new(Date32Array::from(vec![Some(1), Some(2), None, Some(3)])),
            vec![ScalarValue::Date32(Some(2)), ScalarValue::Date32(Some(9))],
        );
        assert_chain_equivalence(
            "date64",
            Arc::new(Date64Array::from(vec![Some(1), Some(2), None, Some(3)])),
            vec![ScalarValue::Date64(Some(3))],
        );
        assert_chain_equivalence(
            "timestamp millisecond",
            Arc::new(TimestampMillisecondArray::from(vec![
                Some(1_000),
                Some(2_000),
                None,
                Some(1_000),
            ])),
            vec![
                ScalarValue::TimestampMillisecond(Some(2_000), None),
                ScalarValue::TimestampMillisecond(Some(2_000), None),
            ],
        );
        assert_chain_equivalence(
            "timestamp nanosecond",
            Arc::new(TimestampNanosecondArray::from(vec![
                Some(5),
                Some(6),
                None,
                Some(5),
            ])),
            vec![ScalarValue::TimestampNanosecond(Some(6), None)],
        );
    }

    #[test]
    fn equality_chain_membership_declines_literals_without_an_exact_set() {
        let literal = |value: ScalarValue| value.to_scalar().unwrap();
        for value in [
            ScalarValue::Binary(Some(vec![1, 2])),
            ScalarValue::Binary(None),
            ScalarValue::Float32(Some(1.0)),
            ScalarValue::Float64(Some(1.0)),
            ScalarValue::Decimal128(Some(1), 10, 2),
            // A `NULL` literal makes rows no other literal matches `NULL`, not `false`.
            ScalarValue::Utf8(None),
        ] {
            assert!(
                EqMembership::try_new(&[literal(value.clone())]).is_none(),
                "{value:?}"
            );
        }

        // Literals of different value types have no single set; `Utf8` and `LargeUtf8` stay apart.
        assert!(
            EqMembership::try_new(&[
                literal(ScalarValue::Utf8(Some("a".to_string()))),
                literal(ScalarValue::LargeUtf8(Some("a".to_string()))),
            ])
            .is_none()
        );
        let utf8 = EqMembership::try_new(&[literal(ScalarValue::Utf8(Some("a".to_string())))])
            .expect("a utf8 literal has a membership set");
        assert!(utf8.accepts(&DataType::Utf8));
        assert!(!utf8.accepts(&DataType::LargeUtf8));
        assert!(
            utf8.contains(&ScalarValue::LargeUtf8(Some("a".to_string())))
                .is_none(),
            "a utf8 set must not answer for a large utf8 value"
        );
    }

    #[test]
    fn in_list_without_a_membership_set_is_not_recognized() {
        let binary_in_list = col("b").in_list(
            vec![
                lit(ScalarValue::Binary(Some(vec![1]))),
                lit(ScalarValue::Binary(Some(vec![2]))),
            ],
            false,
        );
        assert!(
            SimplePredicate::try_new(&binary_in_list, Some(&DataType::Binary)).is_none(),
            "a binary IN list must leave the hash comparison to DataFusion"
        );
        assert!(
            SimpleFilterEvaluator::try_new_with_column_type(&binary_in_list, &|_| Some(
                DataType::Binary
            ))
            .is_none()
        );
        // A `NULL` member cannot be a set key: unmatched rows would become `false`, not `NULL`.
        let null_in_list = col("s").in_list(vec![lit("a"), lit(ScalarValue::Utf8(None))], false);
        assert!(SimplePredicate::try_new(&null_in_list, Some(&DataType::Utf8)).is_none());

        // An explicit `OR` of equalities is already evaluated here, so it keeps the per-literal
        // comparison instead of being declined.
        let binary_or = col("b")
            .eq(lit(ScalarValue::Binary(Some(vec![1]))))
            .or(col("b").eq(lit(ScalarValue::Binary(Some(vec![2])))));
        let Some(SimplePredicate::OrEqChain(chain)) =
            SimplePredicate::try_new(&binary_or, Some(&DataType::Binary))
        else {
            panic!("an explicit OR of equalities must stay an equality chain");
        };
        assert!(EqMembership::try_new(chain.literals()).is_none());
    }

    #[test]
    fn or_keeps_an_admitted_set_instead_of_flattening_it() {
        let in_list = col("s").in_list(
            (0..64).map(|index| format!("s{index}").lit()).collect(),
            false,
        );
        let expr = in_list.or(col("s").eq(lit(ScalarValue::Utf8(None))));

        // Flattening the two sides would give 65 literals, no set, and 65 comparisons per batch.
        let Some(SimplePredicate::Or(left, right)) =
            SimplePredicate::try_new(&expr, Some(&DataType::Utf8))
        else {
            panic!("a NULL member must not flatten an admitted IN list out of its set");
        };
        let SimplePredicate::OrEqChain(set) = &*left else {
            panic!("the IN list side must stay an equality chain, got {left:?}");
        };
        assert!(set.has_membership());
        assert_eq!(64, set.literals().len());
        let SimplePredicate::Comparison {
            op: Operator::Eq,
            literal,
            ..
        } = &*right
        else {
            panic!("the NULL side must stay one comparison, got {right:?}");
        };
        assert!(literal.get().0.is_null(0));

        let input: ArrayRef = Arc::new(StringArray::from(vec![
            Some("s1"),
            Some("s63"),
            Some("absent"),
            None,
        ]));
        assert_eq!(
            vec![Some(true), Some(true), Some(false), None],
            set.evaluate(&input, input.len())
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            "the chain side is one set probe"
        );
        assert_eq!(
            vec![Some(true), Some(true), None, None],
            SimplePredicate::try_new(&expr, Some(&DataType::Utf8))
                .unwrap()
                .evaluate(&input, input.len())
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            "a non-matching row meets the NULL comparison, so the disjunction stays NULL"
        );
        let evaluator =
            SimpleFilterEvaluator::try_new_with_column_type(&expr, &|_| Some(DataType::Utf8))
                .unwrap();
        assert!(evaluator.is_or_eq_chain());
        assert_eq!(65, evaluator.literal_list_values().unwrap().len());
    }

    #[test]
    fn retained_or_with_a_non_equality_child_reports_no_literals() {
        let expr = col("s").eq(lit("a")).or(col("s").gt(lit("m")));
        let Some(SimplePredicate::Or(left, right)) =
            SimplePredicate::try_new(&expr, Some(&DataType::Utf8))
        else {
            panic!("a non-equality disjunction must stay an Or node");
        };
        assert!(matches!(
            *left,
            SimplePredicate::Comparison {
                op: Operator::Eq,
                ..
            }
        ));
        assert!(matches!(
            *right,
            SimplePredicate::Comparison {
                op: Operator::Gt,
                ..
            }
        ));
        assert!(
            SimplePredicate::try_new(&expr, Some(&DataType::Utf8))
                .unwrap()
                .equality_literals_recursive()
                .is_none()
        );

        let evaluator =
            SimpleFilterEvaluator::try_new_with_column_type(&expr, &|_| Some(DataType::Utf8))
                .unwrap();
        assert!(!evaluator.is_or_eq_chain());
        assert!(evaluator.literal_list_values().is_none());
    }

    #[test]
    fn dictionary_batch_of_a_utf8_chain_takes_the_in_list_route() {
        let literals = vec![
            ScalarValue::Utf8(Some("eth0".to_string()))
                .to_scalar()
                .unwrap(),
            ScalarValue::Utf8(Some("absent".to_string()))
                .to_scalar()
                .unwrap(),
        ];
        // The evaluator sees a `Utf8` column type, while a flat tag column arrives dictionary
        // encoded; the route must accept that batch instead of comparing per literal.
        let chain = EqChain::new(literals.clone(), Some(&DataType::Utf8));
        let dictionary = DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8));
        assert!(chain.has_in_list());
        assert!(
            chain.in_list_accepts(&dictionary),
            "a dictionary tag batch must reach the expression"
        );

        let input: ArrayRef = Arc::new(DictionaryArray::<UInt32Type>::new(
            UInt32Array::from(vec![Some(0), Some(1), Some(2), None, Some(3)]),
            Arc::new(StringArray::from(vec![
                Some("eth0"),
                Some("lo"),
                None,
                Some("eth0"),
            ])),
        ));
        let expected = vec![Some(true), Some(false), None, None, Some(true)];
        assert_eq!(
            expected,
            linear_equality_chain(&literals, &input)
                .iter()
                .collect::<Vec<_>>(),
            "the per-literal comparison is the reference"
        );
        assert_eq!(
            expected,
            chain
                .evaluate(&input, input.len())
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            "the dictionary batch is masked once and gathered through its keys"
        );
    }

    #[test]
    fn scalar_of_another_type_than_the_chain_is_an_error() {
        // The typeless admission keeps the chain without a column type, so the scalar the caller
        // passes decides. An `Int64` list probed with a `Utf8` scalar must reach Arrow's type check
        // and fail, the way `cmp::eq` always did, instead of answering "no match".
        let expr = col("n").in_list(vec![lit(1_i64), lit(2_i64)], false);
        let evaluator = SimpleFilterEvaluator::try_new(&expr).unwrap();
        assert!(
            evaluator.is_or_eq_chain(),
            "a typeless IN is still admitted"
        );
        assert!(
            evaluator.evaluate_scalar(&ScalarValue::Utf8(None)).is_err(),
            "a scalar of another type is an invalid comparison"
        );

        // A `NULL` of the chain's own type is a non-match, not an error.
        assert!(
            !evaluator
                .evaluate_scalar(&ScalarValue::Int64(None))
                .unwrap()
        );
        assert!(
            !evaluator
                .evaluate_scalar(&ScalarValue::Int64(Some(3)))
                .unwrap()
        );
        assert!(
            evaluator
                .evaluate_scalar(&ScalarValue::Int64(Some(2)))
                .unwrap()
        );
    }

    #[test]
    fn in_list_of_another_type_than_the_column_is_not_recognized() {
        let expr = col("f").in_list(vec![lit(1_i64), lit(2_i64), lit(3_i64), lit(4_i64)], false);

        // `Int64` literals make a valid set, but a `Float64` column cannot be probed against it.
        assert!(
            SimplePredicate::try_new(&expr, Some(&DataType::Float64)).is_none(),
            "an int set must not be admitted for a float column"
        );
        assert!(
            SimpleFilterEvaluator::try_new_with_column_type(&expr, &|_| Some(DataType::Float64))
                .is_none()
        );

        // The supported dictionary wrapper of the same value type keeps the admission.
        let dictionary =
            DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Int64));
        assert!(SimplePredicate::try_new(&expr, Some(&dictionary)).is_some());
        // Without a column hint the admission depends on the batch that arrives.
        assert!(SimplePredicate::try_new(&expr, None).is_some());
    }

    #[test]
    fn dictionary_membership_keeps_null_keys_and_null_values() {
        // `values = ["x", "x", NULL, "y"]`, `keys = [0, 1, 2, NULL, 3]`, literals
        // `["x", "absent"]`: both `NULL` keys and keys into `NULL` values stay `NULL`.
        let input: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::new(
            Int32Array::from(vec![Some(0), Some(1), Some(2), None, Some(3)]),
            Arc::new(StringArray::from(vec![
                Some("x"),
                Some("x"),
                None,
                Some("y"),
            ])),
        ));
        let literals = vec![
            ScalarValue::Utf8(Some("x".to_string()))
                .to_scalar()
                .unwrap(),
            ScalarValue::Utf8(Some("absent".to_string()))
                .to_scalar()
                .unwrap(),
        ];
        let expected = vec![Some(true), Some(true), None, None, Some(false)];
        assert_eq!(
            expected,
            linear_equality_chain(&literals, &input)
                .iter()
                .collect::<Vec<_>>(),
            "the per-literal comparison is the reference"
        );

        // A dictionary column is one value-type hash set in DataFusion's `InListExpr`.
        let chain =
            SimplePredicate::OrEqChain(EqChain::new(literals.clone(), Some(input.data_type())));
        assert_eq!(
            expected,
            chain
                .evaluate(&input, input.len())
                .unwrap()
                .iter()
                .collect::<Vec<_>>()
        );

        // Without a column type the chain compares per literal.
        let chain = SimplePredicate::OrEqChain(EqChain::new(literals, None));
        assert_eq!(
            expected,
            chain
                .evaluate(&input, input.len())
                .unwrap()
                .iter()
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn float_equality_chain_keeps_per_literal_comparison() {
        let nan = || lit(ScalarValue::Float64(Some(f64::NAN)));
        let zero = || lit(ScalarValue::Float64(Some(0.0)));
        // An `OR` of equality comparisons is a chain even for floats.
        let chain = col("f").eq(zero()).or(col("f").eq(nan()));
        assert!(matches!(
            SimplePredicate::try_new(&chain, Some(&DataType::Float64)),
            Some(SimplePredicate::OrEqChain(_))
        ));
        let input: ArrayRef = Arc::new(Float64Array::from(vec![
            Some(-0.0),
            Some(0.0),
            Some(f64::NAN),
            Some(1.0),
            None,
        ]));
        let literals = vec![
            ScalarValue::Float64(Some(0.0)).to_scalar().unwrap(),
            ScalarValue::Float64(Some(f64::NAN)).to_scalar().unwrap(),
        ];
        assert!(EqMembership::try_new(&literals).is_none());
        assert_eq!(
            linear_equality_chain(&literals, &input),
            SimplePredicate::OrEqChain(EqChain::new(literals, None))
                .evaluate(&input, input.len())
                .unwrap()
        );
    }

    #[tokio::test]
    async fn single_column_predicates_match_datafusion() {
        use datafusion::prelude::SessionContext;
        use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
        use datatypes::arrow::array::{Int32Array, StringArray, UInt32Array};

        let values = vec![
            None,
            Some(""),
            Some("lo"),
            Some("eth0"),
            Some("a\nb"),
            Some("服务"),
            None,
        ];
        let strings: ArrayRef = Arc::new(StringArray::from(values));
        let dictionary: ArrayRef = Arc::new(DictionaryArray::<UInt32Type>::new(
            UInt32Array::from(vec![
                None,
                Some(0),
                Some(1),
                Some(2),
                Some(3),
                Some(4),
                Some(5),
            ]),
            Arc::new(StringArray::from(vec![
                Some(""),
                Some("lo"),
                Some("eth0"),
                Some("a\nb"),
                Some("服务"),
                None,
            ])),
        ));
        let null = || lit(ScalarValue::Utf8(None));
        let mut predicates = vec![
            col("label").is_null(),
            col("label").is_not_null(),
            col("label")
                .is_null()
                .or(col("label").eq(lit("")))
                .and(col("label").is_not_null()),
            col("label")
                .not_eq(lit("lo"))
                .and(col("label").not_eq(lit("eth0"))),
            col("label")
                .eq(lit("lo"))
                .or(col("label").eq(lit("eth0")))
                .or(col("label").eq(lit(""))),
            col("label").eq(null()).or(col("label").eq(lit("eth0"))),
            col("label").gt(lit("a")).and(col("label").lt(lit("z"))),
            lit("lo").not_eq(col("label")),
        ];
        for (op, literal) in [
            (Operator::Eq, ""),
            (Operator::NotEq, "lo"),
            (Operator::RegexNotMatch, "^(?:lo|vfat)$"),
            (Operator::RegexMatch, "^(?:|eth0)$"),
        ] {
            let comparison = Expr::BinaryExpr(BinaryExpr::new(
                Box::new(col("label")),
                op,
                Box::new(lit(literal)),
            ));
            predicates.extend([
                col("label").is_null().or(comparison.clone()),
                comparison.or(col("label").is_null()),
            ]);
        }
        for input in [strings, dictionary] {
            let ctx = SessionContext::new();
            let schema = Arc::new(Schema::new(vec![
                Field::new("label", input.data_type().clone(), true),
                Field::new("id", DataType::Int32, false),
            ]));
            ctx.register_batch(
                "labels",
                RecordBatch::try_new(
                    schema,
                    vec![
                        input.clone(),
                        Arc::new(Int32Array::from_iter_values(0..input.len() as i32)),
                    ],
                )
                .unwrap(),
            )
            .unwrap();
            for expr in &predicates {
                let df = ctx
                    .table("labels")
                    .await
                    .unwrap()
                    .filter(expr.clone())
                    .unwrap();
                let plan = df.clone().into_optimized_plan().unwrap();
                let expected = df
                    .collect()
                    .await
                    .unwrap()
                    .iter()
                    .flat_map(|batch| {
                        batch
                            .column_by_name("id")
                            .unwrap()
                            .as_any()
                            .downcast_ref::<Int32Array>()
                            .unwrap()
                            .values()
                            .to_vec()
                    })
                    .collect::<Vec<_>>();
                let evaluate = |expr: &Expr| {
                    let evaluator =
                        SimpleFilterEvaluator::try_new_with_column_type(expr, &|name| {
                            (name == "label").then(|| input.data_type().clone())
                        })
                        .unwrap_or_else(|| panic!("unsupported: {expr}"));
                    let mask = evaluator.evaluate_array(&input).unwrap();
                    for (i, matched) in mask.iter().enumerate() {
                        let scalar = ScalarValue::try_from_array(&input, i).unwrap();
                        assert_eq!(
                            evaluator.evaluate_scalar(&scalar).unwrap(),
                            matched,
                            "{expr}, row={i}"
                        );
                    }
                    mask
                };
                let selected = |mask: BooleanBuffer| {
                    mask.iter()
                        .enumerate()
                        .filter_map(|(i, matched)| matched.then_some(i as i32))
                        .collect::<Vec<_>>()
                };
                assert_eq!(selected(evaluate(expr)), expected, "{expr}");
                let mut filters = Vec::new();
                plan.apply(|plan| {
                    if let datafusion::logical_expr::LogicalPlan::Filter(filter) = plan {
                        filters.push(filter.predicate.clone());
                    }
                    Ok(TreeNodeRecursion::Continue)
                })
                .unwrap();
                if !filters.is_empty() {
                    let mut mask = BooleanBuffer::new_set(input.len());
                    for filter in filters {
                        mask = &mask & &evaluate(&filter);
                    }
                    assert_eq!(selected(mask), expected, "optimized: {plan}");
                }
            }
        }
    }

    #[tokio::test]
    async fn float_zero_predicates_match_datafusion() {
        use datafusion::prelude::SessionContext;
        use datatypes::arrow::array::{Float32Array, Float64Array, Int32Array};

        let float64: ArrayRef = Arc::new(Float64Array::from(vec![
            Some(-0.0),
            Some(0.0),
            Some(1.0),
            Some(f64::NAN),
            None,
        ]));
        let float32: ArrayRef = Arc::new(Float32Array::from(vec![
            Some(-0.0),
            Some(0.0),
            Some(1.0),
            Some(f32::NAN),
            None,
        ]));
        for input in [float64, float32] {
            let literal = |v: f64| {
                if input.data_type() == &DataType::Float32 {
                    lit(v as f32)
                } else {
                    lit(v)
                }
            };
            let ctx = SessionContext::new();
            let schema = Arc::new(Schema::new(vec![
                Field::new("v", input.data_type().clone(), true),
                Field::new("id", DataType::Int32, false),
            ]));
            ctx.register_batch(
                "floats",
                RecordBatch::try_new(
                    schema,
                    vec![
                        input.clone(),
                        Arc::new(Int32Array::from_iter_values(0..input.len() as i32)),
                    ],
                )
                .unwrap(),
            )
            .unwrap();
            for expr in [
                col("v").eq(literal(0.0)),
                col("v").eq(literal(-0.0)),
                col("v").not_eq(literal(-0.0)),
                col("v").lt(literal(0.0)),
                col("v").lt_eq(literal(-0.0)),
                col("v").gt(literal(-0.0)),
                col("v").gt_eq(literal(0.0)),
                literal(0.0).lt_eq(col("v")),
                col("v").eq(literal(0.0)).or(col("v").eq(literal(1.0))),
                col("v").eq(literal(f64::NAN)),
            ] {
                let expected = ctx
                    .table("floats")
                    .await
                    .unwrap()
                    .filter(expr.clone())
                    .unwrap()
                    .collect()
                    .await
                    .unwrap()
                    .iter()
                    .flat_map(|batch| {
                        batch
                            .column_by_name("id")
                            .unwrap()
                            .as_any()
                            .downcast_ref::<Int32Array>()
                            .unwrap()
                            .values()
                            .to_vec()
                    })
                    .collect::<Vec<_>>();
                let evaluator = SimpleFilterEvaluator::try_new(&expr).unwrap();
                let mask = evaluator.evaluate_array(&input).unwrap();
                let selected = mask
                    .iter()
                    .enumerate()
                    .filter_map(|(i, matched)| matched.then_some(i as i32))
                    .collect::<Vec<_>>();
                assert_eq!(selected, expected, "{expr}");
                for (i, matched) in mask.iter().enumerate() {
                    let scalar = ScalarValue::try_from_array(&input, i).unwrap();
                    assert_eq!(
                        evaluator.evaluate_scalar(&scalar).unwrap(),
                        matched,
                        "{expr}, row={i}"
                    );
                }
            }
        }
    }

    #[test]
    fn supported_filter_op() {
        // equal
        let expr = Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::from_name("foo"))),
            op: Operator::Eq,
            right: Box::new(1.lit()),
        });
        let _ = SimpleFilterEvaluator::try_new(&expr).unwrap();

        // swap operands
        let expr = Expr::BinaryExpr(BinaryExpr {
            left: Box::new(1.lit()),
            op: Operator::Lt,
            right: Box::new(Expr::Column(Column::from_name("foo"))),
        });
        let evaluator = SimpleFilterEvaluator::try_new(&expr).unwrap();
        assert!(evaluator.is_gt());
        assert_eq!(evaluator.column_name, "foo".to_string());
    }

    #[test]
    fn run_on_array() {
        let expr = Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::from_name("foo"))),
            op: Operator::Eq,
            right: Box::new(1i64.lit()),
        });
        let evaluator = SimpleFilterEvaluator::try_new(&expr).unwrap();

        let input_1 = Arc::new(datatypes::arrow::array::Int64Array::from(vec![1, 2, 3])) as _;
        let result = evaluator.evaluate_array(&input_1).unwrap();
        assert_eq!(result, BooleanBuffer::from(vec![true, false, false]));

        let input_2 = Arc::new(datatypes::arrow::array::Int64Array::from(vec![1, 1, 1])) as _;
        let result = evaluator.evaluate_array(&input_2).unwrap();
        assert_eq!(result, BooleanBuffer::from(vec![true, true, true]));

        let input_3 = Arc::new(datatypes::arrow::array::Int64Array::new_null(0)) as _;
        let result = evaluator.evaluate_array(&input_3).unwrap();
        assert_eq!(result, BooleanBuffer::from(vec![]));
    }

    #[test]
    fn run_on_scalar() {
        let expr = Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::from_name("foo"))),
            op: Operator::Lt,
            right: Box::new(1i64.lit()),
        });
        let evaluator = SimpleFilterEvaluator::try_new(&expr).unwrap();

        let input_1 = ScalarValue::Int64(Some(1));
        let result = evaluator.evaluate_scalar(&input_1).unwrap();
        assert!(!result);

        let input_2 = ScalarValue::Int64(Some(0));
        let result = evaluator.evaluate_scalar(&input_2).unwrap();
        assert!(result);

        let input_3 = ScalarValue::Int64(None);
        let result = evaluator.evaluate_scalar(&input_3).unwrap();
        assert!(!result);
    }

    #[test]
    fn test_complex_filter_expression() {
        // Create an expression tree for: col = 'B' OR col = 'C' OR col = 'D'
        let col_eq_b = col("col").eq(lit("B"));
        let col_eq_c = col("col").eq(lit("C"));
        let col_eq_d = col("col").eq(lit("D"));

        // Build the OR chain
        let col_or_expr = col_eq_b.or(col_eq_c).or(col_eq_d);

        // Check that SimpleFilterEvaluator can handle OR chain
        let or_evaluator = SimpleFilterEvaluator::try_new(&col_or_expr).unwrap();
        assert_eq!(or_evaluator.column_name, "col");
        assert!(or_evaluator.is_or_eq_chain());
        assert_eq!(
            or_evaluator.literal_list_values().unwrap(),
            vec![Value::from("B"), Value::from("C"), Value::from("D")]
        );

        // Create a schema and batch for testing
        let schema = Schema::new(vec![Field::new("col", DataType::Utf8, false)]);
        let df_schema = DFSchema::try_from(schema.clone()).unwrap();
        let props = ExecutionProps::new();
        let physical_expr = create_physical_expr(
            &col_or_expr,
            &df_schema,
            &props,
            &PhysicalPlanningContext::default(),
        )
        .unwrap();

        // Create test data
        let col_data = Arc::new(datatypes::arrow::array::StringArray::from(vec![
            "B", "C", "E", "B", "C", "D", "F",
        ]));
        let batch = RecordBatch::try_new(Arc::new(schema), vec![col_data]).unwrap();
        let expected = datatypes::arrow::array::StringArray::from(vec!["B", "C", "B", "C", "D"]);

        // Filter the batch
        let filtered_batch = batch_filter(&batch, &physical_expr).unwrap();

        // Expected: rows with col in ("B", "C", "D")
        // That would be rows 0, 1, 3, 4, 5
        assert_eq!(filtered_batch.num_rows(), 5);

        let col_filtered = filtered_batch
            .column(0)
            .as_any()
            .downcast_ref::<datatypes::arrow::array::StringArray>()
            .unwrap();
        assert_eq!(col_filtered, &expected);
    }

    #[test]
    fn test_maybe_build_regex() {
        // Test case for RegexMatch (case sensitive, non-negative)
        let (regex, negative) = SimplePredicate::maybe_build_regex(
            Operator::RegexMatch,
            &ScalarValue::Utf8(Some("a.*b".to_string())),
        )
        .unwrap();
        assert!(regex.is_some());
        assert!(!negative);
        assert!(regex.unwrap().is_match("axxb").unwrap());

        // Test case for RegexIMatch (case insensitive, non-negative)
        let (regex, negative) = SimplePredicate::maybe_build_regex(
            Operator::RegexIMatch,
            &ScalarValue::Utf8(Some("a.*b".to_string())),
        )
        .unwrap();
        assert!(regex.is_some());
        assert!(!negative);
        assert!(regex.unwrap().is_match("AxxB").unwrap());

        // Test case for RegexNotMatch (case sensitive, negative)
        let (regex, negative) = SimplePredicate::maybe_build_regex(
            Operator::RegexNotMatch,
            &ScalarValue::Utf8(Some("a.*b".to_string())),
        )
        .unwrap();
        assert!(regex.is_some());
        assert!(negative);

        // Test case for RegexNotIMatch (case insensitive, negative)
        let (regex, negative) = SimplePredicate::maybe_build_regex(
            Operator::RegexNotIMatch,
            &ScalarValue::Utf8(Some("a.*b".to_string())),
        )
        .unwrap();
        assert!(regex.is_some());
        assert!(negative);

        // Test with empty regex pattern
        let (regex, negative) = SimplePredicate::maybe_build_regex(
            Operator::RegexMatch,
            &ScalarValue::Utf8(Some("".to_string())),
        )
        .unwrap();
        assert!(regex.is_none());
        assert!(!negative);

        // Test with non-regex operator
        let (regex, negative) = SimplePredicate::maybe_build_regex(
            Operator::Eq,
            &ScalarValue::Utf8(Some("a.*b".to_string())),
        )
        .unwrap();
        assert!(regex.is_none());
        assert!(!negative);

        // Invalid regex patterns are rejected on first evaluation, not at construction.
        let result = SimplePredicate::maybe_build_regex(
            Operator::RegexMatch,
            &ScalarValue::Utf8(Some("a(b".to_string())),
        );
        let invalid = result.unwrap().0.unwrap();
        assert_eq!(0, invalid.compilations());
        assert!(invalid.is_match("anything").is_err());
        assert!(invalid.is_match("anything").is_err());
        assert_eq!(
            1,
            invalid.compilations(),
            "invalid patterns are compiled only once"
        );

        // Test with non-string value
        let result = SimplePredicate::maybe_build_regex(
            Operator::RegexMatch,
            &ScalarValue::Int64(Some(123)),
        );
        assert!(result.is_err());

        // Test with null value
        let result =
            SimplePredicate::maybe_build_regex(Operator::RegexMatch, &ScalarValue::Utf8(None));
        assert!(result.is_err());
    }

    #[test]
    fn test_regex_match_dictionary_array() {
        use datatypes::arrow::array::StringDictionaryBuilder;

        // Create a StringDictionaryArray
        let mut builder = StringDictionaryBuilder::<UInt32Type>::new();
        builder.append("apple").unwrap();
        builder.append("banana").unwrap();
        builder.append("apple").unwrap();
        builder.append("cherry").unwrap();
        let dict_array = builder.finish();

        // Test regex that matches "apple"
        let regex = CompiledRegex::new(r"app.*").unwrap();
        let result = regexp_is_match_dictionary(&dict_array, Some(&regex)).unwrap();

        // Should match indices 0 and 2 (both "apple")
        assert_eq!(result.len(), 4);
        assert!(result.value(0)); // "apple"
        assert!(!result.value(1)); // "banana"
        assert!(result.value(2)); // "apple"
        assert!(!result.value(3)); // "cherry"

        // Test regex that matches "banana"
        let regex2 = CompiledRegex::new(r"ban.*").unwrap();
        let result2 = regexp_is_match_dictionary(&dict_array, Some(&regex2)).unwrap();

        assert!(!result2.value(0)); // "apple"
        assert!(result2.value(1)); // "banana"
        assert!(!result2.value(2)); // "apple"
        assert!(!result2.value(3)); // "cherry"

        // Test with no regex (should match all)
        let result3 = regexp_is_match_dictionary(&dict_array, None).unwrap();
        assert!(result3.value(0));
        assert!(result3.value(1));
        assert!(result3.value(2));
        assert!(result3.value(3));
    }

    #[test]
    fn test_regex_scan_masks_preserve_sql_null_semantics() {
        let plain = Arc::new(datatypes::arrow::array::StringArray::from(vec![
            Some("api"),
            Some("API"),
            Some("db"),
            None,
        ])) as ArrayRef;
        assert_regex_scan_masks(
            &plain,
            [
                vec![true, false, false, false],
                vec![true, true, false, false],
                vec![false, true, true, false],
                vec![false, false, true, false],
            ],
        );

        let dictionary = DictionaryArray::new(
            datatypes::arrow::array::UInt32Array::from(vec![
                Some(0),
                Some(1),
                Some(2),
                None,
                Some(3),
            ]),
            Arc::new(datatypes::arrow::array::StringArray::from(vec![
                Some("api"),
                Some("API"),
                Some("db"),
                None,
            ])),
        );
        let raw =
            regexp_is_match_dictionary(&dictionary, Some(&CompiledRegex::new("^api$").unwrap()))
                .unwrap();
        assert!(raw.is_null(3)); // null dictionary key
        assert!(raw.is_null(4)); // non-null key referencing a null dictionary value

        let dictionary = Arc::new(dictionary) as ArrayRef;
        assert_regex_scan_masks(
            &dictionary,
            [
                vec![true, false, false, false, false],
                vec![true, true, false, false, false],
                vec![false, true, true, false, false],
                vec![false, false, true, false, false],
            ],
        );

        let negative = regex_evaluator(Operator::RegexNotMatch);
        assert!(!negative.evaluate_scalar(&ScalarValue::Utf8(None)).unwrap());
    }

    fn assert_regex_scan_masks(input: &ArrayRef, expected: [Vec<bool>; 4]) {
        for (op, expected) in [
            Operator::RegexMatch,
            Operator::RegexIMatch,
            Operator::RegexNotMatch,
            Operator::RegexNotIMatch,
        ]
        .into_iter()
        .zip(expected)
        {
            assert_eq!(
                BooleanBuffer::from(expected),
                regex_evaluator(op).evaluate_array(input).unwrap(),
                "{op:?}"
            );
        }
    }

    fn regex_evaluator(op: Operator) -> SimpleFilterEvaluator {
        let expr = Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::from_name("host"))),
            op,
            right: Box::new("^api$".lit()),
        });
        SimpleFilterEvaluator::try_new(&expr).unwrap()
    }

    /// The sql expr `col =~ pattern` as the scan sees it, so the kernels run through the same
    /// predicate an evaluator builds.
    fn regex_column_evaluator(pattern: &str, op: Operator) -> SimpleFilterEvaluator {
        let expr = Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::from_name("host"))),
            op,
            right: Box::new(pattern.lit()),
        });
        SimpleFilterEvaluator::try_new(&expr).unwrap()
    }

    /// Reusing one cache must not change an answer: compare with `regex::Regex::is_match` over
    /// anchors, flags, empty matches, alternations and multi-byte UTF-8.
    #[test]
    fn test_compiled_regex_agrees_with_regex_crate() {
        let patterns = [
            "^",
            "$",
            "^$",
            ".*",
            "host.*",
            "(?i)host",
            "(?i)HOST-?A",
            "a|ab",
            "(?:ab)+",
            "a{2,3}",
            "\\bdb\\b",
            "[[:alpha:]]+",
            "\\p{Greek}",
            "日",
            "^.$",
            "(?s).",
            "(?m)^db$",
            "x?",
            "[^a-z]",
            "\\d+",
            "^\\s*$",
        ];
        let values = [
            "",
            "host-a",
            "HOST-A",
            "Host-a",
            "db",
            "a",
            "aa",
            "aaa",
            "ab",
            "abab",
            " ",
            "\t",
            "42",
            "host-42",
            "日",
            "日本語",
            "αβ",
            "x",
            "\n",
            "a\ndb\n",
            "-",
            "A",
        ];

        for pattern in patterns {
            let compiled = CompiledRegex::new(pattern).unwrap();
            let reference = Regex::new(pattern).unwrap();
            for value in values {
                assert_eq!(
                    reference.is_match(value),
                    compiled.is_match(value).unwrap(),
                    "{pattern:?} on {value:?}"
                );
            }
        }
    }

    /// A compiled regex and the evaluator holding it are shared by the threads evaluating one
    /// plan: both have to be `Send + Sync` without `unsafe`.
    #[test]
    fn test_compiled_regex_is_send_and_sync() {
        fn assert_send_sync<T: Send + Sync>() {}

        assert_send_sync::<CompiledRegex>();
        assert_send_sync::<SimpleFilterEvaluator>();
    }

    /// Asserts the kernel answers exactly what arrow's own kernel answers for `array`.
    fn assert_kernel_agrees_with_arrow<'a, S>(array: &'a S, pattern: &str)
    where
        &'a S: StringArrayType<'a>,
    {
        let expected =
            datatypes::compute::kernels::regexp::regexp_is_match_scalar(array, pattern, None)
                .unwrap();
        let compiled = compiled_or_match_all(pattern);
        let actual = regexp_is_match_scalar(array, compiled.as_ref()).unwrap();

        assert_eq!(expected, actual, "{pattern:?}");
    }

    /// Returns the compiled pattern, or `None` for the empty pattern, which matches every row and
    /// is how [`SimplePredicate::maybe_build_regex`] represents it.
    fn compiled_or_match_all(pattern: &str) -> Option<CompiledRegex> {
        (!pattern.is_empty()).then(|| CompiledRegex::new(pattern).unwrap())
    }

    /// The array kernels agree with arrow's kernel row by row, including for `NULL`s and for
    /// sliced arrays whose values do not start at offset 0.
    #[test]
    fn test_regex_array_kernels_agree_with_arrow() {
        let values = vec![Some("host-a"), None, Some(""), Some("db"), Some("host-b")];
        let patterns = ["host.*", "^host-a$", "(?i)HOST.*", "^$", "日", ""];

        let plain = StringArray::from(values.clone());
        let large = LargeStringArray::from(values.clone());
        let view = StringViewArray::from(values.clone());
        for pattern in patterns {
            assert_kernel_agrees_with_arrow(&plain, pattern);
            assert_kernel_agrees_with_arrow(&large, pattern);
            assert_kernel_agrees_with_arrow(&view, pattern);

            // A slice: row 0 is `NULL` and the first value starts at a non-zero offset in the
            // values buffer, which the kernel must honour instead of assuming row 0 is offset 0.
            let sliced = plain.slice(1, 3);
            assert!(sliced.value_offsets()[0] > 0);
            assert!(sliced.is_null(0));
            assert_kernel_agrees_with_arrow(&sliced, pattern);
        }
    }

    /// The dictionary kernel sees the same values as the scalar kernel, and therefore as arrow:
    /// a `NULL` key, a key pointing at a `NULL` dictionary value, and a sliced dictionary array.
    #[test]
    fn test_dictionary_kernel_agrees_with_the_scalar_kernel() {
        let values = Arc::new(StringArray::from(vec![
            Some("api"),
            Some("API"),
            Some("db"),
            None,
        ]));
        let keys = UInt32Array::from(vec![Some(0), Some(1), Some(3), None, Some(2)]);
        let dictionary = DictionaryArray::new(keys, values);
        let patterns = ["^api$", "(?i)^api$", "db", "日", ""];

        for pattern in patterns {
            assert_dictionary_kernel_agrees_with_the_scalar_kernel(&dictionary, pattern);
            // A slice whose rows are a key pointing at a `NULL` dictionary value and then a
            // `NULL` key. Both are SQL `NULL`, which only the logical nulls of a dictionary show.
            let sliced = dictionary.slice(1, 3);
            let logical_nulls = sliced.logical_nulls().unwrap();
            assert!(!sliced.is_null(1));
            assert!(logical_nulls.is_null(1));
            assert!(logical_nulls.is_null(2));
            assert_dictionary_kernel_agrees_with_the_scalar_kernel(&sliced, pattern);
        }
    }

    /// Asserts the dictionary kernel answers what the scalar kernel answers on the values the
    /// dictionary stands for. Arrow's own kernel takes no dictionary, but
    /// [`test_regex_array_kernels_agree_with_arrow`] pins the scalar kernel to it.
    fn assert_dictionary_kernel_agrees_with_the_scalar_kernel(
        dictionary: &DictionaryArray<UInt32Type>,
        pattern: &str,
    ) {
        let values = dictionary
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let nulls = dictionary.logical_nulls();
        let materialized: StringArray = (0..dictionary.len())
            .map(|i: usize| {
                let is_null = nulls.as_ref().is_some_and(|nulls| nulls.is_null(i));
                (!is_null).then(|| {
                    values
                        .value(dictionary.keys().values()[i] as usize)
                        .to_string()
                })
            })
            .collect();

        let compiled = compiled_or_match_all(pattern);
        let expected = regexp_is_match_scalar(&materialized, compiled.as_ref()).unwrap();
        let actual = regexp_is_match_dictionary(dictionary, compiled.as_ref()).unwrap();

        assert_same_boolean_rows(&expected, &actual, pattern);
    }

    /// Asserts two boolean arrays hold the same value in every row, `NULL` included.
    fn assert_same_boolean_rows(expected: &BooleanArray, actual: &BooleanArray, pattern: &str) {
        assert_eq!(expected.len(), actual.len(), "{pattern:?}");
        for i in 0..expected.len() {
            assert_eq!(
                (expected.is_valid(i), expected.value(i)),
                (actual.is_valid(i), actual.value(i)),
                "{pattern:?} row {i}"
            );
        }
    }

    /// A scan evaluates one expression per array, so the cache is acquired once per array and not
    /// once per row: 100 arrays of 3 rows cost 100 acquisitions, each searching 3 values.
    #[test]
    #[allow(clippy::print_stdout)]
    fn test_evaluator_borrows_the_cache_once_per_array() {
        let evaluator = regex_column_evaluator("api|db", Operator::RegexMatch);
        let SimplePredicate::Comparison {
            regex: Some(compiled),
            ..
        } = &evaluator.predicate
        else {
            panic!("the evaluator holds a regex");
        };
        assert_eq!(0, compiled.cache_acquisitions());
        assert_eq!(0, compiled.compilations());

        let array = Arc::new(StringArray::from(vec![Some("api"), None, Some("db")])) as ArrayRef;
        let cloned = evaluator.clone();
        for arrays in 1..=100 {
            let current = if arrays % 2 == 0 { &cloned } else { &evaluator };
            assert_eq!(
                BooleanBuffer::from(vec![true, false, true]),
                current.evaluate_array(&array).unwrap()
            );
            assert_eq!(
                arrays,
                compiled.cache_acquisitions(),
                "{arrays} arrays must cost {arrays} cache acquisitions, not one per row"
            );
            assert_eq!(1, compiled.compilations());
        }
        println!(
            "arrays: 100; cache acquisitions: {}; compilations: {}",
            compiled.cache_acquisitions(),
            compiled.compilations()
        );
    }

    /// Invalid patterns are errors at evaluation, not silently rejected during construction.
    #[test]
    fn test_invalid_regex_is_reported_on_first_evaluation() {
        let evaluator = regex_column_evaluator("a(b", Operator::RegexMatch);
        let SimplePredicate::Comparison {
            regex: Some(compiled),
            ..
        } = &evaluator.predicate
        else {
            panic!("missing regex");
        };
        let array = Arc::new(StringArray::from(vec!["abc"])) as ArrayRef;
        assert_eq!(0, compiled.compilations());
        for _ in 0..2 {
            assert!(evaluator.evaluate_array(&array).is_err());
        }
        assert_eq!(1, compiled.compilations());
        assert_eq!(0, compiled.cache_acquisitions());
    }

    /// Empty patterns use the match-all branch without compiling or checking out a cache.
    #[test]
    fn test_empty_regex_does_not_initialize_a_cache() {
        let evaluator = regex_column_evaluator("", Operator::RegexMatch);
        let SimplePredicate::Comparison { regex, .. } = &evaluator.predicate else {
            panic!("missing comparison");
        };
        assert!(regex.is_none());
        let array = Arc::new(StringArray::from(vec![Some(""), None, Some("日本")])) as ArrayRef;
        for _ in 0..100 {
            assert_eq!(
                BooleanBuffer::from(vec![true, false, true]),
                evaluator.evaluate_array(&array).unwrap()
            );
        }
    }

    /// Dictionary arrays also check out exactly one cache, including for null keys and values.
    #[test]
    #[allow(clippy::print_stdout)]
    fn test_dictionary_evaluator_borrows_cache_once_per_array() {
        let evaluator = regex_column_evaluator("api|db", Operator::RegexNotMatch);
        let SimplePredicate::Comparison {
            regex: Some(compiled),
            ..
        } = &evaluator.predicate
        else {
            panic!("missing regex");
        };
        let array = Arc::new(DictionaryArray::new(
            UInt32Array::from(vec![Some(0), None, Some(1), Some(2)]),
            Arc::new(StringArray::from(vec![Some("api"), None, Some("other")])),
        )) as ArrayRef;
        for _ in 0..100 {
            assert_eq!(
                BooleanBuffer::from(vec![false, false, false, true]),
                evaluator.evaluate_array(&array).unwrap()
            );
        }
        assert_eq!(1, compiled.compilations());
        assert_eq!(100, compiled.cache_acquisitions());
        println!(
            "dictionary arrays: 100; cache acquisitions: {}; compilations: {}",
            compiled.cache_acquisitions(),
            compiled.compilations()
        );
    }

    /// Several arrays can be in flight at once because a pool hands out one independent cache per
    /// checkout. A single `Mutex<meta::Cache>` held for the array loop could not hand out a second
    /// cache before the first array finished, so this test needs no timing.
    #[test]
    fn test_cache_pool_hands_out_independent_caches() {
        let compiled = CompiledRegex::new("^api$").unwrap();
        let program = compiled.program().unwrap();
        let mut caches: Vec<_> = (0..8).map(|_| compiled.get_cache(program)).collect();

        // Every cache is usable while all the others are still checked out.
        for cache in &mut caches {
            assert!(program.is_match_with(cache, "api"));
            assert!(!program.is_match_with(cache, "db"));
        }
        assert_eq!(8, compiled.cache_acquisitions());
        assert_eq!(1, compiled.compilations());
    }

    /// Prove eight evaluations reach the array kernel with their own checked-out cache at the
    /// same time. A shared mutex held over the loop cannot pass the barrier and times out.
    #[test]
    #[allow(clippy::print_stdout)]
    fn test_evaluator_cache_pool_allows_parallel_arrays() {
        use std::sync::{Condvar, Mutex};
        use std::time::Duration;

        const THREADS: usize = 8;
        const ARRAYS_PER_THREAD: usize = 5;
        let evaluator = Arc::new(regex_column_evaluator("^api$", Operator::RegexMatch));
        let SimplePredicate::Comparison {
            regex: Some(compiled),
            ..
        } = &evaluator.predicate
        else {
            panic!("missing regex");
        };
        let rendezvous = Arc::new((Mutex::new((0usize, 0usize, false)), Condvar::new()));
        let in_kernel = Arc::clone(&rendezvous);
        assert!(
            compiled
                .after_cache_acquired
                .set(Arc::new(move || {
                    let (lock, wake) = &*in_kernel;
                    let mut state = lock.lock().unwrap();
                    if state.2 {
                        return;
                    }
                    state.0 += 1;
                    state.1 = state.1.max(state.0);
                    if state.0 == THREADS {
                        state.2 = true;
                        wake.notify_all();
                    } else {
                        let (guard, _) = wake
                            .wait_timeout_while(state, Duration::from_secs(5), |state| !state.2)
                            .unwrap();
                        state = guard;
                    }
                    state.0 -= 1;
                }))
                .is_ok()
        );
        let array = Arc::new(StringArray::from(vec![Some("api"), None, Some("db")])) as ArrayRef;
        std::thread::scope(|scope| {
            for _ in 0..THREADS {
                let evaluator = Arc::clone(&evaluator);
                let array = Arc::clone(&array);
                scope.spawn(move || {
                    for _ in 0..ARRAYS_PER_THREAD {
                        assert_eq!(
                            BooleanBuffer::from(vec![true, false, false]),
                            evaluator.evaluate_array(&array).unwrap()
                        );
                    }
                });
            }
        });
        let state = rendezvous.0.lock().unwrap();
        assert_eq!(
            THREADS, state.1,
            "all threads must hold a cache concurrently"
        );
        assert_eq!(1, compiled.compilations());
        assert_eq!(THREADS * ARRAYS_PER_THREAD, compiled.cache_acquisitions());
        println!(
            "peak concurrent kernels: {}; compilations: {}; cache acquisitions: {}",
            state.1,
            compiled.compilations(),
            compiled.cache_acquisitions()
        );
    }

    /// One evaluator is evaluated by several threads at once during a scan, each borrowing its own
    /// cache.
    #[test]
    fn test_evaluator_matches_from_several_threads() {
        let evaluator = Arc::new(regex_column_evaluator("^api$", Operator::RegexMatch));
        let array = Arc::new(StringArray::from(vec![
            Some("api"),
            Some("API"),
            None,
            Some("db"),
        ])) as ArrayRef;
        let expected = BooleanBuffer::from(vec![true, false, false, false]);

        std::thread::scope(|scope| {
            for _ in 0..8 {
                let evaluator = Arc::clone(&evaluator);
                let array = Arc::clone(&array);
                let expected = expected.clone();
                scope.spawn(move || {
                    for _ in 0..100 {
                        assert_eq!(expected, evaluator.evaluate_array(&array).unwrap());
                    }
                });
            }
        });
    }
}
