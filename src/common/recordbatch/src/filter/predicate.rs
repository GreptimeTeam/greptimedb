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

use datafusion_common::ScalarValue;
use datafusion_common::arrow::array::{ArrayRef, Datum, Scalar};
use datafusion_common::arrow::buffer::BooleanBuffer;
use datafusion_common::arrow::compute::kernels::cmp;
use datafusion_common::cast::as_string_array;
use datafusion_expr::{Expr, Operator};
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::expressions::{Column as PhysicalColumn, InListExpr};
use datatypes::arrow::array::{
    Array, ArrayAccessor, ArrayData, BooleanArray, BooleanBufferBuilder, DictionaryArray,
    RecordBatch, StringArrayType, UInt32Array,
};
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
    OrEqChain {
        literals: Vec<Scalar<ArrayRef>>,
    },
    InList(InList),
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
                    return Some(Self::OrEqChain { literals: lhs });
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
                Self::check_column(&in_list.expr, column_type)?;
                let mut literals = Vec::with_capacity(in_list.list.len());
                for member in &in_list.list {
                    let Expr::Literal(literal, _) = member else {
                        return None;
                    };
                    literals.push(literal.clone());
                }
                // Standalone IN only: a list nested in an `OR` stays an `Or` node, so a mixed
                // disjunction never exposes a partial literal list to the primary-key codec.
                Some(Self::InList(InList::try_new(literals, column_type)?))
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

    fn literal_scalar(literal: &ScalarValue) -> Option<Scalar<ArrayRef>> {
        datafusion_common::utils::normalize_float_zero_scalar(literal.clone())
            .to_scalar()
            .ok()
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

    fn equality_literals(&self) -> Option<Vec<Scalar<ArrayRef>>> {
        match self {
            Self::Comparison {
                literal,
                op: Operator::Eq,
                ..
            } => Some(vec![literal.clone()]),
            Self::OrEqChain { literals } => Some(literals.clone()),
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
            Self::OrEqChain { literals } => {
                let mut result = BooleanArray::from(vec![false; len]);
                for literal in literals {
                    let rhs = cmp::eq(input, literal).context(ArrowComputeSnafu)?;
                    result = or_kleene(&result, &rhs).context(ArrowComputeSnafu)?;
                }
                Ok(result)
            }
            Self::InList(in_list) => in_list.evaluate(input, len),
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

/// A standalone `col IN (...)` list, answered from its distinct literals.
///
/// Only value types whose equality is exact set membership are admitted: the integers, dates,
/// booleans, the string variants and timestamps. Floats are declined because this evaluator
/// treats `-0.0` and `+0.0` as equal while a `to_bits()` set would not; binary and nested types
/// are declined as well, and so is any list with a `NULL` member, which would leave unmatched
/// rows `NULL` instead of `false`.
#[derive(Debug, Clone)]
pub(crate) struct InList {
    /// The admitted literals; a UInt32 list is sorted and deduplicated.
    literals: Vec<ScalarValue>,
    /// The distinct literals, keyed for single-value probes outside a UInt32 list.
    members: Arc<HashSet<ScalarValue>>,
    /// The batch evaluator, built once from the admitted literals.
    expr: Arc<InListExpr>,
    /// Schema of a plain batch holding the list's value type.
    schema: Arc<Schema>,
}

impl InList {
    /// Builds an IN list, or `None` when the list cannot be answered from a hash set.
    ///
    /// `column_type` is the column's resolved type when the caller knows it; a dictionary column
    /// matches through its value type, and the literals must then hold that type.
    pub(crate) fn try_new(
        literals: Vec<ScalarValue>,
        column_type: Option<&DataType>,
    ) -> Option<Self> {
        let mut values = Vec::with_capacity(literals.len());
        let mut value_type = None;
        for literal in literals {
            let value = match literal {
                ScalarValue::Dictionary(_, value) => *value,
                value => value,
            };
            if value.is_null() || !Self::supports(&value.data_type()) {
                return None;
            }
            match &value_type {
                Some(value_type) => {
                    if value_type != &value.data_type() {
                        return None;
                    }
                }
                None => value_type = Some(value.data_type()),
            }
            values.push(value);
        }
        let value_type = value_type?;
        if let Some(column_type) = column_type
            && Self::value_type_of(column_type) != &value_type
        {
            return None;
        }
        let is_uint32 = value_type == DataType::UInt32;
        let values = if is_uint32 {
            let mut uint32_values = Vec::with_capacity(values.len());
            for value in &values {
                let ScalarValue::UInt32(Some(value)) = value else {
                    return None;
                };
                uint32_values.push(*value);
            }
            uint32_values.sort_unstable();
            uint32_values.dedup();
            uint32_values
                .into_iter()
                .map(|value| ScalarValue::UInt32(Some(value)))
                .collect()
        } else {
            values
        };
        let array = ScalarValue::iter_to_array(values.iter().cloned()).ok()?;
        let schema = Arc::new(Schema::new(vec![Field::new(
            IN_LIST_COLUMN,
            value_type,
            true,
        )]));
        let column = Arc::new(PhysicalColumn::new(IN_LIST_COLUMN, 0));
        let expr = InListExpr::try_new_from_array(column, array, false, &schema).ok()?;
        let members = if is_uint32 {
            HashSet::new()
        } else {
            values.iter().cloned().collect::<HashSet<_>>()
        };
        Some(Self {
            literals: values,
            members: Arc::new(members),
            expr: Arc::new(expr),
            schema,
        })
    }

    /// The admitted literals; a UInt32 list is sorted and deduplicated.
    pub(crate) fn literals(&self) -> &[ScalarValue] {
        &self.literals
    }

    fn value_type(&self) -> &DataType {
        self.schema.field(0).data_type()
    }

    /// Whether a literal of `data_type` can be probed from a hash set.
    fn supports(data_type: &DataType) -> bool {
        matches!(
            data_type,
            DataType::Boolean
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Date32
                | DataType::Date64
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
                | DataType::Timestamp(..)
        )
    }

    /// The type whose values a column of `data_type` holds.
    fn value_type_of(data_type: &DataType) -> &DataType {
        match data_type {
            DataType::Dictionary(_, value_type) => value_type,
            data_type => data_type,
        }
    }

    fn evaluate(&self, input: &impl Datum, len: usize) -> Result<BooleanArray> {
        let array = input.get().0;
        if len == 1 {
            // One value: a membership probe is O(1), with no one-row batch to build.
            let value = ScalarValue::try_from_array(array, 0)
                .map_err(datafusion_error_to_arrow)
                .context(ArrowComputeSnafu)?;
            return Ok(BooleanArray::from(vec![self.contains(&value)?]));
        }
        if self.value_type() == &DataType::UInt32
            && let Some(array) = array.as_any().downcast_ref::<UInt32Array>()
        {
            return Ok(self.uint32_mask(array));
        }

        // A dictionary batch keeps its own type in the batch schema; the static filter unwraps it
        // and gathers the value mask through the keys.
        let schema = match array.data_type() {
            data_type if data_type == self.value_type() => self.schema.clone(),
            DataType::Dictionary(_, value_type) if **value_type == *self.value_type() => {
                Arc::new(Schema::new(vec![Field::new(
                    IN_LIST_COLUMN,
                    array.data_type().clone(),
                    true,
                )]))
            }
            data_type => {
                return Err(ArrowError::CastError(format!(
                    "Cannot evaluate an IN list of {:?} on a batch of {data_type:?}",
                    self.value_type()
                )))
                .context(ArrowComputeSnafu);
            }
        };
        let batch =
            RecordBatch::try_new(schema, vec![array.slice(0, len)]).context(ArrowComputeSnafu)?;
        let matched = self
            .expr
            .evaluate(&batch)
            .map_err(datafusion_error_to_arrow)
            .context(ArrowComputeSnafu)?
            .into_array(len)
            .map_err(datafusion_error_to_arrow)
            .context(ArrowComputeSnafu)?;
        matched
            .as_any()
            .downcast_ref::<BooleanArray>()
            .cloned()
            .ok_or_else(|| ArrowError::CastError(format!("IN list gave {:?}", matched.data_type())))
            .context(ArrowComputeSnafu)
    }

    fn uint32_mask(&self, array: &UInt32Array) -> BooleanArray {
        let mut matched = BooleanBufferBuilder::new(array.len());
        for (index, &value) in array.values().iter().enumerate() {
            matched.append(array.is_valid(index) && self.uint32_contains(value));
        }
        BooleanArray::new(matched.finish(), array.nulls().cloned())
    }

    fn uint32_contains(&self, value: u32) -> bool {
        self.literals
            .binary_search_by(|literal| match literal {
                ScalarValue::UInt32(Some(literal)) => literal.cmp(&value),
                _ => unreachable!("a UInt32 IN list holds only UInt32 literals"),
            })
            .is_ok()
    }

    /// Probes one value; a `NULL` of the list's type is not a match.
    ///
    /// A value of another type is an invalid comparison, as it is for the `cmp` kernels: Arrow
    /// rejects the types before it looks at nulls, so a typed `NULL` of another type must not
    /// become a non-match either.
    fn contains(&self, value: &ScalarValue) -> Result<bool> {
        let value = match value {
            ScalarValue::Dictionary(_, value) => value.as_ref(),
            value => value,
        };
        if value.data_type() != *self.value_type() {
            return Err(ArrowError::CastError(format!(
                "Cannot probe an IN list of {:?} with {:?}",
                self.value_type(),
                value.data_type()
            )))
            .context(ArrowComputeSnafu);
        }
        if value.is_null() {
            return Ok(false);
        }
        if let ScalarValue::UInt32(Some(id)) = value
            && self.value_type() == &DataType::UInt32
        {
            return Ok(self.uint32_contains(*id));
        }
        Ok(self.members.contains(value))
    }
}

/// Column name of the one-column batch the `InListExpr` is evaluated on.
const IN_LIST_COLUMN: &str = "value";

fn datafusion_error_to_arrow(error: datafusion_common::DataFusionError) -> ArrowError {
    ArrowError::ComputeError(error.to_string())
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
    use datafusion_common::arrow::array::ArrayRef;
    use datafusion_common::arrow::buffer::BooleanBuffer;
    use datafusion_common::{Column, DFSchema, ScalarValue};
    use datatypes::arrow::array::{
        Array, BooleanArray, Date32Array, Date64Array, DictionaryArray, Int8Array, Int32Array,
        LargeStringArray, RecordBatch, StringArray, StringArrayType, StringViewArray,
        TimestampMillisecondArray, TimestampNanosecondArray, UInt32Array, UInt64Array,
    };
    use datatypes::arrow::datatypes::{DataType, Field, Int8Type, Schema, TimeUnit, UInt32Type};
    use datatypes::value::Value;
    use regex::Regex;

    use crate::filter::predicate::{
        CompiledRegex, SimplePredicate, regexp_is_match_dictionary, regexp_is_match_scalar,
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
        // `NOT IN` is declined because the list is negated.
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
    fn uint32_in_list_is_a_standalone_equality_list() {
        let column_type = |name: &str| (name == "__table_id").then_some(DataType::UInt32);
        let in_list =
            col("__table_id").in_list(vec![lit(10u32), lit(11u32), lit(12u32), lit(13u32)], false);
        let evaluator =
            SimpleFilterEvaluator::try_new_with_column_type(&in_list, &column_type).unwrap();
        assert!(!evaluator.is_or_eq_chain());
        assert_eq!(
            evaluator.literal_list_values().unwrap(),
            vec![
                Value::UInt32(10),
                Value::UInt32(11),
                Value::UInt32(12),
                Value::UInt32(13),
            ]
        );
        let input: ArrayRef = Arc::new(UInt32Array::from(vec![
            Some(9),
            Some(10),
            None,
            Some(13),
            Some(14),
            Some(511),
            Some(512),
        ]));
        let assert_matches = |evaluator: &SimpleFilterEvaluator, expected: &[bool]| {
            let nullable = evaluator.predicate.evaluate(&input, input.len()).unwrap();
            assert!(
                nullable.is_null(2),
                "IN must keep SQL null until the scan mask"
            );
            let mask = evaluator.evaluate_array(&input).unwrap();
            assert_eq!(mask, BooleanBuffer::from(expected.to_vec()));
            for (i, matched) in mask.iter().enumerate() {
                let scalar = ScalarValue::try_from_array(&input, i).unwrap();
                assert_eq!(evaluator.evaluate_scalar(&scalar).unwrap(), matched);
            }
        };
        assert_matches(&evaluator, &[false, true, false, true, false, false, false]);

        let mut literals = Vec::new();
        for value in (0..512u32).rev() {
            literals.push(lit(value));
            if value % 7 == 0 {
                literals.push(lit(value));
            }
        }
        let large = col("__table_id").in_list(literals, false);
        let large = SimpleFilterEvaluator::try_new_with_column_type(&large, &column_type).unwrap();
        assert_eq!(
            large.literal_list_values().unwrap(),
            (0..512u32).map(Value::UInt32).collect::<Vec<_>>()
        );
        assert_matches(&large, &[true, true, false, true, true, true, false]);

        let mixed = in_list.clone().or(col("__table_id").eq(lit(14u32)));
        let mixed = SimpleFilterEvaluator::try_new_with_column_type(&mixed, &column_type).unwrap();
        assert!(mixed.literal_list_values().is_none());

        for expr in [
            col("__table_id").in_list(vec![lit(10u32), lit(11u32)], true),
            col("__table_id").in_list(Vec::<Expr>::new(), false),
            col("__table_id").in_list(vec![lit(10u32), lit(ScalarValue::UInt32(None))], false),
            col("__table_id").in_list(vec![lit(10u32), lit(11i64)], false),
            col("__table_id").in_list(vec![lit(10u32), col("other")], false),
        ] {
            assert!(
                SimpleFilterEvaluator::try_new_with_column_type(&expr, &column_type).is_none(),
                "{expr}"
            );
        }
        assert!(
            SimpleFilterEvaluator::try_new_with_column_type(&in_list, &|_| Some(DataType::Int64))
                .is_none()
        );
        assert_eq!(
            SimpleFilterEvaluator::try_new(&in_list)
                .unwrap()
                .literal_list_values()
                .unwrap(),
            vec![
                Value::UInt32(10),
                Value::UInt32(11),
                Value::UInt32(12),
                Value::UInt32(13),
            ]
        );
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

    /// The mask of the merge-base equality disjunction: one comparison per literal, `OR`-ed with
    /// SQL null propagation. `IN` lists must agree with it.
    fn per_literal_mask(literals: &[ScalarValue], input: &ArrayRef) -> BooleanArray {
        use datafusion_common::arrow::compute::kernels::cmp;
        use datatypes::compute::or_kleene;

        let mut result = BooleanArray::from(vec![false; input.len()]);
        for literal in literals {
            let literal = literal.to_scalar().expect("a literal is scalar");
            let rhs = cmp::eq(input, &literal).expect("the types compare");
            result = or_kleene(&result, &rhs).expect("the masks combine");
        }
        result
    }

    fn in_list_expr(literals: &[ScalarValue]) -> Expr {
        col("c").in_list(literals.iter().cloned().map(lit).collect(), false)
    }

    fn assert_in_list_matches_per_literal(name: &str, input: &ArrayRef, literals: &[ScalarValue]) {
        let expr = in_list_expr(literals);
        let evaluator = SimpleFilterEvaluator::try_new_with_column_type(&expr, &|_| {
            Some(input.data_type().clone())
        })
        .unwrap_or_else(|| panic!("{name}: {expr} must be admitted"));

        let expected = per_literal_mask(literals, input)
            .iter()
            .map(|matched| matched.unwrap_or(false))
            .collect::<Vec<_>>();
        let mask = evaluator.evaluate_array(input).unwrap();
        assert_eq!(expected, mask.iter().collect::<Vec<_>>(), "{name}");
        for row in 0..input.len() {
            let scalar = ScalarValue::try_from_array(input, row).unwrap();
            assert_eq!(
                evaluator.evaluate_scalar(&scalar).unwrap(),
                mask.value(row),
                "{name}, row={row}"
            );
        }
    }

    #[test]
    fn in_list_admits_standalone_hash_lists() {
        let in_list = col("label").in_list(vec![lit(""), lit("lo")], false);
        let evaluator = SimpleFilterEvaluator::try_new(&in_list).unwrap();
        assert_eq!(
            vec![Value::from(""), Value::from("lo")],
            evaluator.literal_list_values().unwrap()
        );

        // A cast column is supported only when its column type resolves; a lossless string
        // dictionary is the supported wrapper of the same value type.
        let cast = Expr::Cast(datafusion::logical_expr::Cast::new(
            Box::new(col("absent")),
            DataType::Utf8,
        ));
        let expr = cast.in_list(vec![lit("a"), lit("b")], false);
        assert!(SimpleFilterEvaluator::try_new_with_column_type(&expr, &|_| None).is_none());
        assert!(
            SimpleFilterEvaluator::try_new_with_column_type(&expr, &|_| Some(DataType::Utf8))
                .is_some()
        );
        let dictionary = DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8));
        assert!(
            SimpleFilterEvaluator::try_new_with_column_type(&expr, &|_| Some(dictionary.clone()))
                .is_some()
        );
    }

    #[test]
    fn in_list_declines_lists_without_an_exact_set() {
        let float32 = |value: f32| lit(ScalarValue::Float32(Some(value)));
        let float = |value: f64| lit(ScalarValue::Float64(Some(value)));
        let list = |value: i32| {
            lit(ScalarValue::List(ScalarValue::new_list(
                &[ScalarValue::Int32(Some(value))],
                &DataType::Int32,
                true,
            )))
        };
        let nested = DataType::List(Arc::new(Field::new("item", DataType::Int32, true)));
        for (expr, column_type) in [
            // `NOT IN`.
            (
                col("label").in_list(vec![lit("a"), lit("b")], true),
                DataType::Utf8,
            ),
            // An empty list, and a member that is not a literal.
            (
                col("label").in_list(Vec::<Expr>::new(), false),
                DataType::Utf8,
            ),
            (
                col("label").in_list(vec![lit("a"), col("other")], false),
                DataType::Utf8,
            ),
            // A `NULL` member leaves unmatched rows `NULL` rather than `false`.
            (
                col("label").in_list(vec![lit("a"), lit(ScalarValue::Utf8(None))], false),
                DataType::Utf8,
            ),
            // Literals of different value types.
            (
                col("label").in_list(
                    vec![
                        lit(ScalarValue::Utf8(Some("a".to_string()))),
                        lit(ScalarValue::LargeUtf8(Some("a".to_string()))),
                    ],
                    false,
                ),
                DataType::Utf8,
            ),
            // Floats, binary and nested types have no exact set here.
            (
                col("f").in_list(vec![float(0.0), float(1.0)], false),
                DataType::Float64,
            ),
            (
                col("f").in_list(vec![float32(-0.0), float32(0.0)], false),
                DataType::Float32,
            ),
            (
                col("b").in_list(
                    vec![
                        lit(ScalarValue::Binary(Some(vec![1]))),
                        lit(ScalarValue::Binary(Some(vec![2]))),
                    ],
                    false,
                ),
                DataType::Binary,
            ),
            (
                col("d").in_list(
                    vec![
                        lit(ScalarValue::Decimal128(Some(1), 10, 2)),
                        lit(ScalarValue::Decimal128(Some(2), 10, 2)),
                    ],
                    false,
                ),
                DataType::Decimal128(10, 2),
            ),
            (col("l").in_list(vec![list(1), list(2)], false), nested),
        ] {
            assert!(
                SimplePredicate::try_new(&expr, Some(&column_type)).is_none(),
                "{expr}"
            );
            assert!(
                SimpleFilterEvaluator::try_new(&expr).is_none(),
                "a typeless list is declined for the same reason: {expr}"
            );
        }

        // The literals must hold the resolved column's value type; the supported dictionary
        // wrapper of the same value type keeps the admission.
        let ints = || col("n").in_list(vec![lit(1_i64), lit(2_i64)], false);
        assert!(SimplePredicate::try_new(&ints(), Some(&DataType::Float64)).is_none());
        assert!(SimplePredicate::try_new(&ints(), None).is_some());
        let dictionary =
            DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Int64));
        assert!(SimplePredicate::try_new(&ints(), Some(&dictionary)).is_some());

        // A typeless list is admitted for its own literal type only.
        let strings = || col("label").in_list(vec![lit("a"), lit("b")], false);
        assert!(SimplePredicate::try_new(&strings(), Some(&DataType::LargeUtf8)).is_none());
        assert!(SimplePredicate::try_new(&strings(), None).is_some());
    }

    #[test]
    fn in_list_matches_per_literal_comparison() {
        let strings = vec![Some("lo"), Some("eth0"), None, Some(""), Some("lo")];
        // A duplicate literal, a literal no row carries, and the empty string.
        let members = ["eth0", "eth0", "absent", ""];
        let literals = |literal: fn(&str) -> ScalarValue| {
            members
                .iter()
                .map(|member| literal(member))
                .collect::<Vec<_>>()
        };
        assert_in_list_matches_per_literal(
            "utf8",
            &(Arc::new(StringArray::from(strings.clone())) as ArrayRef),
            &literals(|value| ScalarValue::Utf8(Some(value.to_string()))),
        );
        assert_in_list_matches_per_literal(
            "large utf8",
            &(Arc::new(LargeStringArray::from(strings.clone())) as ArrayRef),
            &literals(|value| ScalarValue::LargeUtf8(Some(value.to_string()))),
        );
        assert_in_list_matches_per_literal(
            "utf8 view",
            &(Arc::new(StringViewArray::from(strings.clone())) as ArrayRef),
            &literals(|value| ScalarValue::Utf8View(Some(value.to_string()))),
        );

        // Dictionary columns: a `NULL` key, a repeated key and a value no literal carries.
        let utf8 = |value: &str| ScalarValue::Utf8(Some(value.to_string()));
        assert_in_list_matches_per_literal(
            "dictionary uint32 keys",
            &(Arc::new(DictionaryArray::<UInt32Type>::new(
                UInt32Array::from(vec![Some(0), Some(1), None, Some(2), Some(0)]),
                Arc::new(StringArray::from(vec![
                    Some("lo"),
                    Some("eth0"),
                    Some("unused"),
                    Some(""),
                ])),
            )) as ArrayRef),
            &[utf8("eth0"), utf8("eth0"), utf8("absent"), utf8("")],
        );
        assert_in_list_matches_per_literal(
            "dictionary int8 keys",
            &(Arc::new(DictionaryArray::<Int8Type>::new(
                Int8Array::from(vec![Some(1), Some(0), None, Some(0)]),
                Arc::new(StringArray::from(vec![Some("lo"), Some("eth0")])),
            )) as ArrayRef),
            &[utf8("eth0"), utf8("lo")],
        );
        assert_in_list_matches_per_literal(
            "int32",
            &(Arc::new(Int32Array::from(vec![Some(1), Some(-2), None, Some(7)])) as ArrayRef),
            &[
                ScalarValue::Int32(Some(-2)),
                ScalarValue::Int32(Some(7)),
                ScalarValue::Int32(Some(7)),
            ],
        );
        assert_in_list_matches_per_literal(
            "uint64 above i64::MAX",
            &(Arc::new(UInt64Array::from(vec![
                Some(u64::MAX),
                Some(0),
                None,
                Some(42),
            ])) as ArrayRef),
            &[
                ScalarValue::UInt64(Some(u64::MAX)),
                ScalarValue::UInt64(Some(42)),
            ],
        );
        assert_in_list_matches_per_literal(
            "boolean",
            &(Arc::new(BooleanArray::from(vec![Some(true), Some(false), None])) as ArrayRef),
            &[ScalarValue::Boolean(Some(true))],
        );
        assert_in_list_matches_per_literal(
            "date32",
            &(Arc::new(Date32Array::from(vec![Some(1), Some(2), None, Some(3)])) as ArrayRef),
            &[ScalarValue::Date32(Some(2)), ScalarValue::Date32(Some(9))],
        );
        assert_in_list_matches_per_literal(
            "date64",
            &(Arc::new(Date64Array::from(vec![Some(1), Some(2), None, Some(3)])) as ArrayRef),
            &[ScalarValue::Date64(Some(3))],
        );
        assert_in_list_matches_per_literal(
            "timestamp millisecond",
            &(Arc::new(TimestampMillisecondArray::from(vec![
                Some(1_000),
                Some(2_000),
                None,
                Some(1_000),
            ])) as ArrayRef),
            &[
                ScalarValue::TimestampMillisecond(Some(2_000), None),
                ScalarValue::TimestampMillisecond(Some(2_000), None),
            ],
        );
        assert_in_list_matches_per_literal(
            "timestamp nanosecond",
            &(Arc::new(TimestampNanosecondArray::from(vec![
                Some(5),
                Some(6),
                None,
                Some(5),
            ])) as ArrayRef),
            &[ScalarValue::TimestampNanosecond(Some(6), None)],
        );
    }

    #[test]
    fn in_list_scalar_probes_reject_other_types() {
        // A typeless list is hashed with the literals' type; the scalar the caller passes decides.
        let expr = col("n").in_list(vec![lit(1_i64), lit(2_i64)], false);
        let evaluator = SimpleFilterEvaluator::try_new(&expr).unwrap();
        assert!(
            evaluator.evaluate_scalar(&ScalarValue::Utf8(None)).is_err(),
            "a typed NULL of another type is an invalid comparison"
        );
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
    fn mixed_disjunctions_report_no_literal_list() {
        // An `IN` list is not an equality literal source: an `OR` around it stays an `Or` node,
        // so the primary-key codec never sees a partial list.
        let expr = col("s")
            .in_list(vec![lit("a"), lit("b")], false)
            .or(col("s").eq(lit("c")));
        let Some(SimplePredicate::Or(left, right)) =
            SimplePredicate::try_new(&expr, Some(&DataType::Utf8))
        else {
            panic!("a disjunction with an IN list must stay an Or node");
        };
        assert!(matches!(*left, SimplePredicate::InList(_)));
        assert!(matches!(
            *right,
            SimplePredicate::Comparison {
                op: Operator::Eq,
                ..
            }
        ));
        let evaluator =
            SimpleFilterEvaluator::try_new_with_column_type(&expr, &|_| Some(DataType::Utf8))
                .unwrap();
        assert!(evaluator.literal_list_values().is_none());

        // Evaluation stays per side, so a `NULL` row is not a match.
        let input: ArrayRef = Arc::new(StringArray::from(vec![
            Some("a"),
            Some("c"),
            Some("d"),
            None,
        ]));
        assert_eq!(
            BooleanBuffer::from(vec![true, true, false, false]),
            evaluator.evaluate_array(&input).unwrap()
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
            col("label").in_list(vec![lit("lo"), lit("eth0"), lit("")], false),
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
