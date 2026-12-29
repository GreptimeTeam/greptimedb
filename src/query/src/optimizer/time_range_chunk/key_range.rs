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

//! Cut points and half-open bucket predicates over an ordered key range.

use datafusion_common::ScalarValue;
use datafusion_expr::{Expr, Operator, binary_expr};

macro_rules! numeric_cuts {
    ($lo:expr, $hi:expr, $variant:ident, $ty:ty, $buckets:expr) => {
        int_cuts(*$lo as i128, *$hi as i128, $buckets)
            .into_iter()
            .map(|cut| ScalarValue::$variant(Some(cut as $ty)))
            .collect()
    };
}

/// Returns the interior cut points of `buckets` half-open buckets over the
/// closed range `[min, max]`.
///
/// Cut points are strictly increasing values in `(min, max]`. Numeric ranges
/// split their closed-range span into `min(span, buckets)` buckets, while
/// string ranges follow the first Unicode scalar that diverges after the
/// common prefix and may return fewer cuts when that scalar range is too small.
/// Unsupported or invalid inputs return no cuts.
pub(super) fn key_cuts(min: &ScalarValue, max: &ScalarValue, buckets: usize) -> Vec<ScalarValue> {
    if !(2..=super::MAX_SEGMENTS).contains(&buckets) {
        return Vec::new();
    }
    match (min, max) {
        (ScalarValue::Utf8(Some(lo)), ScalarValue::Utf8(Some(hi))) => utf8_cuts(lo, hi, buckets),
        (ScalarValue::Int8(Some(lo)), ScalarValue::Int8(Some(hi))) => {
            numeric_cuts!(lo, hi, Int8, i8, buckets)
        }
        (ScalarValue::Int16(Some(lo)), ScalarValue::Int16(Some(hi))) => {
            numeric_cuts!(lo, hi, Int16, i16, buckets)
        }
        (ScalarValue::Int32(Some(lo)), ScalarValue::Int32(Some(hi))) => {
            numeric_cuts!(lo, hi, Int32, i32, buckets)
        }
        (ScalarValue::Int64(Some(lo)), ScalarValue::Int64(Some(hi))) => {
            numeric_cuts!(lo, hi, Int64, i64, buckets)
        }
        (ScalarValue::UInt8(Some(lo)), ScalarValue::UInt8(Some(hi))) => {
            numeric_cuts!(lo, hi, UInt8, u8, buckets)
        }
        (ScalarValue::UInt16(Some(lo)), ScalarValue::UInt16(Some(hi))) => {
            numeric_cuts!(lo, hi, UInt16, u16, buckets)
        }
        (ScalarValue::UInt32(Some(lo)), ScalarValue::UInt32(Some(hi))) => {
            numeric_cuts!(lo, hi, UInt32, u32, buckets)
        }
        (ScalarValue::UInt64(Some(lo)), ScalarValue::UInt64(Some(hi))) => {
            numeric_cuts!(lo, hi, UInt64, u64, buckets)
        }
        _ => Vec::new(),
    }
}

/// Builds the predicate of one bucket over the buckets defined by `cuts`.
///
/// The first bucket is unbounded below and also matches NULL, the last bucket
/// is unbounded above, and adjacent buckets share one cut point. Returns `None`
/// when `cuts` is empty or malformed, or when `bucket` names no bucket.
pub(super) fn bucket_predicate(key: Expr, cuts: &[ScalarValue], bucket: usize) -> Option<Expr> {
    if cuts.is_empty()
        || bucket > cuts.len()
        || cuts.iter().any(ScalarValue::is_null)
        || !cuts.windows(2).all(|pair| pair[0] < pair[1])
    {
        return None;
    }
    let cut = |index: usize| Expr::Literal(cuts[index].clone(), None);
    Some(if bucket == 0 {
        binary_expr(
            key.clone().is_null(),
            Operator::Or,
            binary_expr(key, Operator::Lt, cut(0)),
        )
    } else if bucket == cuts.len() {
        binary_expr(key, Operator::GtEq, cut(bucket - 1))
    } else {
        binary_expr(
            binary_expr(key.clone(), Operator::GtEq, cut(bucket - 1)),
            Operator::And,
            binary_expr(key, Operator::Lt, cut(bucket)),
        )
    })
}

fn int_cuts(min: i128, max: i128, buckets: usize) -> Vec<i128> {
    if min >= max {
        return Vec::new();
    }
    let span = max - min + 1;
    let effective = span.min(buckets as i128) as usize;
    (1..effective)
        .map(|index| min + span * index as i128 / effective as i128)
        .collect()
}

fn utf8_cuts(min: &str, max: &str, buckets: usize) -> Vec<ScalarValue> {
    if min >= max {
        return Vec::new();
    }
    let prefix_end = min
        .chars()
        .zip(max.chars())
        .take_while(|(lo, hi)| lo == hi)
        .map(|(lo, _)| lo.len_utf8())
        .sum::<usize>();
    let prefix = &min[..prefix_end];
    let Some(hi) = max[prefix_end..].chars().next() else {
        return Vec::new();
    };
    let start = min[prefix_end..]
        .chars()
        .next()
        .map_or(0, |lo| lo as u32 + 1);
    let first = if start == 0xD800 { 0xE000 } else { start };
    let last = hi as u32;
    if first > last {
        return Vec::new();
    }
    let available = valid_scalar_count(first, last);
    let ranks = if available < buckets as u64 {
        (0..available).collect::<Vec<_>>()
    } else {
        (1..buckets as u64)
            .map(|index| available * index / buckets as u64)
            .collect::<Vec<_>>()
    };
    ranks
        .into_iter()
        .filter_map(|rank| char::from_u32(nth_scalar(first, rank)))
        .map(|cut| ScalarValue::Utf8(Some(format!("{prefix}{cut}"))))
        .collect()
}

fn valid_scalar_count(first: u32, last: u32) -> u64 {
    let total = u64::from(last - first + 1);
    if first < 0xD800 && last >= 0xE000 {
        total - 0x800
    } else {
        total
    }
}

fn nth_scalar(first: u32, rank: u64) -> u32 {
    let scalar = first + rank as u32;
    if first < 0xD800 && scalar >= 0xD800 {
        scalar + 0x800
    } else {
        scalar
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{
        Array, ArrayRef, BooleanArray, DictionaryArray, Int64Array, StringArray, UInt32Array,
    };
    use arrow::datatypes::{DataType, Field, Schema, UInt32Type};
    use arrow::record_batch::RecordBatch;
    use datafusion_common::{Column, DFSchema};
    use datafusion_expr::physical_planning_context::PhysicalPlanningContext;
    use datafusion_physical_expr::create_physical_expr;

    use super::*;

    fn batch(data_type: DataType, array: ArrayRef) -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("k", data_type, true)])),
            vec![array],
        )
        .unwrap()
    }

    fn int_batch(values: Vec<Option<i64>>) -> RecordBatch {
        batch(DataType::Int64, Arc::new(Int64Array::from(values)))
    }

    fn utf8_batch(values: Vec<Option<&str>>) -> RecordBatch {
        batch(DataType::Utf8, Arc::new(StringArray::from(values)))
    }

    fn scalars(values: impl IntoIterator<Item = i64>) -> Vec<ScalarValue> {
        values
            .into_iter()
            .map(|value| ScalarValue::Int64(Some(value)))
            .collect()
    }

    fn strings(values: impl IntoIterator<Item = &'static str>) -> Vec<ScalarValue> {
        values
            .into_iter()
            .map(|value| ScalarValue::Utf8(Some(value.to_string())))
            .collect()
    }

    fn cuts_i64(min: i64, max: i64, buckets: usize) -> Vec<ScalarValue> {
        key_cuts(
            &ScalarValue::Int64(Some(min)),
            &ScalarValue::Int64(Some(max)),
            buckets,
        )
    }

    fn cuts_str(min: &str, max: &str, buckets: usize) -> Vec<ScalarValue> {
        key_cuts(
            &ScalarValue::Utf8(Some(min.to_string())),
            &ScalarValue::Utf8(Some(max.to_string())),
            buckets,
        )
    }

    fn eval(predicate: &Expr, batch: &RecordBatch) -> Vec<bool> {
        let schema = DFSchema::try_from(batch.schema()).unwrap();
        let physical = create_physical_expr(
            predicate,
            &schema,
            &Default::default(),
            &PhysicalPlanningContext::default(),
        )
        .unwrap();
        let values = physical
            .evaluate(batch)
            .unwrap()
            .into_array(batch.num_rows())
            .unwrap();
        let values = values.as_any().downcast_ref::<BooleanArray>().unwrap();
        values.iter().map(|value| value == Some(true)).collect()
    }

    fn buckets_of(key: &Expr, cuts: &[ScalarValue], batch: &RecordBatch) -> Vec<Option<usize>> {
        let mut assigned = vec![None; batch.num_rows()];
        for bucket in 0..=cuts.len() {
            let predicate = bucket_predicate(key.clone(), cuts, bucket).unwrap();
            for (row, matched) in eval(&predicate, batch).into_iter().enumerate() {
                if matched {
                    assert!(assigned[row].is_none(), "row {row} matched twice");
                    assigned[row] = Some(bucket);
                }
            }
        }
        assigned
    }

    #[test]
    fn test_int_cuts_evenly_divide_closed_range() {
        assert_eq!(
            cuts_i64(0, 312_499, 8),
            scalars([39_062, 78_125, 117_187, 156_250, 195_312, 234_375, 273_437])
        );
    }

    #[test]
    fn test_bucket_predicate_is_half_open_and_matches_null_in_first_bucket() {
        let cuts = cuts_i64(-10, 10, 4);
        assert_eq!(cuts, scalars([-5, 0, 5]));
        let batch = int_batch(vec![
            Some(-11),
            Some(-5),
            Some(-4),
            Some(0),
            Some(4),
            Some(5),
            Some(10),
            Some(11),
            None,
        ]);
        let key = Expr::Column(Column::from_name("k"));
        assert_eq!(
            buckets_of(&key, &cuts, &batch),
            [0, 1, 1, 2, 2, 3, 3, 3, 0].map(Some).to_vec()
        );
        assert!(bucket_predicate(key.clone(), &cuts, cuts.len() + 1).is_none());
        assert!(bucket_predicate(key.clone(), &[], 0).is_none());
        let unsorted = scalars([2, 1]);
        assert!(bucket_predicate(key, &unsorted, 1).is_none());
    }

    #[test]
    fn test_int_cuts_cover_type_extremes() {
        let cuts = cuts_i64(i64::MIN, i64::MAX, super::super::MAX_SEGMENTS);
        assert_eq!(cuts.len(), super::super::MAX_SEGMENTS - 1);
        assert!(cuts.windows(2).all(|pair| pair[0] < pair[1]));
        assert_eq!(cuts[0], ScalarValue::Int64(Some(i64::MIN + (1 << 56))));
        let batch = int_batch(vec![Some(i64::MIN), Some(0), Some(i64::MAX)]);
        let key = Expr::Column(Column::from_name("k"));
        assert_eq!(
            buckets_of(&key, &cuts, &batch),
            [Some(0), Some(128), Some(255)].to_vec()
        );

        let unsigned = key_cuts(
            &ScalarValue::UInt64(Some(0)),
            &ScalarValue::UInt64(Some(u64::MAX)),
            256,
        );
        assert_eq!(unsigned.len(), 255);
        assert_eq!(unsigned[0], ScalarValue::UInt64(Some(1 << 56)));
        assert!(unsigned.windows(2).all(|pair| pair[0] < pair[1]));
    }

    #[test]
    fn test_small_numeric_range_uses_available_buckets() {
        let cuts = cuts_i64(0, 6, 8);
        assert_eq!(cuts, scalars([1, 2, 3, 4, 5, 6]));
        assert_eq!(cuts_i64(0, 1, 8), scalars([1]));

        let batch = int_batch(vec![
            Some(-1),
            Some(0),
            Some(1),
            Some(3),
            Some(6),
            Some(7),
            None,
        ]);
        let key = Expr::Column(Column::from_name("k"));
        assert_eq!(
            buckets_of(&key, &cuts, &batch),
            [0, 0, 1, 3, 6, 6, 0].map(Some).to_vec()
        );
    }

    #[test]
    fn test_string_cuts_follow_first_divergent_scalar() {
        let cuts = cuts_str("数据-α", "数据-ω", 8);
        assert_eq!(
            cuts,
            strings([
                "数据-ε",
                "数据-θ",
                "数据-λ",
                "数据-ξ",
                "数据-ρ",
                "数据-τ",
                "数据-χ"
            ])
        );
        let batch = utf8_batch(vec![
            Some("数据-α"),
            Some("数据-ε"),
            Some("数据-ζ"),
            Some("数据-ω"),
            Some("数据-ωz"),
            Some("数据"),
            None,
            Some("zz"),
            Some("高"),
        ]);
        let key = Expr::Column(Column::from_name("k"));
        assert_eq!(
            buckets_of(&key, &cuts, &batch),
            [0, 1, 1, 7, 7, 0, 0, 0, 7].map(Some).to_vec()
        );
    }

    #[test]
    fn test_string_cuts_handle_prefix_adjacent_empty_and_sparse_ranges() {
        assert_eq!(cuts_str("a", "c", 8), strings(["b", "c"]));
        assert_eq!(cuts_str("abc", "abd", 8), strings(["abd"]));

        let prefixed = cuts_str("ab", "abz", 4);
        assert_eq!(prefixed.len(), 3);
        assert!(
            prefixed.iter().all(
                |cut| matches!(cut, ScalarValue::Utf8(Some(value)) if value.starts_with("ab"))
            ),
            "{prefixed:?}"
        );

        let from_empty = cuts_str("", "b", 4);
        assert_eq!(from_empty.len(), 3);
        assert!(from_empty.windows(2).all(|pair| pair[0] < pair[1]));
        assert!(from_empty[0] > ScalarValue::Utf8(Some(String::new())));
        assert!(from_empty[2] <= ScalarValue::Utf8(Some("b".to_string())));
    }

    #[test]
    fn test_dictionary_string_key_buckets_by_value_not_by_dictionary_index() {
        let cuts = cuts_str("a", "z", 4);
        assert_eq!(cuts, strings(["h", "n", "t"]));

        let declared = ["n", "a", "zz", "h", "0", "t", "m", "z"];
        let mut lexicographic = declared;
        lexicographic.sort_unstable();
        assert_ne!(declared, lexicographic);

        let keys = UInt32Array::from(vec![
            Some(0u32),
            Some(1),
            Some(2),
            Some(3),
            Some(4),
            Some(5),
            Some(6),
            Some(7),
            None,
        ]);
        let values: ArrayRef = Arc::new(StringArray::from(declared.to_vec()));
        let dictionary = DictionaryArray::<UInt32Type>::try_new(keys, values).unwrap();
        let stored: Vec<Option<&str>> = dictionary
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .iter()
            .collect();
        assert_eq!(stored, declared.map(Some).to_vec());

        let batch = batch(dictionary.data_type().clone(), Arc::new(dictionary));
        let key = Expr::Column(Column::from_name("k"));
        let assigned = buckets_of(&key, &cuts, &batch);
        assert_eq!(assigned, [2, 0, 3, 1, 0, 3, 1, 3, 0].map(Some).to_vec());
        assert_ne!(assigned[..8], [0, 0, 1, 1, 2, 2, 3, 3].map(Some));
    }

    #[test]
    fn test_invalid_inputs_return_no_cuts() {
        assert!(!cuts_i64(0, 256, 2).is_empty());
        assert!(!cuts_i64(0, 256, super::super::MAX_SEGMENTS).is_empty());
        for buckets in [0, 1, super::super::MAX_SEGMENTS + 1] {
            assert!(cuts_i64(0, 256, buckets).is_empty());
        }
        assert!(cuts_i64(7, 7, 8).is_empty());
        assert!(cuts_i64(7, 6, 8).is_empty());
        assert!(cuts_str("", "", 8).is_empty());
        assert!(cuts_str("b", "a", 8).is_empty());
        assert!(key_cuts(&ScalarValue::Int64(None), &ScalarValue::Int64(Some(6)), 8).is_empty());
        assert!(
            key_cuts(
                &ScalarValue::Int32(Some(0)),
                &ScalarValue::Int64(Some(6)),
                8
            )
            .is_empty()
        );
        assert!(
            key_cuts(
                &ScalarValue::Float64(Some(0.0)),
                &ScalarValue::Float64(Some(1.0)),
                8
            )
            .is_empty()
        );
        assert!(
            key_cuts(
                &ScalarValue::Utf8(None),
                &ScalarValue::Utf8(Some("a".to_string())),
                8
            )
            .is_empty()
        );
    }
}
