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

//! Cut points and half-open bucket predicates over the Iceberg hash.

use datafusion_common::ScalarValue;
use datafusion_expr::{Expr, Operator, binary_expr};
use partition::function::{IcebergHash, iceberg_hash_udf};

/// Returns the interior cut points of `buckets` equal-width buckets over the
/// full 32-bit Iceberg hash domain.
///
/// Cut points are strictly increasing values inside the hash domain. Unsupported
/// bucket counts return no cuts.
pub(super) fn hash_cuts(buckets: usize) -> Vec<i32> {
    if !(2..=super::MAX_SEGMENTS).contains(&buckets) {
        return Vec::new();
    }
    IcebergHash::split_points(i32::MIN..=i32::MAX, buckets).collect()
}

/// Builds the predicate of one bucket over the buckets defined by `cuts`.
///
/// The key is hashed with `iceberg_hash`, which maps NULL to NULL, and every
/// bucket is a half-open range between adjacent cut points. The first bucket is
/// unbounded below and also matches NULL, the last bucket is unbounded above,
/// and adjacent buckets share one cut point. Returns `None` when `cuts` is
/// empty or malformed, or when `bucket` names no bucket.
pub(super) fn bucket_predicate(key: Expr, cuts: &[i32], bucket: usize) -> Option<Expr> {
    if cuts.is_empty() || bucket > cuts.len() || !cuts.windows(2).all(|pair| pair[0] < pair[1]) {
        return None;
    }
    let hash = iceberg_hash_udf().call(vec![key]);
    let cut = |index: usize| Expr::Literal(ScalarValue::Int32(Some(cuts[index])), None);
    Some(if bucket == 0 {
        binary_expr(
            hash.clone().is_null(),
            Operator::Or,
            binary_expr(hash, Operator::Lt, cut(0)),
        )
    } else if bucket == cuts.len() {
        binary_expr(hash, Operator::GtEq, cut(bucket - 1))
    } else {
        binary_expr(
            binary_expr(hash.clone(), Operator::GtEq, cut(bucket - 1)),
            Operator::And,
            binary_expr(hash, Operator::Lt, cut(bucket)),
        )
    })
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
    use datatypes::value::Value;

    use super::*;

    fn batch(data_type: DataType, array: ArrayRef) -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("k", data_type, true)])),
            vec![array],
        )
        .unwrap()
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

    /// Returns the one bucket every row falls in, panicking if a row matches
    /// no bucket or more than one.
    fn buckets_of(key: &Expr, cuts: &[i32], batch: &RecordBatch) -> Vec<usize> {
        let mut assigned = vec![None; batch.num_rows()];
        for bucket in 0..=cuts.len() {
            let predicate =
                bucket_predicate(key.clone(), cuts, bucket).expect("a bucket predicate");
            for (row, matched) in eval(&predicate, batch).into_iter().enumerate() {
                if matched {
                    assert!(
                        assigned[row].is_none(),
                        "row {row} matched more than one bucket"
                    );
                    assigned[row] = Some(bucket);
                }
            }
        }
        assigned
            .into_iter()
            .enumerate()
            .map(|(row, bucket)| bucket.unwrap_or_else(|| panic!("row {row} matched no bucket")))
            .collect()
    }

    fn bucket_of_hash(hash: i32, cuts: &[i32]) -> usize {
        cuts.partition_point(|cut| *cut <= hash)
    }

    #[test]
    fn test_hash_cuts_split_the_full_hash_domain() {
        assert_eq!(hash_cuts(2), vec![0]);
        assert_eq!(hash_cuts(4), vec![-1_073_741_824, 0, 1_073_741_824]);
        for buckets in [2, 3, 4, 17, super::super::MAX_SEGMENTS] {
            let cuts = hash_cuts(buckets);
            assert_eq!(cuts.len(), buckets - 1, "{buckets}");
            assert!(cuts.windows(2).all(|pair| pair[0] < pair[1]), "{buckets}");
            assert_eq!(
                cuts,
                IcebergHash::split_points(i32::MIN..=i32::MAX, buckets).collect::<Vec<_>>()
            );
        }
        for buckets in [0, 1, super::super::MAX_SEGMENTS + 1] {
            assert!(hash_cuts(buckets).is_empty(), "{buckets}");
        }
    }

    #[test]
    fn test_bucket_predicates_partition_values_exhaustively_and_disjointly() {
        let cuts = hash_cuts(4);
        let values = [i64::MIN, i64::MIN + 1, -42, -1, 0, 1, 2, 26, 7, i64::MAX];
        let batch = batch(
            DataType::Int64,
            Arc::new(Int64Array::from(
                values
                    .iter()
                    .copied()
                    .map(Some)
                    .chain([None])
                    .collect::<Vec<_>>(),
            )),
        );
        let key = Expr::Column(Column::from_name("k"));
        let assigned = buckets_of(&key, &cuts, &batch);
        let expected = values
            .iter()
            .map(
                |value| match IcebergHash::evaluate_value(&Value::Int64(*value)).unwrap() {
                    Value::Int32(hash) => bucket_of_hash(hash, &cuts),
                    other => panic!("iceberg_hash returns an int32: {other:?}"),
                },
            )
            .chain([0])
            .collect::<Vec<_>>();
        assert_eq!(assigned, expected);
        assert_eq!(assigned.last(), Some(&0), "NULL lands in the first bucket");
    }

    #[test]
    fn test_dictionary_string_keys_are_hashed_by_value() {
        let cuts = hash_cuts(4);
        let declared = ["n", "a", "zz", "h", "0", "t", "m", "z"];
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
        let batch = batch(dictionary.data_type().clone(), Arc::new(dictionary));
        let key = Expr::Column(Column::from_name("k"));
        let assigned = buckets_of(&key, &cuts, &batch);
        let expected = declared
            .iter()
            .map(|value| bucket_of_hash(IcebergHash::evaluate_str(*value), &cuts))
            .chain([0])
            .collect::<Vec<_>>();
        assert_eq!(assigned, expected);
    }

    #[test]
    fn test_malformed_cuts_place_no_bucket() {
        let key = Expr::Column(Column::from_name("k"));
        assert!(bucket_predicate(key.clone(), &[], 0).is_none());
        assert!(bucket_predicate(key.clone(), &[1, 1], 1).is_none());
        assert!(bucket_predicate(key.clone(), &[2, 1], 1).is_none());
        assert!(bucket_predicate(key.clone(), &[0], 2).is_none());
    }
}
