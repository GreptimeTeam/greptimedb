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

use datafusion_expr::{Between, Operator};
use index::inverted_index::search::predicate::{Bound, Predicate, Range, RangePredicate};

use crate::error::Result;
use crate::sst::index::inverted_index::applier::builder::InvertedIndexApplierBuilder;

impl InvertedIndexApplierBuilder<'_> {
    /// Collects a `BETWEEN` expression in the form of `column BETWEEN lit AND lit`.
    pub(crate) fn collect_between(&mut self, between: &Between) -> Result<()> {
        if between.negated {
            return Ok(());
        }

        let Some((target, data_type)) = self.expr_to_index_target(&between.expr)? else {
            return Ok(());
        };
        let Some(low) = Self::nonnull_lit(&between.low) else {
            return Ok(());
        };
        let Some(high) = Self::nonnull_lit(&between.high) else {
            return Ok(());
        };

        // The index and the filter order NaNs differently, so a NaN can't bound a range of keys.
        // Comparisons handle NaN literals, so collect each bound as one.
        if [low, high]
            .into_iter()
            .any(|lit| Self::nan_is_negative(lit).is_some())
        {
            self.collect_comparison_expr(&between.expr, &Operator::GtEq, &between.low)?;
            return self.collect_comparison_expr(&between.expr, &Operator::LtEq, &between.high);
        }

        // No NaN is between two other values, so the range needs no extra key.
        let predicate = Predicate::Range(RangePredicate {
            range: Range {
                lower: Some(Bound {
                    inclusive: true,
                    value: Self::encode_lit(low, data_type.clone())?,
                }),
                upper: Some(Bound {
                    inclusive: true,
                    value: Self::encode_lit(high, data_type)?,
                }),
            },
            extra_key: None,
        });

        self.add_predicate(target, predicate);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeSet, HashSet};

    use datafusion_common::ScalarValue;
    use datafusion_expr::{col, lit};
    use datatypes::data_type::ConcreteDataType;
    use index::inverted_index::search::predicate::InListPredicate;
    use rstest::rstest;
    use store_api::region_request::PathType;

    use super::*;
    use crate::error::Error;
    use crate::sst::index::inverted_index::applier::builder::tests::{
        collect_predicates, encoded_string, field_column, int64_lit, nonexistent_column,
        string_lit, tag_column, test_object_store, test_region_metadata,
    };
    use crate::sst::index::puffin_manager::PuffinManagerFactory;

    #[test]
    fn test_collect_between_basic() {
        let (_d, factory) = PuffinManagerFactory::new_for_test_block("test_collect_between_basic_");
        let metadata = test_region_metadata();
        let mut builder = InvertedIndexApplierBuilder::new(
            "test".to_string(),
            PathType::Bare,
            test_object_store(),
            &metadata,
            HashSet::from_iter([1, 2, 3]),
            factory,
        );

        let between = Between {
            negated: false,
            expr: Box::new(tag_column()),
            low: Box::new(string_lit("abc")),
            high: Box::new(string_lit("def")),
        };

        builder.collect_between(&between).unwrap();

        let predicates = builder
            .output
            .get(&index::target::IndexTarget::ColumnId(1))
            .unwrap();
        assert_eq!(predicates.len(), 1);
        assert_eq!(
            predicates[0],
            Predicate::Range(RangePredicate {
                range: Range {
                    lower: Some(Bound {
                        inclusive: true,
                        value: encoded_string("abc"),
                    }),
                    upper: Some(Bound {
                        inclusive: true,
                        value: encoded_string("def"),
                    }),
                },
                extra_key: None,
            })
        );
    }

    #[rstest]
    #[case::float32([-f32::NAN, 1.0, 2.0, f32::NAN].map(ScalarValue::from))]
    #[case::float64([-f64::NAN, 1.0, 2.0, f64::NAN].map(ScalarValue::from))]
    fn test_collect_float_between(#[case] values: [ScalarValue; 4]) {
        let [negative_nan, one, two, nan] = values;
        let data_type = ConcreteDataType::from_arrow_type(&nan.data_type());
        let encode = |value: &ScalarValue| {
            InvertedIndexApplierBuilder::encode_lit(value, data_type.clone()).unwrap()
        };
        let range = |lower: Option<&ScalarValue>, upper: Option<&ScalarValue>, extra_key| {
            let bound = |value: &ScalarValue| Bound {
                inclusive: true,
                value: encode(value),
            };
            Predicate::Range(RangePredicate {
                range: Range {
                    lower: lower.map(bound),
                    upper: upper.map(bound),
                },
                extra_key,
            })
        };

        let nan_key = encode(&nan);
        let ge_one = range(Some(&one), None, None);
        let le_one = range(None, Some(&one), Some(nan_key.clone()));
        let only_nan = Predicate::InList(InListPredicate {
            list: BTreeSet::from([nan_key]),
        });

        let cases = [
            (&one, &two, vec![range(Some(&one), Some(&two), None)]),
            (&two, &one, vec![range(Some(&two), Some(&one), None)]),
            (&negative_nan, &one, vec![le_one.clone()]),
            (&one, &nan, vec![ge_one.clone()]),
            (&negative_nan, &nan, vec![]),
            (&negative_nan, &negative_nan, vec![only_nan.clone()]),
            (&nan, &nan, vec![only_nan.clone()]),
            // These match no value, but the index can't tell the sign of a stored NaN.
            (&one, &negative_nan, vec![ge_one, only_nan.clone()]),
            (&nan, &one, vec![only_nan.clone(), le_one]),
            (&nan, &negative_nan, vec![only_nan.clone(), only_nan]),
        ];
        for (low, high, expected) in cases {
            let expr = col("v").between(lit(low.clone()), lit(high.clone()));
            let predicates = collect_predicates(data_type.clone(), &expr);
            assert_eq!(predicates, expected, "{low:?} {high:?}");
        }
    }

    #[test]
    fn test_collect_between_negated() {
        let (_d, factory) =
            PuffinManagerFactory::new_for_test_block("test_collect_between_negated_");
        let metadata = test_region_metadata();
        let mut builder = InvertedIndexApplierBuilder::new(
            "test".to_string(),
            PathType::Bare,
            test_object_store(),
            &metadata,
            HashSet::from_iter([1, 2, 3]),
            factory,
        );

        let between = Between {
            negated: true,
            expr: Box::new(tag_column()),
            low: Box::new(string_lit("abc")),
            high: Box::new(string_lit("def")),
        };

        builder.collect_between(&between).unwrap();
        assert!(builder.output.is_empty());
    }

    #[test]
    fn test_collect_between_field_column() {
        let (_d, factory) =
            PuffinManagerFactory::new_for_test_block("test_collect_between_field_column_");
        let metadata = test_region_metadata();
        let mut builder = InvertedIndexApplierBuilder::new(
            "test".to_string(),
            PathType::Bare,
            test_object_store(),
            &metadata,
            HashSet::from_iter([1, 2, 3]),
            factory,
        );

        let between = Between {
            negated: false,
            expr: Box::new(field_column()),
            low: Box::new(string_lit("abc")),
            high: Box::new(string_lit("def")),
        };

        builder.collect_between(&between).unwrap();

        let predicates = builder
            .output
            .get(&index::target::IndexTarget::ColumnId(3))
            .unwrap();
        assert_eq!(predicates.len(), 1);
        assert_eq!(
            predicates[0],
            Predicate::Range(RangePredicate {
                range: Range {
                    lower: Some(Bound {
                        inclusive: true,
                        value: encoded_string("abc"),
                    }),
                    upper: Some(Bound {
                        inclusive: true,
                        value: encoded_string("def"),
                    }),
                },
                extra_key: None,
            })
        );
    }

    #[test]
    fn test_collect_between_type_mismatch() {
        let (_d, factory) =
            PuffinManagerFactory::new_for_test_block("test_collect_between_type_mismatch_");
        let metadata = test_region_metadata();
        let mut builder = InvertedIndexApplierBuilder::new(
            "test".to_string(),
            PathType::Bare,
            test_object_store(),
            &metadata,
            HashSet::from_iter([1, 2, 3]),
            factory,
        );

        let between = Between {
            negated: false,
            expr: Box::new(tag_column()),
            low: Box::new(int64_lit(123)),
            high: Box::new(int64_lit(456)),
        };

        let res = builder.collect_between(&between);
        assert!(matches!(res, Err(Error::Encode { .. })));
        assert!(builder.output.is_empty());
    }

    #[test]
    fn test_collect_between_nonexistent_column() {
        let (_d, factory) =
            PuffinManagerFactory::new_for_test_block("test_collect_between_nonexistent_column_");
        let metadata = test_region_metadata();
        let mut builder = InvertedIndexApplierBuilder::new(
            "test".to_string(),
            PathType::Bare,
            test_object_store(),
            &metadata,
            HashSet::from_iter([1, 2, 3]),
            factory,
        );

        let between = Between {
            negated: false,
            expr: Box::new(nonexistent_column()),
            low: Box::new(string_lit("abc")),
            high: Box::new(string_lit("def")),
        };

        let res = builder.collect_between(&between);
        assert!(matches!(res, Err(Error::ColumnNotFound { .. })));
        assert!(builder.output.is_empty());
    }
}
