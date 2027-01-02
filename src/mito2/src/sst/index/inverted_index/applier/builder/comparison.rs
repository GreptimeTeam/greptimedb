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

use datafusion_expr::{Expr as DfExpr, Operator};
use index::Bytes;
use index::inverted_index::search::predicate::{
    Bound, InListPredicate, Predicate, Range, RangePredicate,
};

use crate::error::Result;
use crate::sst::index::inverted_index::applier::builder::InvertedIndexApplierBuilder;

impl InvertedIndexApplierBuilder<'_> {
    /// Collects `<`, `<=`, `>`, or `>=` comparisons between an indexed column or
    /// JSON path expression and a non-null literal.
    ///
    /// The literal may appear on either side; comparisons with the literal on
    /// the left are reversed before building the index predicate.
    ///
    /// For example, `42 < col` becomes `col > 42`, and
    /// `42 < json_get(attrs, '$.value')` becomes `json_get(attrs, '$.value') > 42`.
    pub(crate) fn collect_comparison_expr(
        &mut self,
        left: &DfExpr,
        op: &Operator,
        right: &DfExpr,
    ) -> Result<()> {
        match op {
            Operator::Lt => {
                if Self::nonnull_lit(left).is_some() {
                    self.collect_column_gt_lit(right, left)
                } else {
                    self.collect_column_lt_lit(left, right)
                }
            }
            Operator::LtEq => {
                if Self::nonnull_lit(left).is_some() {
                    self.collect_column_ge_lit(right, left)
                } else {
                    self.collect_column_le_lit(left, right)
                }
            }
            Operator::Gt => {
                if Self::nonnull_lit(left).is_some() {
                    self.collect_column_lt_lit(right, left)
                } else {
                    self.collect_column_gt_lit(left, right)
                }
            }
            Operator::GtEq => {
                if Self::nonnull_lit(left).is_some() {
                    self.collect_column_le_lit(right, left)
                } else {
                    self.collect_column_ge_lit(left, right)
                }
            }
            _ => Ok(()),
        }
    }

    fn collect_column_lt_lit(&mut self, left: &DfExpr, right: &DfExpr) -> Result<()> {
        self.collect_column_cmp_lit(left, right, |value| Range {
            lower: None,
            upper: Some(Bound {
                inclusive: false,
                value,
            }),
        })
    }

    fn collect_column_gt_lit(&mut self, left: &DfExpr, right: &DfExpr) -> Result<()> {
        self.collect_column_cmp_lit(left, right, |value| Range {
            lower: Some(Bound {
                inclusive: false,
                value,
            }),
            upper: None,
        })
    }

    fn collect_column_le_lit(&mut self, left: &DfExpr, right: &DfExpr) -> Result<()> {
        self.collect_column_cmp_lit(left, right, |value| Range {
            lower: None,
            upper: Some(Bound {
                inclusive: true,
                value,
            }),
        })
    }

    fn collect_column_ge_lit(&mut self, left: &DfExpr, right: &DfExpr) -> Result<()> {
        self.collect_column_cmp_lit(left, right, |value| Range {
            lower: Some(Bound {
                inclusive: true,
                value,
            }),
            upper: None,
        })
    }

    /// Collects a comparison as the one-sided range from `range_builder`.
    ///
    /// Filters compare floats by total order, which sorts `-NaN` below and `+NaN` above all other
    /// values. The index can't tell them apart: every NaN has the same key, which sorts last.
    fn collect_column_cmp_lit(
        &mut self,
        column: &DfExpr,
        literal: &DfExpr,
        range_builder: impl FnOnce(Bytes) -> Range,
    ) -> Result<()> {
        let Some(lit) = Self::nonnull_lit(literal) else {
            return Ok(());
        };
        let Some((target, data_type)) = self.expr_to_index_target(column)? else {
            return Ok(());
        };

        let value = Self::encode_lit(lit, data_type.clone())?;
        let range = range_builder(value.clone());
        let has_upper = range.upper.is_some();
        let predicate = match Self::nan_is_negative(lit) {
            // Only NaNs of the same sign can be below `-NaN` or above `+NaN`. The encoded literal
            // is already the key all NaNs share.
            Some(is_negative) if is_negative == has_upper => Predicate::InList(InListPredicate {
                list: BTreeSet::from([value]),
            }),
            // Every other value is above `-NaN` and below `+NaN`, so nothing can be pruned.
            Some(_) => return Ok(()),
            None => {
                // `-NaN` is below any upper bound, but its key is outside the range.
                let extra_key = if has_upper {
                    Self::encode_nan(data_type)?
                } else {
                    None
                };
                Predicate::Range(RangePredicate { range, extra_key })
            }
        };

        self.add_predicate(target, predicate);
        Ok(())
    }
}

#[cfg(test)]
mod tests {

    use std::collections::HashSet;

    use datafusion_common::ScalarValue;
    use datafusion_expr::{binary_expr, col, lit};
    use datatypes::arrow::datatypes::DataType as ArrowDataType;
    use datatypes::data_type::ConcreteDataType;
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
    fn test_collect_comparison_basic() {
        let cases = [
            (
                (&tag_column(), &Operator::Lt, &string_lit("123")),
                Range {
                    lower: None,
                    upper: Some(Bound {
                        inclusive: false,
                        value: encoded_string("123"),
                    }),
                },
            ),
            (
                (&string_lit("123"), &Operator::Lt, &tag_column()),
                Range {
                    lower: Some(Bound {
                        inclusive: false,
                        value: encoded_string("123"),
                    }),
                    upper: None,
                },
            ),
            (
                (&tag_column(), &Operator::LtEq, &string_lit("123")),
                Range {
                    lower: None,
                    upper: Some(Bound {
                        inclusive: true,
                        value: encoded_string("123"),
                    }),
                },
            ),
            (
                (&string_lit("123"), &Operator::LtEq, &tag_column()),
                Range {
                    lower: Some(Bound {
                        inclusive: true,
                        value: encoded_string("123"),
                    }),
                    upper: None,
                },
            ),
            (
                (&tag_column(), &Operator::Gt, &string_lit("123")),
                Range {
                    lower: Some(Bound {
                        inclusive: false,
                        value: encoded_string("123"),
                    }),
                    upper: None,
                },
            ),
            (
                (&string_lit("123"), &Operator::Gt, &tag_column()),
                Range {
                    lower: None,
                    upper: Some(Bound {
                        inclusive: false,
                        value: encoded_string("123"),
                    }),
                },
            ),
            (
                (&tag_column(), &Operator::GtEq, &string_lit("123")),
                Range {
                    lower: Some(Bound {
                        inclusive: true,
                        value: encoded_string("123"),
                    }),
                    upper: None,
                },
            ),
            (
                (&string_lit("123"), &Operator::GtEq, &tag_column()),
                Range {
                    lower: None,
                    upper: Some(Bound {
                        inclusive: true,
                        value: encoded_string("123"),
                    }),
                },
            ),
        ];

        let (_d, factory) =
            PuffinManagerFactory::new_for_test_block("test_collect_comparison_basic_");
        let metadata = test_region_metadata();
        let mut builder = InvertedIndexApplierBuilder::new(
            "test".to_string(),
            PathType::Bare,
            test_object_store(),
            &metadata,
            HashSet::from_iter([1, 2, 3]),
            factory,
        );

        for ((left, op, right), _) in &cases {
            builder.collect_comparison_expr(left, op, right).unwrap();
        }

        let predicates = builder
            .output
            .get(&index::target::IndexTarget::ColumnId(1))
            .unwrap();
        assert_eq!(predicates.len(), cases.len());
        for ((_, expected), actual) in cases.into_iter().zip(predicates) {
            assert_eq!(
                actual,
                &Predicate::Range(RangePredicate {
                    range: expected,
                    extra_key: None,
                })
            );
        }
    }

    #[rstest]
    #[case::float32(
        [-f32::NAN, f32::NEG_INFINITY, 1.0, f32::INFINITY, f32::NAN].map(ScalarValue::from)
    )]
    #[case::float64(
        [-f64::NAN, f64::NEG_INFINITY, 1.0, f64::INFINITY, f64::NAN].map(ScalarValue::from)
    )]
    fn test_collect_float_comparison(#[case] values: [ScalarValue; 5]) {
        let [negative_nan, negative_infinity, one, infinity, nan] = values;
        let data_type = ConcreteDataType::from_arrow_type(&nan.data_type());
        let encode = |value: &ScalarValue| {
            InvertedIndexApplierBuilder::encode_lit(value, data_type.clone()).unwrap()
        };
        let nan_key = encode(&nan);
        assert_eq!(encode(&negative_nan), nan_key);
        assert!(encode(&infinity) < nan_key);

        for literal in [&negative_infinity, &one, &infinity] {
            let bound = |inclusive| {
                Some(Bound {
                    inclusive,
                    value: encode(literal),
                })
            };
            for (op, lower, upper, extra_key) in [
                (Operator::Lt, None, bound(false), Some(nan_key.clone())),
                (Operator::LtEq, None, bound(true), Some(nan_key.clone())),
                (Operator::Gt, bound(false), None, None),
                (Operator::GtEq, bound(true), None, None),
            ] {
                let expr = binary_expr(col("v"), op, lit(literal.clone()));
                let expected = Predicate::Range(RangePredicate {
                    range: Range { lower, upper },
                    extra_key,
                });
                let predicates = collect_predicates(data_type.clone(), &expr);
                assert_eq!(predicates, vec![expected], "{expr}");
            }
        }

        let only_nan = vec![Predicate::InList(InListPredicate {
            list: BTreeSet::from([nan_key]),
        })];
        let no_predicate = vec![];
        let dictionary_negative_nan = ScalarValue::Dictionary(
            Box::new(ArrowDataType::UInt32),
            Box::new(negative_nan.clone()),
        );
        for (op, literal, expected) in [
            (Operator::Lt, &negative_nan, &only_nan),
            (Operator::LtEq, &negative_nan, &only_nan),
            (Operator::Gt, &negative_nan, &no_predicate),
            (Operator::GtEq, &negative_nan, &no_predicate),
            (Operator::Gt, &dictionary_negative_nan, &no_predicate),
            (Operator::Lt, &nan, &no_predicate),
            (Operator::LtEq, &nan, &no_predicate),
            (Operator::Gt, &nan, &only_nan),
            (Operator::GtEq, &nan, &only_nan),
        ] {
            let expr = binary_expr(col("v"), op, lit(literal.clone()));
            let predicates = collect_predicates(data_type.clone(), &expr);
            assert_eq!(&predicates, expected, "{expr}");
        }
    }

    #[test]
    fn test_collect_comparison_type_mismatch() {
        let (_d, factory) =
            PuffinManagerFactory::new_for_test_block("test_collect_comparison_type_mismatch_");
        let metadata = test_region_metadata();
        let mut builder = InvertedIndexApplierBuilder::new(
            "test".to_string(),
            PathType::Bare,
            test_object_store(),
            &metadata,
            HashSet::from_iter([1, 2, 3]),
            factory,
        );

        let res = builder.collect_comparison_expr(&tag_column(), &Operator::Lt, &int64_lit(10));
        assert!(matches!(res, Err(Error::Encode { .. })));
        assert!(builder.output.is_empty());
    }

    #[test]
    fn test_collect_comparison_field_column() {
        let (_d, factory) =
            PuffinManagerFactory::new_for_test_block("test_collect_comparison_field_column_");
        let metadata = test_region_metadata();
        let mut builder = InvertedIndexApplierBuilder::new(
            "test".to_string(),
            PathType::Bare,
            test_object_store(),
            &metadata,
            HashSet::from_iter([1, 2, 3]),
            factory,
        );

        builder
            .collect_comparison_expr(&field_column(), &Operator::Lt, &string_lit("abc"))
            .unwrap();

        let predicates = builder
            .output
            .get(&index::target::IndexTarget::ColumnId(3))
            .unwrap();
        assert_eq!(predicates.len(), 1);
        assert_eq!(
            predicates[0],
            Predicate::Range(RangePredicate {
                range: Range {
                    lower: None,
                    upper: Some(Bound {
                        inclusive: false,
                        value: encoded_string("abc"),
                    }),
                },
                extra_key: None,
            })
        );
    }

    #[test]
    fn test_collect_comparison_nonexistent_column() {
        let (_d, factory) =
            PuffinManagerFactory::new_for_test_block("test_collect_comparison_nonexistent_column_");
        let metadata = test_region_metadata();
        let mut builder = InvertedIndexApplierBuilder::new(
            "test".to_string(),
            PathType::Bare,
            test_object_store(),
            &metadata,
            HashSet::from_iter([1, 2, 3]),
            factory,
        );

        let res = builder.collect_comparison_expr(
            &nonexistent_column(),
            &Operator::Lt,
            &string_lit("abc"),
        );
        assert!(matches!(res, Err(Error::ColumnNotFound { .. })));
        assert!(builder.output.is_empty());
    }
}
