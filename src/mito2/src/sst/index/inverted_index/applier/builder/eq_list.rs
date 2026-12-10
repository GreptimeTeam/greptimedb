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

use datafusion_expr::{BinaryExpr, Expr as DfExpr, Operator};
use datatypes::data_type::ConcreteDataType;
use index::Bytes;
use index::inverted_index::search::predicate::{InListPredicate, Predicate};
use index::target::IndexTarget;

use crate::error::Result;
use crate::sst::index::inverted_index::applier::builder::InvertedIndexApplierBuilder;

impl InvertedIndexApplierBuilder<'_> {
    /// Collects an eq expression in the form of `column = lit`.
    pub(crate) fn collect_eq(&mut self, left: &DfExpr, right: &DfExpr) -> Result<()> {
        let resolved = match self.expr_to_index_target(left)? {
            Some(target) => Some(target),
            None => self.expr_to_index_target(right)?,
        };
        let Some((target, data_type)) = resolved else {
            return Ok(());
        };
        let Some(lit) = Self::nonnull_lit(right).or_else(|| Self::nonnull_lit(left)) else {
            return Ok(());
        };

        let predicate = Predicate::InList(InListPredicate {
            list: BTreeSet::from_iter([Self::encode_lit(lit, data_type)?]),
        });
        self.add_predicate(target, predicate);
        Ok(())
    }

    /// Collects eq list in the form of `column = lit OR column = lit OR ...`, in
    /// either nesting direction.
    pub(crate) fn collect_or_eq_list(&mut self, left: &DfExpr, right: &DfExpr) -> Result<()> {
        let (eq_left, eq_right, or_list) = if let DfExpr::BinaryExpr(BinaryExpr {
            left: l,
            op: Operator::Eq,
            right: r,
        }) = left
        {
            (l.as_ref(), r.as_ref(), right)
        } else if let DfExpr::BinaryExpr(BinaryExpr {
            left: l,
            op: Operator::Eq,
            right: r,
        }) = right
        {
            (l.as_ref(), r.as_ref(), left)
        } else {
            return Ok(());
        };

        let resolved = match self.expr_to_index_target(eq_left)? {
            Some(target) => Some(target),
            None => self.expr_to_index_target(eq_right)?,
        };
        let Some((target, data_type)) = resolved else {
            return Ok(());
        };
        let Some(lit) = Self::nonnull_lit(eq_right).or_else(|| Self::nonnull_lit(eq_left)) else {
            return Ok(());
        };

        let bytes = Self::encode_lit(lit, data_type.clone())?;
        let mut inlist = BTreeSet::from_iter([bytes]);

        if self.collect_eq_list_inner(&target, &data_type, or_list, &mut inlist)? {
            let predicate = Predicate::InList(InListPredicate { list: inlist });
            self.add_predicate(target, predicate);
        }

        Ok(())
    }

    /// Recursively collects eq list.
    ///
    /// Returns false if the expression doesn't match the form then
    /// caller can safely ignore the expression.
    fn collect_eq_list_inner(
        &self,
        target: &IndexTarget,
        data_type: &ConcreteDataType,
        expr: &DfExpr,
        inlist: &mut BTreeSet<Bytes>,
    ) -> Result<bool> {
        let DfExpr::BinaryExpr(BinaryExpr {
            left,
            op: op @ (Operator::Eq | Operator::Or),
            right,
        }) = expr
        else {
            return Ok(false);
        };

        if op == &Operator::Or {
            let r = self
                .collect_eq_list_inner(target, data_type, left, inlist)?
                .then(|| self.collect_eq_list_inner(target, data_type, right, inlist))
                .transpose()?
                .unwrap_or(false);
            return Ok(r);
        }

        if op == &Operator::Eq {
            let resolved = match self.expr_to_index_target(left)? {
                Some(target) => Some(target),
                None => self.expr_to_index_target(right)?,
            };
            let Some((candidate, _)) = resolved else {
                return Ok(false);
            };
            if target != &candidate {
                return Ok(false);
            }
            let Some(lit) = Self::nonnull_lit(right).or_else(|| Self::nonnull_lit(left)) else {
                return Ok(false);
            };

            inlist.insert(Self::encode_lit(lit, data_type.clone())?);
            return Ok(true);
        }

        Ok(false)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use store_api::region_request::PathType;

    use super::*;
    use crate::error::Error;
    use crate::sst::index::inverted_index::applier::builder::tests::{
        encoded_string, field_column, int64_lit, nonexistent_column, string_lit, tag_column,
        tag_column2, test_object_store, test_region_metadata,
    };
    use crate::sst::index::puffin_manager::PuffinManagerFactory;

    #[test]
    fn test_collect_eq_basic() {
        let (_d, factory) = PuffinManagerFactory::new_for_test_block("test_collect_eq_basic_");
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
            .collect_eq(&tag_column(), &string_lit("foo"))
            .unwrap();
        builder
            .collect_eq(&string_lit("bar"), &tag_column())
            .unwrap();

        let predicates = builder
            .output
            .get(&index::target::IndexTarget::ColumnId(1))
            .unwrap();
        assert_eq!(predicates.len(), 2);
        assert_eq!(
            predicates[0],
            Predicate::InList(InListPredicate {
                list: BTreeSet::from_iter([encoded_string("foo")])
            })
        );
        assert_eq!(
            predicates[1],
            Predicate::InList(InListPredicate {
                list: BTreeSet::from_iter([encoded_string("bar")])
            })
        );
    }

    #[test]
    fn test_collect_eq_field_column() {
        let (_d, factory) =
            PuffinManagerFactory::new_for_test_block("test_collect_eq_field_column_");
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
            .collect_eq(&field_column(), &string_lit("abc"))
            .unwrap();

        let predicates = builder
            .output
            .get(&index::target::IndexTarget::ColumnId(3))
            .unwrap();
        assert_eq!(predicates.len(), 1);
        assert_eq!(
            predicates[0],
            Predicate::InList(InListPredicate {
                list: BTreeSet::from_iter([encoded_string("abc")])
            })
        );
    }

    #[test]
    fn test_collect_eq_nonexistent_column() {
        let (_d, factory) =
            PuffinManagerFactory::new_for_test_block("test_collect_eq_nonexistent_column_");
        let metadata = test_region_metadata();
        let mut builder = InvertedIndexApplierBuilder::new(
            "test".to_string(),
            PathType::Bare,
            test_object_store(),
            &metadata,
            HashSet::from_iter([1, 2, 3]),
            factory,
        );

        let res = builder.collect_eq(&nonexistent_column(), &string_lit("abc"));
        assert!(matches!(res, Err(Error::ColumnNotFound { .. })));
        assert!(builder.output.is_empty());
    }

    #[test]
    fn test_collect_eq_type_mismatch() {
        let (_d, factory) =
            PuffinManagerFactory::new_for_test_block("test_collect_eq_type_mismatch_");
        let metadata = test_region_metadata();
        let mut builder = InvertedIndexApplierBuilder::new(
            "test".to_string(),
            PathType::Bare,
            test_object_store(),
            &metadata,
            HashSet::from_iter([1, 2, 3]),
            factory,
        );

        let res = builder.collect_eq(&tag_column(), &int64_lit(1));
        assert!(matches!(res, Err(Error::Encode { .. })));
        assert!(builder.output.is_empty());
    }

    #[test]
    fn test_collect_or_eq_list_basic() {
        let (_d, factory) =
            PuffinManagerFactory::new_for_test_block("test_collect_or_eq_list_basic_");
        let metadata = test_region_metadata();
        let mut builder = InvertedIndexApplierBuilder::new(
            "test".to_string(),
            PathType::Bare,
            test_object_store(),
            &metadata,
            HashSet::from_iter([1, 2, 3]),
            factory,
        );

        let eq_expr = DfExpr::BinaryExpr(BinaryExpr {
            left: Box::new(tag_column()),
            op: Operator::Eq,
            right: Box::new(string_lit("abc")),
        });
        let or_eq_list = DfExpr::BinaryExpr(BinaryExpr {
            left: Box::new(DfExpr::BinaryExpr(BinaryExpr {
                left: Box::new(tag_column()),
                op: Operator::Eq,
                right: Box::new(string_lit("foo")),
            })),
            op: Operator::Or,
            right: Box::new(DfExpr::BinaryExpr(BinaryExpr {
                left: Box::new(DfExpr::BinaryExpr(BinaryExpr {
                    left: Box::new(tag_column()),
                    op: Operator::Eq,
                    right: Box::new(string_lit("bar")),
                })),
                op: Operator::Or,
                right: Box::new(DfExpr::BinaryExpr(BinaryExpr {
                    left: Box::new(tag_column()),
                    op: Operator::Eq,
                    right: Box::new(string_lit("baz")),
                })),
            })),
        });

        builder.collect_or_eq_list(&eq_expr, &or_eq_list).unwrap();

        let predicates = builder
            .output
            .get(&index::target::IndexTarget::ColumnId(1))
            .unwrap();
        assert_eq!(predicates.len(), 1);
        assert_eq!(
            predicates[0],
            Predicate::InList(InListPredicate {
                list: BTreeSet::from_iter([
                    encoded_string("abc"),
                    encoded_string("foo"),
                    encoded_string("bar"),
                    encoded_string("baz")
                ])
            })
        );
    }

    #[test]
    fn test_collect_or_eq_list_invalid_op() {
        let (_d, factory) =
            PuffinManagerFactory::new_for_test_block("test_collect_or_eq_list_invalid_op_");
        let metadata = test_region_metadata();
        let mut builder = InvertedIndexApplierBuilder::new(
            "test".to_string(),
            PathType::Bare,
            test_object_store(),
            &metadata,
            HashSet::from_iter([1, 2, 3]),
            factory,
        );

        let eq_expr = DfExpr::BinaryExpr(BinaryExpr {
            left: Box::new(tag_column()),
            op: Operator::Eq,
            right: Box::new(string_lit("abc")),
        });
        let or_eq_list = DfExpr::BinaryExpr(BinaryExpr {
            left: Box::new(DfExpr::BinaryExpr(BinaryExpr {
                left: Box::new(tag_column()),
                op: Operator::Eq,
                right: Box::new(string_lit("foo")),
            })),
            op: Operator::Or,
            right: Box::new(DfExpr::BinaryExpr(BinaryExpr {
                left: Box::new(tag_column()),
                op: Operator::Gt, // invalid op
                right: Box::new(string_lit("foo")),
            })),
        });

        builder.collect_or_eq_list(&eq_expr, &or_eq_list).unwrap();
        assert!(builder.output.is_empty());
    }

    #[test]
    fn test_collect_or_eq_list_multiple_columns() {
        let (_d, factory) =
            PuffinManagerFactory::new_for_test_block("test_collect_or_eq_list_multiple_columns_");
        let metadata = test_region_metadata();
        let mut builder = InvertedIndexApplierBuilder::new(
            "test".to_string(),
            PathType::Bare,
            test_object_store(),
            &metadata,
            HashSet::from_iter([1, 2, 3]),
            factory,
        );

        let eq_expr = DfExpr::BinaryExpr(BinaryExpr {
            left: Box::new(tag_column()),
            op: Operator::Eq,
            right: Box::new(string_lit("abc")),
        });
        let or_eq_list = DfExpr::BinaryExpr(BinaryExpr {
            left: Box::new(DfExpr::BinaryExpr(BinaryExpr {
                left: Box::new(tag_column()),
                op: Operator::Eq,
                right: Box::new(string_lit("foo")),
            })),
            op: Operator::Or,
            right: Box::new(DfExpr::BinaryExpr(BinaryExpr {
                left: Box::new(tag_column2()), // different column
                op: Operator::Eq,
                right: Box::new(string_lit("bar")),
            })),
        });

        builder.collect_or_eq_list(&eq_expr, &or_eq_list).unwrap();
        assert!(builder.output.is_empty());
    }

    fn eq_of(column: DfExpr, value: &str) -> DfExpr {
        DfExpr::BinaryExpr(BinaryExpr {
            left: Box::new(column),
            op: Operator::Eq,
            right: Box::new(string_lit(value)),
        })
    }

    fn or_of(left: DfExpr, right: DfExpr) -> DfExpr {
        DfExpr::BinaryExpr(BinaryExpr {
            left: Box::new(left),
            op: Operator::Or,
            right: Box::new(right),
        })
    }

    /// Builds `(a = "abc" OR a = "foo") OR a = "bar"`, the shape a left-associative
    /// parser produces.
    fn left_deep_chain() -> DfExpr {
        or_of(
            or_of(eq_of(tag_column(), "abc"), eq_of(tag_column(), "foo")),
            eq_of(tag_column(), "bar"),
        )
    }

    fn collect_or_chain(
        builder: &mut InvertedIndexApplierBuilder<'_>,
        or_expr: &DfExpr,
    ) -> Result<()> {
        let DfExpr::BinaryExpr(BinaryExpr { left, right, .. }) = or_expr else {
            unreachable!()
        };
        builder.collect_or_eq_list(left, right)
    }

    #[test]
    fn test_collect_or_eq_list_left_deep() {
        let (_d, factory) =
            PuffinManagerFactory::new_for_test_block("test_collect_or_eq_list_left_deep_");
        let metadata = test_region_metadata();
        let mut builder = InvertedIndexApplierBuilder::new(
            "test".to_string(),
            PathType::Bare,
            test_object_store(),
            &metadata,
            HashSet::from_iter([1, 2, 3]),
            factory,
        );

        let expr = left_deep_chain();
        collect_or_chain(&mut builder, &expr).unwrap();

        let predicates = builder
            .output
            .get(&index::target::IndexTarget::ColumnId(1))
            .unwrap();
        assert_eq!(predicates.len(), 1);
        assert_eq!(
            predicates[0],
            Predicate::InList(InListPredicate {
                list: BTreeSet::from_iter([
                    encoded_string("abc"),
                    encoded_string("foo"),
                    encoded_string("bar")
                ])
            })
        );
    }

    #[test]
    fn test_collect_or_eq_list_left_deep_matches_right_deep() {
        let (_d, factory) = PuffinManagerFactory::new_for_test_block(
            "test_collect_or_eq_list_left_deep_matches_right_deep_",
        );
        let metadata = test_region_metadata();
        let builder = || {
            InvertedIndexApplierBuilder::new(
                "test".to_string(),
                PathType::Bare,
                test_object_store(),
                &metadata,
                HashSet::from_iter([1, 2, 3]),
                factory.clone(),
            )
        };

        let mut left_deep = builder();
        collect_or_chain(&mut left_deep, &left_deep_chain()).unwrap();

        // a = "abc" OR (a = "foo" OR a = "bar")
        let mut right_deep = builder();
        right_deep
            .collect_or_eq_list(
                &eq_of(tag_column(), "abc"),
                &or_of(eq_of(tag_column(), "foo"), eq_of(tag_column(), "bar")),
            )
            .unwrap();

        let target = index::target::IndexTarget::ColumnId(1);
        let left_predicates = left_deep.output.get(&target).unwrap();
        let right_predicates = right_deep.output.get(&target).unwrap();
        assert_eq!(left_predicates.len(), 1);
        assert_eq!(left_predicates, right_predicates);
    }

    #[test]
    fn test_collect_or_eq_list_left_deep_multiple_columns() {
        let (_d, factory) = PuffinManagerFactory::new_for_test_block(
            "test_collect_or_eq_list_left_deep_multiple_columns_",
        );
        let metadata = test_region_metadata();
        let mut builder = InvertedIndexApplierBuilder::new(
            "test".to_string(),
            PathType::Bare,
            test_object_store(),
            &metadata,
            HashSet::from_iter([1, 2, 3]),
            factory,
        );

        // (b = "foo" OR a = "abc") OR a = "bar"
        let or_eq_list = or_of(
            or_of(eq_of(tag_column2(), "foo"), eq_of(tag_column(), "abc")),
            eq_of(tag_column(), "bar"),
        );
        collect_or_chain(&mut builder, &or_eq_list).unwrap();

        assert!(builder.output.is_empty());
    }

    #[test]
    fn test_collect_or_eq_list_left_deep_non_eq_member() {
        let (_d, factory) = PuffinManagerFactory::new_for_test_block(
            "test_collect_or_eq_list_left_deep_non_eq_member_",
        );
        let metadata = test_region_metadata();
        let mut builder = InvertedIndexApplierBuilder::new(
            "test".to_string(),
            PathType::Bare,
            test_object_store(),
            &metadata,
            HashSet::from_iter([1, 2, 3]),
            factory,
        );

        // (a = "abc" OR a > "foo") OR a = "bar"
        let or_eq_list = or_of(
            or_of(
                eq_of(tag_column(), "abc"),
                DfExpr::BinaryExpr(BinaryExpr {
                    left: Box::new(tag_column()),
                    op: Operator::Gt, // not an equality
                    right: Box::new(string_lit("foo")),
                }),
            ),
            eq_of(tag_column(), "bar"),
        );
        collect_or_chain(&mut builder, &or_eq_list).unwrap();

        assert!(builder.output.is_empty());
    }
}
