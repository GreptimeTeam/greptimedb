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

use std::collections::{BTreeMap, BTreeSet};

use common_telemetry::warn;
use datafusion_common::ScalarValue;
use datafusion_expr::expr::InList;
use datafusion_expr::{BinaryExpr, Expr, Operator};
use datatypes::data_type::ConcreteDataType;
use datatypes::value::Value;
use index::Bytes;
use index::bloom_filter::applier::InListPredicate;
use index::target::IndexTarget;
use mito_codec::index::IndexValueCodec;
use mito_codec::row_converter::SortField;
use object_store::ObjectStore;
use puffin::puffin_manager::cache::PuffinMetadataCacheRef;
use snafu::{OptionExt, ResultExt};
use store_api::metadata::RegionMetadata;
use store_api::region_request::PathType;

use crate::cache::file_cache::FileCacheRef;
use crate::cache::index::bloom_filter_index::BloomFilterIndexCacheRef;
use crate::error::{ColumnNotFoundSnafu, ConvertValueSnafu, EncodeSnafu, Result};
use crate::sst::index::bloom_filter::applier::BloomFilterIndexApplier;
use crate::sst::index::column::{json_index_target, skipping_target_data_type};
use crate::sst::index::json_path::PathCondition;
use crate::sst::index::puffin_manager::PuffinManagerFactory;

pub struct BloomFilterIndexApplierBuilder<'a> {
    table_dir: String,
    path_type: PathType,
    object_store: ObjectStore,
    metadata: &'a RegionMetadata,
    puffin_manager_factory: PuffinManagerFactory,
    file_cache: Option<FileCacheRef>,
    download_on_miss: bool,
    puffin_metadata_cache: Option<PuffinMetadataCacheRef>,
    bloom_filter_index_cache: Option<BloomFilterIndexCacheRef>,
    predicates: BTreeMap<IndexTarget, Vec<InListPredicate>>,
    path_condition: Option<PathCondition>,
}

impl<'a> BloomFilterIndexApplierBuilder<'a> {
    pub fn new(
        table_dir: String,
        path_type: PathType,
        object_store: ObjectStore,
        metadata: &'a RegionMetadata,
        puffin_manager_factory: PuffinManagerFactory,
    ) -> Self {
        Self {
            table_dir,
            path_type,
            object_store,
            metadata,
            puffin_manager_factory,
            file_cache: None,
            download_on_miss: false,
            puffin_metadata_cache: None,
            bloom_filter_index_cache: None,
            predicates: BTreeMap::default(),
            path_condition: None,
        }
    }

    pub fn with_file_cache(
        mut self,
        file_cache: Option<FileCacheRef>,
        download_on_miss: bool,
    ) -> Self {
        self.file_cache = file_cache;
        self.download_on_miss = download_on_miss;
        self
    }

    pub fn with_puffin_metadata_cache(
        mut self,
        puffin_metadata_cache: Option<PuffinMetadataCacheRef>,
    ) -> Self {
        self.puffin_metadata_cache = puffin_metadata_cache;
        self
    }

    pub fn with_bloom_filter_index_cache(
        mut self,
        bloom_filter_index_cache: Option<BloomFilterIndexCacheRef>,
    ) -> Self {
        self.bloom_filter_index_cache = bloom_filter_index_cache;
        self
    }

    pub(crate) fn with_path_condition(mut self, condition: Option<PathCondition>) -> Self {
        self.path_condition = condition;
        self
    }

    /// Builds the applier with given filter expressions
    pub fn build(mut self, exprs: &[Expr]) -> Result<Option<BloomFilterIndexApplier>> {
        for expr in exprs {
            self.traverse_and_collect(expr);
        }

        if self.predicates.is_empty() && self.path_condition.is_none() {
            return Ok(None);
        }

        let expected_predicate_target_types = self.expected_predicate_target_types();
        let path_columns = if self.path_condition.is_some() {
            self.metadata
                .field_columns()
                .filter(|col| {
                    col.column_schema.data_type.is_json2()
                        && matches!(col.column_schema.path_index_options(), Ok(Some(_)))
                })
                .map(|col| (col.column_schema.name.clone(), col.column_id))
                .collect()
        } else {
            BTreeMap::new()
        };
        let applier = BloomFilterIndexApplier::new(
            self.table_dir,
            self.path_type,
            self.object_store,
            self.puffin_manager_factory,
            self.predicates,
            expected_predicate_target_types,
        )
        .with_file_cache(self.file_cache, self.download_on_miss)
        .with_puffin_metadata_cache(self.puffin_metadata_cache)
        .with_bloom_filter_cache(self.bloom_filter_index_cache)
        .with_path_condition(self.path_condition, path_columns);

        Ok(Some(applier))
    }

    /// Recursively traverses expressions to collect bloom filter predicates
    fn traverse_and_collect(&mut self, expr: &Expr) {
        let res = match expr {
            Expr::BinaryExpr(BinaryExpr { left, op, right }) => match op {
                Operator::And => {
                    self.traverse_and_collect(left);
                    self.traverse_and_collect(right);
                    Ok(())
                }
                Operator::Eq => self.collect_eq(left, right),
                Operator::Or => self.collect_or_eq_list(left, right),
                _ => Ok(()),
            },
            Expr::InList(in_list) => self.collect_in_list(in_list),
            _ => Ok(()),
        };

        if let Err(err) = res {
            warn!(err; "Failed to collect bloom filter predicates, ignore it. expr: {expr}");
        }
    }

    /// Returns the encoding type of each predicate target.
    fn expected_predicate_target_types(&self) -> BTreeMap<IndexTarget, ConcreteDataType> {
        self.predicates
            .keys()
            .filter_map(|target| {
                let ty = skipping_target_data_type(self.metadata, target)?;
                Some((target.clone(), ty))
            })
            .collect()
    }

    /// Returns a column target and its type.
    fn column_target_and_type(
        &self,
        column_name: &str,
    ) -> Result<Option<(IndexTarget, ConcreteDataType)>> {
        let column = self
            .metadata
            .column_by_name(column_name)
            .context(ColumnNotFoundSnafu {
                column: column_name,
            })?;

        Ok(Some((
            IndexTarget::ColumnId(column.column_id),
            column.column_schema.data_type.clone(),
        )))
    }

    fn expr_to_index_target(&self, expr: &Expr) -> Result<Option<(IndexTarget, ConcreteDataType)>> {
        if let Expr::Column(column) = expr {
            return self.column_target_and_type(&column.name);
        }
        json_index_target(self.metadata, expr, |hint| hint.skipping_index.is_some())
    }

    /// Collects an equality expression (column = value)
    fn collect_eq(&mut self, left: &Expr, right: &Expr) -> Result<()> {
        let Some((col, lit)) = Self::eq_expr_col_lit(left, right)? else {
            return Ok(());
        };
        if lit.is_null() {
            return Ok(());
        }
        let Some((target, data_type)) = self.expr_to_index_target(col)? else {
            return Ok(());
        };
        let value = encode_lit(lit, data_type)?;
        self.predicates
            .entry(target)
            .or_default()
            .push(InListPredicate {
                list: BTreeSet::from([value]),
            });

        Ok(())
    }

    /// Collects an in list expression in the form of `column IN (lit, lit, ...)`.
    fn collect_in_list(&mut self, in_list: &InList) -> Result<()> {
        if in_list.list.is_empty() || in_list.negated {
            return Ok(());
        }

        let Some((target, data_type)) = self.expr_to_index_target(&in_list.expr)? else {
            return Ok(());
        };

        let mut valid_predicates = BTreeSet::new();
        for expr in &in_list.list {
            let Expr::Literal(lit, _) = expr else {
                return Ok(());
            };
            if !lit.is_null() {
                valid_predicates.insert(encode_lit(lit, data_type.clone())?);
            }
        }

        if !valid_predicates.is_empty() {
            self.predicates
                .entry(target)
                .or_default()
                .push(InListPredicate {
                    list: valid_predicates,
                });
        }

        Ok(())
    }

    /// Collects an or expression in the form of `column = lit OR column = lit OR ...`.
    fn collect_or_eq_list(&mut self, left: &Expr, right: &Expr) -> Result<()> {
        let (eq_left, eq_right, or_list) = if let Expr::BinaryExpr(BinaryExpr {
            left: l,
            op: Operator::Eq,
            right: r,
        }) = left
        {
            (l, r, right)
        } else if let Expr::BinaryExpr(BinaryExpr {
            left: l,
            op: Operator::Eq,
            right: r,
        }) = right
        {
            (l, r, left)
        } else {
            return Ok(());
        };

        let Some((col, lit)) = Self::eq_expr_col_lit(eq_left, eq_right)? else {
            return Ok(());
        };
        if lit.is_null() {
            return Ok(());
        }
        let Some((target, data_type)) = self.expr_to_index_target(col)? else {
            return Ok(());
        };

        let mut inlist = BTreeSet::new();
        inlist.insert(encode_lit(lit, data_type.clone())?);
        if Self::collect_or_eq_list_rec(col, &data_type, or_list, &mut inlist)? {
            self.predicates
                .entry(target)
                .or_default()
                .push(InListPredicate { list: inlist });
        }

        Ok(())
    }

    fn collect_or_eq_list_rec(
        column_expr: &Expr,
        data_type: &ConcreteDataType,
        expr: &Expr,
        inlist: &mut BTreeSet<Bytes>,
    ) -> Result<bool> {
        if let Expr::BinaryExpr(BinaryExpr { left, op, right }) = expr {
            match op {
                Operator::Or => {
                    let r = Self::collect_or_eq_list_rec(column_expr, data_type, left, inlist)?
                        .then(|| {
                            Self::collect_or_eq_list_rec(column_expr, data_type, right, inlist)
                        })
                        .transpose()?
                        .unwrap_or(false);
                    return Ok(r);
                }
                Operator::Eq => {
                    let Some((col, lit)) = Self::eq_expr_col_lit(left, right)? else {
                        return Ok(false);
                    };
                    if lit.is_null() || column_expr != col {
                        return Ok(false);
                    }
                    let bytes = encode_lit(lit, data_type.clone())?;
                    inlist.insert(bytes);
                    return Ok(true);
                }
                _ => {}
            }
        }

        Ok(false)
    }

    /// Helper function to get the column and literal value from an equality expr (column = lit)
    fn eq_expr_col_lit<'b>(
        left: &'b Expr,
        right: &'b Expr,
    ) -> Result<Option<(&'b Expr, &'b ScalarValue)>> {
        let (col, lit) = match (left, right) {
            (expr, Expr::Literal(lit, _)) => (expr, lit),
            (Expr::Literal(lit, _), expr) => (expr, lit),
            _ => return Ok(None),
        };
        Ok(Some((col, lit)))
    }
}

// TODO(ruihang): extract this and the one under inverted_index into a common util mod.
/// Helper function to encode a literal into bytes.
fn encode_lit(lit: &ScalarValue, data_type: ConcreteDataType) -> Result<Bytes> {
    let value = Value::try_from(lit.clone()).context(ConvertValueSnafu)?;
    let mut bytes = vec![];
    let field = SortField::new(data_type);
    IndexValueCodec::encode_nonnull_value(value.as_value_ref(), &field, &mut bytes)
        .context(EncodeSnafu)?;
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use api::v1::SemanticType;
    use datafusion_common::Column;
    use datafusion_expr::{Literal, col, lit};
    use datatypes::schema::ColumnSchema;
    use object_store::services::Memory;
    use store_api::metadata::{ColumnMetadata, RegionMetadata, RegionMetadataBuilder};
    use store_api::storage::RegionId;

    use super::*;

    fn test_region_metadata() -> RegionMetadata {
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1234, 5678));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "column1",
                    ConcreteDataType::string_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Tag,
                column_id: 1,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "column2",
                    ConcreteDataType::int64_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Field,
                column_id: 2,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "column3",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 3,
            })
            .primary_key(vec![1]);
        builder.build().unwrap()
    }

    fn test_object_store() -> ObjectStore {
        ObjectStore::new(Memory::default()).unwrap()
    }

    fn column(name: &str) -> Expr {
        Expr::Column(Column::from_name(name))
    }

    #[test]
    fn test_build_with_exprs() {
        let (_d, factory) = PuffinManagerFactory::new_for_test_block("test_build_with_exprs_");
        let metadata = test_region_metadata();
        let builder = BloomFilterIndexApplierBuilder::new(
            "test".to_string(),
            PathType::Bare,
            test_object_store(),
            &metadata,
            factory,
        );
        let exprs = vec![Expr::BinaryExpr(BinaryExpr {
            left: Box::new(column("column1")),
            op: Operator::Eq,
            right: Box::new("value1".lit()),
        })];
        let result = builder.build(&exprs).unwrap();
        assert!(result.is_some());

        let predicates = result.unwrap().default_predicates;
        assert_eq!(predicates.len(), 1);

        let column_predicates = predicates.get(&IndexTarget::ColumnId(1)).unwrap();
        assert_eq!(column_predicates.len(), 1);

        let expected = encode_lit(
            &ScalarValue::Utf8(Some("value1".to_string())),
            ConcreteDataType::string_datatype(),
        )
        .unwrap();
        assert_eq!(column_predicates[0].list, BTreeSet::from([expected]));
    }

    fn int64_lit(i: i64) -> Expr {
        i.lit()
    }

    fn build_bloom_predicates(
        exprs: &[Expr],
    ) -> Option<BTreeMap<IndexTarget, Vec<InListPredicate>>> {
        let (_d, factory) = PuffinManagerFactory::new_for_test_block("bloom_builder_");
        let metadata = test_region_metadata();
        BloomFilterIndexApplierBuilder::new(
            "test".to_string(),
            PathType::Bare,
            test_object_store(),
            &metadata,
            factory,
        )
        .build(exprs)
        .unwrap()
        .map(|applier| (*applier.default_predicates).clone())
    }

    fn int64_inlist_predicate(values: impl IntoIterator<Item = i64>) -> InListPredicate {
        InListPredicate {
            list: values
                .into_iter()
                .map(|value| {
                    encode_lit(
                        &ScalarValue::Int64(Some(value)),
                        ConcreteDataType::int64_datatype(),
                    )
                    .unwrap()
                })
                .collect(),
        }
    }

    #[test]
    fn bloom_pure_literal_in_extracts_exact_predicate() {
        let expr = Expr::InList(InList {
            expr: Box::new(column("column2")),
            list: vec![int64_lit(1), int64_lit(2), int64_lit(3)],
            negated: false,
        });

        assert_eq!(
            build_bloom_predicates(&[expr]),
            Some(BTreeMap::from([(
                IndexTarget::ColumnId(2),
                vec![int64_inlist_predicate([1, 2, 3])]
            )]))
        );
    }

    #[test]
    fn bloom_pure_nonliteral_in_does_not_extract_predicate() {
        let expr = Expr::InList(InList {
            expr: Box::new(column("column1")),
            list: vec![column("column1")],
            negated: false,
        });

        assert_eq!(build_bloom_predicates(&[expr]), None);
    }

    #[test]
    fn bloom_mixed_literal_null_in_extracts_exact_predicate() {
        let expr = Expr::InList(InList {
            expr: Box::new(column("column2")),
            list: vec![
                int64_lit(1),
                Expr::Literal(ScalarValue::Int64(None), None),
                int64_lit(3),
            ],
            negated: false,
        });

        assert_eq!(
            build_bloom_predicates(&[expr]),
            Some(BTreeMap::from([(
                IndexTarget::ColumnId(2),
                vec![int64_inlist_predicate([1, 3])]
            )]))
        );
    }

    #[test]
    fn bloom_all_literal_null_in_does_not_extract_predicate() {
        let expr = Expr::InList(InList {
            expr: Box::new(column("column2")),
            list: vec![
                Expr::Literal(ScalarValue::Int64(None), None),
                Expr::Literal(ScalarValue::Int64(None), None),
            ],
            negated: false,
        });

        assert_eq!(build_bloom_predicates(&[expr]), None);
    }

    #[test]
    fn bloom_mixed_nonliteral_in_keeps_only_independent_predicate() {
        let expr = Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::InList(InList {
                expr: Box::new(column("column1")),
                list: vec!["definitely_absent".lit(), column("column1")],
                negated: false,
            })),
            op: Operator::And,
            right: Box::new(column("column2").eq(int64_lit(42))),
        });

        assert_eq!(
            build_bloom_predicates(&[expr]),
            Some(BTreeMap::from([(
                IndexTarget::ColumnId(2),
                vec![int64_inlist_predicate([42])]
            )]))
        );
    }

    #[test]
    fn bloom_encoding_failure_in_does_not_extract_predicate() {
        let expr = Expr::InList(InList {
            expr: Box::new(column("column2")),
            list: vec![int64_lit(1), "not_an_int64".lit()],
            negated: false,
        });

        assert_eq!(build_bloom_predicates(&[expr]), None);
    }

    #[test]
    fn test_build_with_in_list() {
        let (_d, factory) = PuffinManagerFactory::new_for_test_block("test_build_with_in_list_");
        let metadata = test_region_metadata();
        let builder = BloomFilterIndexApplierBuilder::new(
            "test".to_string(),
            PathType::Bare,
            test_object_store(),
            &metadata,
            factory,
        );

        let exprs = vec![Expr::InList(InList {
            expr: Box::new(column("column2")),
            list: vec![int64_lit(1), int64_lit(2), int64_lit(3)],
            negated: false,
        })];

        let result = builder.build(&exprs).unwrap();
        assert!(result.is_some());

        let predicates = result.unwrap().default_predicates;
        let column_predicates = predicates.get(&IndexTarget::ColumnId(2)).unwrap();
        assert_eq!(column_predicates.len(), 1);
        assert_eq!(column_predicates[0].list.len(), 3);
    }

    #[test]
    fn test_build_with_or_chain() {
        let (_d, factory) = PuffinManagerFactory::new_for_test_block("test_build_with_or_chain_");
        let metadata = test_region_metadata();
        let builder = || {
            BloomFilterIndexApplierBuilder::new(
                "test".to_string(),
                PathType::Bare,
                test_object_store(),
                &metadata,
                factory.clone(),
            )
        };

        let expr = col("column1")
            .eq(lit("value1"))
            .or(col("column1")
                .eq(lit("value2"))
                .or(col("column1").eq(lit("value4"))))
            .or(col("column1").eq(lit("value3")));

        let result = builder().build(&[expr]).unwrap();
        assert!(result.is_some());

        let predicates = result.unwrap().default_predicates;
        let column_predicates = predicates.get(&IndexTarget::ColumnId(1)).unwrap();
        assert_eq!(column_predicates.len(), 1);
        assert_eq!(column_predicates[0].list.len(), 4);
        let or_chain_predicates = &column_predicates[0].list;
        let encode_str = |s: &str| {
            encode_lit(
                &ScalarValue::Utf8(Some(s.to_string())),
                ConcreteDataType::string_datatype(),
            )
            .unwrap()
        };
        assert!(or_chain_predicates.contains(&encode_str("value1")));
        assert!(or_chain_predicates.contains(&encode_str("value2")));
        assert!(or_chain_predicates.contains(&encode_str("value3")));
        assert!(or_chain_predicates.contains(&encode_str("value4")));

        // Test with null value
        let expr = col("column1").eq(Expr::Literal(ScalarValue::Utf8(None), None));
        let result = builder().build(&[expr]).unwrap();
        assert!(result.is_none());

        // Test with different column
        let expr = col("column1")
            .eq(lit("value1"))
            .or(col("column2").eq(lit("value2")));
        let result = builder().build(&[expr]).unwrap();
        assert!(result.is_none());

        // Test with non or chain
        let expr = col("column1")
            .eq(lit("value1"))
            .or(col("column1").gt_eq(lit("value2")));
        let result = builder().build(&[expr]).unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn test_build_with_and_expressions() {
        let (_d, factory) = PuffinManagerFactory::new_for_test_block("test_build_with_and_");
        let metadata = test_region_metadata();
        let builder = BloomFilterIndexApplierBuilder::new(
            "test".to_string(),
            PathType::Bare,
            test_object_store(),
            &metadata,
            factory,
        );
        let exprs = vec![Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::BinaryExpr(BinaryExpr {
                left: Box::new(column("column1")),
                op: Operator::Eq,
                right: Box::new("value1".lit()),
            })),
            op: Operator::And,
            right: Box::new(Expr::BinaryExpr(BinaryExpr {
                left: Box::new(column("column2")),
                op: Operator::Eq,
                right: Box::new(int64_lit(42)),
            })),
        })];
        let result = builder.build(&exprs).unwrap();
        assert!(result.is_some());

        let predicates = result.unwrap().default_predicates;
        assert_eq!(predicates.len(), 2);
        assert!(predicates.contains_key(&IndexTarget::ColumnId(1)));
        assert!(predicates.contains_key(&IndexTarget::ColumnId(2)));
    }

    #[test]
    fn test_build_with_null_values() {
        let (_d, factory) = PuffinManagerFactory::new_for_test_block("test_build_with_null_");
        let metadata = test_region_metadata();
        let builder = BloomFilterIndexApplierBuilder::new(
            "test".to_string(),
            PathType::Bare,
            test_object_store(),
            &metadata,
            factory,
        );

        let exprs = vec![
            Expr::BinaryExpr(BinaryExpr {
                left: Box::new(column("column1")),
                op: Operator::Eq,
                right: Box::new(Expr::Literal(ScalarValue::Utf8(None), None)),
            }),
            Expr::InList(InList {
                expr: Box::new(column("column2")),
                list: vec![
                    int64_lit(1),
                    Expr::Literal(ScalarValue::Int64(None), None),
                    int64_lit(3),
                ],
                negated: false,
            }),
        ];

        let result = builder.build(&exprs).unwrap();
        assert!(result.is_some());

        let predicates = result.unwrap().default_predicates;
        assert!(!predicates.contains_key(&IndexTarget::ColumnId(1))); // Null equality should be ignored
        let column2_predicates = predicates.get(&IndexTarget::ColumnId(2)).unwrap();
        assert_eq!(column2_predicates[0].list.len(), 2);
    }

    #[test]
    fn test_build_with_invalid_expressions() {
        let (_d, factory) = PuffinManagerFactory::new_for_test_block("test_build_with_invalid_");
        let metadata = test_region_metadata();
        let builder = BloomFilterIndexApplierBuilder::new(
            "test".to_string(),
            PathType::Bare,
            test_object_store(),
            &metadata,
            factory,
        );
        let exprs = vec![
            // Non-equality operator
            Expr::BinaryExpr(BinaryExpr {
                left: Box::new(column("column1")),
                op: Operator::Gt,
                right: Box::new("value1".lit()),
            }),
            // Non-existent column
            Expr::BinaryExpr(BinaryExpr {
                left: Box::new(column("non_existent")),
                op: Operator::Eq,
                right: Box::new("value".lit()),
            }),
            // Negated IN list
            Expr::InList(InList {
                expr: Box::new(column("column2")),
                list: vec![int64_lit(1), int64_lit(2)],
                negated: true,
            }),
        ];

        let result = builder.build(&exprs).unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn test_build_with_multiple_predicates_same_column() {
        let (_d, factory) = PuffinManagerFactory::new_for_test_block("test_build_with_multiple_");
        let metadata = test_region_metadata();
        let builder = BloomFilterIndexApplierBuilder::new(
            "test".to_string(),
            PathType::Bare,
            test_object_store(),
            &metadata,
            factory,
        );
        let exprs = vec![
            Expr::BinaryExpr(BinaryExpr {
                left: Box::new(column("column1")),
                op: Operator::Eq,
                right: Box::new("value1".lit()),
            }),
            Expr::InList(InList {
                expr: Box::new(column("column1")),
                list: vec!["value2".lit(), "value3".lit()],
                negated: false,
            }),
        ];

        let result = builder.build(&exprs).unwrap();
        assert!(result.is_some());

        let predicates = result.unwrap().default_predicates;
        let column_predicates = predicates.get(&IndexTarget::ColumnId(1)).unwrap();
        assert_eq!(column_predicates.len(), 2);
    }
}
