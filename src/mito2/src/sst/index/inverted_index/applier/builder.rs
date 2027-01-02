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

mod between;
mod comparison;
mod eq_list;
mod in_list;
mod regex_match;

use std::collections::{BTreeMap, HashSet};

#[cfg(test)]
use common_function::scalars::json::json_get::JsonGetWithType;
use common_telemetry::warn;
use datafusion_common::ScalarValue;
use datafusion_expr::{BinaryExpr, Expr, Operator};
use datatypes::data_type::ConcreteDataType;
#[cfg(test)]
use datatypes::extension::json::Json2ExtensionType;
use datatypes::value::Value;
use index::inverted_index::search::predicate::Predicate;
use index::target::IndexTarget;
use mito_codec::index::IndexValueCodec;
use mito_codec::row_converter::SortField;
use object_store::ObjectStore;
use puffin::puffin_manager::cache::PuffinMetadataCacheRef;
use snafu::{OptionExt, ResultExt};
use store_api::metadata::RegionMetadata;
use store_api::region_request::PathType;
use store_api::storage::ColumnId;

use crate::cache::file_cache::FileCacheRef;
use crate::cache::index::inverted_index::InvertedIndexCacheRef;
use crate::error::{ColumnNotFoundSnafu, ConvertValueSnafu, EncodeSnafu, Result};
use crate::sst::index::inverted_index::applier::{InvertedIndexApplier, index_target_data_type};
use crate::sst::index::puffin_manager::PuffinManagerFactory;

/// Constructs an [`InvertedIndexApplier`] which applies predicates to SST files during scan.
pub(crate) struct InvertedIndexApplierBuilder<'a> {
    /// Directory of the table, required argument for constructing [`InvertedIndexApplier`].
    table_dir: String,

    /// Path type for generating file paths.
    path_type: PathType,

    /// Object store, required argument for constructing [`InvertedIndexApplier`].
    object_store: ObjectStore,

    /// File cache, required argument for constructing [`InvertedIndexApplier`].
    file_cache: Option<FileCacheRef>,
    download_on_miss: bool,

    /// Metadata of the region, used to get metadata like column type.
    metadata: &'a RegionMetadata,

    /// Column ids with column-level inverted indexes, excluding JSON path indexes.
    indexed_column_ids: HashSet<ColumnId>,

    /// Stores predicates during traversal on the Expr tree.
    output: BTreeMap<IndexTarget, Vec<Predicate>>,

    /// The puffin manager factory.
    puffin_manager_factory: PuffinManagerFactory,

    /// Cache for inverted index.
    inverted_index_cache: Option<InvertedIndexCacheRef>,

    /// Cache for puffin metadata.
    puffin_metadata_cache: Option<PuffinMetadataCacheRef>,
}

impl<'a> InvertedIndexApplierBuilder<'a> {
    /// Creates a new [`InvertedIndexApplierBuilder`].
    pub fn new(
        table_dir: String,
        path_type: PathType,
        object_store: ObjectStore,
        metadata: &'a RegionMetadata,
        indexed_column_ids: HashSet<ColumnId>,
        puffin_manager_factory: PuffinManagerFactory,
    ) -> Self {
        Self {
            table_dir,
            path_type,
            object_store,
            metadata,
            indexed_column_ids,
            output: BTreeMap::default(),
            puffin_manager_factory,
            file_cache: None,
            download_on_miss: false,
            inverted_index_cache: None,
            puffin_metadata_cache: None,
        }
    }

    /// Sets the file cache.
    pub fn with_file_cache(
        mut self,
        file_cache: Option<FileCacheRef>,
        download_on_miss: bool,
    ) -> Self {
        self.file_cache = file_cache;
        self.download_on_miss = download_on_miss;
        self
    }

    /// Sets the puffin metadata cache.
    pub fn with_puffin_metadata_cache(
        mut self,
        puffin_metadata_cache: Option<PuffinMetadataCacheRef>,
    ) -> Self {
        self.puffin_metadata_cache = puffin_metadata_cache;
        self
    }

    /// Sets the inverted index cache.
    pub fn with_inverted_index_cache(
        mut self,
        inverted_index_cache: Option<InvertedIndexCacheRef>,
    ) -> Self {
        self.inverted_index_cache = inverted_index_cache;
        self
    }

    /// Consumes the builder to construct an [`InvertedIndexApplier`], optionally returned based on
    /// the expressions provided. If no predicates match, returns `None`.
    pub fn build(mut self, exprs: &[Expr]) -> Result<Option<InvertedIndexApplier>> {
        for expr in exprs {
            self.traverse_and_collect(expr);
        }

        if self.output.is_empty() {
            return Ok(None);
        }
        self.clear_unmatchable_extra_keys();

        let expected_predicate_target_types = self.expected_predicate_target_types();

        Ok(Some(
            InvertedIndexApplier::new(
                self.table_dir,
                self.path_type,
                self.object_store,
                self.puffin_manager_factory,
                self.output,
                expected_predicate_target_types,
            )?
            .with_file_cache(self.file_cache, self.download_on_miss)
            .with_puffin_metadata_cache(self.puffin_metadata_cache)
            .with_index_cache(self.inverted_index_cache),
        ))
    }

    /// Clears the extra keys of ranges on targets that also have a lower bound.
    ///
    /// An extra key is the key all NaNs share, which an upper bound admits because `-NaN` is below
    /// it. But `-NaN` is also below every lower bound, and `+NaN` is above every upper bound, so no
    /// NaN satisfies both. This holds because NaN literals never become bounds.
    fn clear_unmatchable_extra_keys(&mut self) {
        for predicates in self.output.values_mut() {
            let has_lower = predicates
                .iter()
                .any(|p| matches!(p, Predicate::Range(r) if r.range.lower.is_some()));
            if !has_lower {
                continue;
            }
            for predicate in predicates {
                if let Predicate::Range(range) = predicate {
                    range.extra_key = None;
                }
            }
        }
    }

    /// Returns `(target, data_type)` pairs for predicate targets
    /// collected in `self.output`.
    ///
    /// The data types are resolved from the latest region manifest. Columns
    /// that no longer exist in the latest metadata are skipped.
    fn expected_predicate_target_types(&self) -> BTreeMap<IndexTarget, ConcreteDataType> {
        self.output
            .keys()
            .filter_map(|target| {
                let data_type = index_target_data_type(self.metadata, target)?;
                Some((target.clone(), data_type))
            })
            .collect()
    }

    /// Recursively traverses expressions to collect predicates.
    /// Results are stored in `self.output`.
    fn traverse_and_collect(&mut self, expr: &Expr) {
        let res = match expr {
            Expr::Between(between) => self.collect_between(between),

            Expr::InList(in_list) => self.collect_inlist(in_list),
            Expr::BinaryExpr(BinaryExpr { left, op, right }) => match op {
                Operator::And => {
                    self.traverse_and_collect(left);
                    self.traverse_and_collect(right);
                    Ok(())
                }
                Operator::Or => self.collect_or_eq_list(left, right),
                Operator::Eq => self.collect_eq(left, right),
                Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq => {
                    self.collect_comparison_expr(left, op, right)
                }
                Operator::RegexMatch => self.collect_regex_match(left, right),
                _ => Ok(()),
            },

            // TODO(zhongzc): support more expressions, e.g. IsNull, IsNotNull, ...
            _ => Ok(()),
        };

        if let Err(err) = res {
            warn!(err; "Failed to collect predicates, ignore it. expr: {expr}");
        }
    }

    /// Helper function to add a predicate to the output.
    fn add_predicate(&mut self, target: IndexTarget, predicate: Predicate) {
        self.output.entry(target).or_default().push(predicate);
    }

    /// Helper function to get the column id and the column type of a column.
    /// Returns `None` if the column is not a tag column or if the column is ignored.
    fn column_id_and_type(
        &self,
        column_name: &str,
    ) -> Result<Option<(ColumnId, ConcreteDataType)>> {
        let column = self
            .metadata
            .column_by_name(column_name)
            .context(ColumnNotFoundSnafu {
                column: column_name,
            })?;

        if !self.indexed_column_ids.contains(&column.column_id) {
            return Ok(None);
        }

        Ok(Some((
            column.column_id,
            column.column_schema.data_type.clone(),
        )))
    }

    /// Resolves an expression to an inverted-index target and its value type.
    ///
    /// Plain column references resolve only if the column is indexed.
    /// JSON accesses require a matching path type hint with inverted indexing enabled.
    /// Two-argument `json_get` uses the hint's type. With three arguments, the
    /// third argument must be a typed NULL matching the hint's type; different
    /// string representations are considered compatible.
    fn expr_to_index_target(&self, expr: &Expr) -> Result<Option<(IndexTarget, ConcreteDataType)>> {
        if let Some(name) = Self::column_name(expr) {
            return Ok(self
                .column_id_and_type(name)?
                .map(|(id, ty)| (IndexTarget::ColumnId(id), ty)));
        }

        crate::sst::index::column::json_index_target(self.metadata, expr, |hint| {
            hint.inverted_index
        })
    }

    /// Helper function to get a non-null literal.
    fn nonnull_lit(expr: &Expr) -> Option<&ScalarValue> {
        match expr {
            Expr::Literal(lit, _) if !lit.is_null() => Some(lit),
            _ => None,
        }
    }

    /// Helper function to get whether a NaN literal is negative.
    /// Returns `None` if the literal is not NaN.
    fn nan_is_negative(lit: &ScalarValue) -> Option<bool> {
        match lit {
            ScalarValue::Float32(Some(v)) if v.is_nan() => Some(v.is_sign_negative()),
            ScalarValue::Float64(Some(v)) if v.is_nan() => Some(v.is_sign_negative()),
            ScalarValue::Dictionary(_, v) => Self::nan_is_negative(v),
            _ => None,
        }
    }

    /// Helper function to get the column name of a column expression.
    fn column_name(expr: &Expr) -> Option<&str> {
        match expr {
            Expr::Column(column) => Some(&column.name),
            _ => None,
        }
    }

    /// Helper function to encode a literal into bytes.
    fn encode_lit(lit: &ScalarValue, data_type: ConcreteDataType) -> Result<Vec<u8>> {
        let value = Value::try_from(lit.clone()).context(ConvertValueSnafu)?;
        let mut bytes = vec![];
        let field = SortField::new(data_type);
        IndexValueCodec::encode_nonnull_value(value.as_value_ref(), &field, &mut bytes)
            .context(EncodeSnafu)?;
        Ok(bytes)
    }

    /// Helper function to encode the index key that all NaNs share, regardless of sign and
    /// payload. Returns `None` if the type is not a float.
    fn encode_nan(data_type: ConcreteDataType) -> Result<Option<Vec<u8>>> {
        let nan = match SortField::new(data_type.clone()).encode_data_type() {
            ConcreteDataType::Float32(_) => ScalarValue::from(f32::NAN),
            ConcreteDataType::Float64(_) => ScalarValue::from(f64::NAN),
            _ => return Ok(None),
        };
        Self::encode_lit(&nan, data_type).map(Some)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use api::v1::SemanticType;
    use datafusion_common::Column;
    use datafusion_expr::{Between, Literal};
    use datatypes::data_type::ConcreteDataType;
    use datatypes::schema::ColumnSchema;
    use index::inverted_index::search::predicate::{
        Bound, Range, RangePredicate, RegexMatchPredicate,
    };
    use object_store::ObjectStore;
    use object_store::services::Memory;
    use store_api::metadata::{ColumnMetadata, RegionMetadata, RegionMetadataBuilder};
    use store_api::storage::RegionId;

    use super::*;

    #[test]
    fn test_json_target_resolution() {
        use datafusion_expr::col;
        let (_dir, factory) = PuffinManagerFactory::new_for_test_block("json_target_resolution");
        let metadata = json_metadata();
        let builder = InvertedIndexApplierBuilder::new(
            "test".into(),
            PathType::Bare,
            test_object_store(),
            &metadata,
            HashSet::new(),
            factory,
        );
        for (path, expected) in [
            ("$.a", vec!["a"]),
            ("$.\"a.b\"", vec!["a.b"]),
            ("$.nested.value", vec!["nested", "value"]),
        ] {
            let (target, _) = builder
                .expr_to_index_target(&json_expr(path, None))
                .unwrap()
                .unwrap();
            assert_eq!(
                target,
                IndexTarget::new_json_path(1, expected.into_iter().map(String::from).collect())
                    .unwrap()
            );
        }
        for path in ["$.missing", "$.unindexed", "$.a[0]", "$.*", "$"] {
            assert!(
                builder
                    .expr_to_index_target(&json_expr(path, None))
                    .unwrap()
                    .is_none(),
                "{path}"
            );
        }
        let data_type = ConcreteDataType::int64_datatype();
        let expected = Some((
            IndexTarget::new_json_path(1, vec!["n".into()]).unwrap(),
            data_type,
        ));
        for ty in [None, Some(ScalarValue::Int64(None))] {
            let resolved = builder.expr_to_index_target(&json_expr("$.n", ty)).unwrap();
            assert_eq!(resolved, expected);
        }
        assert!(
            builder
                .expr_to_index_target(&json_expr("$.n", Some(ScalarValue::Float64(None))))
                .unwrap()
                .is_none()
        );

        // A string cast matches only over a string hint; over a number it
        // formats the value.
        let cast = |path, data_type| {
            Expr::Cast(datafusion_expr::Cast::new(
                Box::new(json_expr(path, None)),
                data_type,
            ))
        };
        let (target, _) = builder
            .expr_to_index_target(&cast("$.a", arrow_schema::DataType::Utf8))
            .unwrap()
            .unwrap();
        assert_eq!(
            target,
            IndexTarget::new_json_path(1, vec!["a".into()]).unwrap()
        );
        for expr in [
            cast("$.n", arrow_schema::DataType::Utf8),
            cast("$.a", arrow_schema::DataType::Int64),
        ] {
            assert!(
                builder.expr_to_index_target(&expr).unwrap().is_none(),
                "{expr}"
            );
        }
        assert!(
            builder
                .expr_to_index_target(&col("attrs"))
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn test_json_plan_checks_sst_type_hints() {
        use datafusion_expr::{col, lit};
        use datatypes::extension::json::JsonMetadata;
        use datatypes::json::{JsonSettings, JsonTypeHint};

        let (_dir, factory) = PuffinManagerFactory::new_for_test_block("json_plan_type_hints");
        let metadata = json_metadata();
        for include_column in [false, true] {
            let builder = InvertedIndexApplierBuilder::new(
                "test".into(),
                PathType::Bare,
                test_object_store(),
                &metadata,
                HashSet::from([2]),
                factory.clone(),
            );
            let mut exprs = vec![json_expr("$.n", None).eq(lit(42_i64))];
            if include_column {
                exprs.push(col("ts").gt(lit(ScalarValue::TimestampMillisecond(Some(0), None))));
            }
            let applier = builder.build(&exprs).unwrap().unwrap();
            let plan = applier
                .plan_for_sst(&Arc::new(metadata.clone()))
                .unwrap()
                .unwrap();
            assert_eq!(plan.predicate_key, applier.default_plan.predicate_key);

            // Changed types, missing paths, and disabled hints cannot use the JSON index.
            // Compatible ordinary predicates must still be applied.
            for hints in [
                vec![JsonTypeHint {
                    path: vec!["n".into()],
                    data_type: ConcreteDataType::float64_datatype(),
                    inverted_index: true,
                    skipping_index: None,
                    fulltext_index: None,
                }],
                vec![],
                vec![JsonTypeHint {
                    path: vec!["n".into()],
                    data_type: ConcreteDataType::int64_datatype(),
                    inverted_index: false,
                    skipping_index: None,
                    fulltext_index: None,
                }],
            ] {
                let mut sst = metadata.clone();
                sst.column_metadatas[0].column_schema.with_extension_type(
                    &Json2ExtensionType::new(Arc::new(JsonMetadata::new(
                        JsonSettings::try_new(hints, Some(0)).unwrap(),
                    ))),
                );
                let plan = applier.plan_for_sst(&Arc::new(sst)).unwrap();
                if !include_column {
                    assert!(plan.is_none());
                    continue;
                }
                let expected = BTreeMap::from([(
                    IndexTarget::ColumnId(2),
                    applier.predicates[&IndexTarget::ColumnId(2)].clone(),
                )]);
                assert_eq!(
                    plan.unwrap().predicate_key,
                    InvertedIndexApplier::build_apply_plan(&expected)
                        .unwrap()
                        .predicate_key
                );
            }
        }
    }

    #[test]
    fn test_json_predicate_collection() {
        use datafusion_expr::lit;

        let (_dir, factory) = PuffinManagerFactory::new_for_test_block("json_predicate_collection");
        let metadata = json_metadata();
        let mut builder = InvertedIndexApplierBuilder::new(
            "test".into(),
            PathType::Bare,
            test_object_store(),
            &metadata,
            HashSet::new(),
            factory,
        );
        let numeric_target = IndexTarget::new_json_path(1, vec!["n".into()]).unwrap();
        let n = json_expr("$.n", Some(ScalarValue::Int64(None)));
        for expr in [
            n.clone().eq(lit(42_i64)),
            lit(40_i64).lt(n.clone()),
            n.clone().between(lit(1_i64), lit(99_i64)),
            n.clone().in_list(vec![lit(1_i64), lit(2_i64)], false),
            n.clone().eq(lit(1_i64)).or(n.eq(lit(2_i64))),
        ] {
            builder.output.clear();
            builder.traverse_and_collect(&expr);
            assert_eq!(builder.output.len(), 1, "{expr}");
            assert_eq!(
                builder.output.get(&numeric_target).unwrap().len(),
                1,
                "{expr}"
            );
        }
        builder.output.clear();
        let expr = json_expr("$.f", Some(ScalarValue::Float64(None))).lt(lit(1.0_f64));
        builder.traverse_and_collect(&expr);
        let float_target = IndexTarget::new_json_path(1, vec!["f".into()]).unwrap();
        let nan_key = InvertedIndexApplierBuilder::encode_lit(
            &ScalarValue::from(f64::NAN),
            ConcreteDataType::float64_datatype(),
        )
        .unwrap();
        assert!(matches!(
            builder.output.get(&float_target).unwrap().as_slice(),
            [Predicate::Range(RangePredicate {
                extra_key: Some(key),
                ..
            })] if *key == nan_key
        ));
        builder.output.clear();
        let expr = json_expr("$.a", None)
            .eq(lit("x"))
            .or(json_expr("$.b", None).eq(lit("y")));
        builder.traverse_and_collect(&expr);
        assert!(builder.output.is_empty());
        let string_target = IndexTarget::new_json_path(1, vec!["a".into()]).unwrap();
        for pattern in [
            ScalarValue::Utf8(Some("a.*[ip]".into())),
            ScalarValue::Utf8View(Some("a.*[ip]".into())),
            ScalarValue::LargeUtf8(Some("a.*[ip]".into())),
        ] {
            builder.output.clear();
            builder
                .collect_regex_match(&json_expr("$.a", None), &Expr::Literal(pattern, None))
                .unwrap();
            assert_eq!(builder.output.len(), 1);
            assert_eq!(builder.output.get(&string_target).unwrap().len(), 1);
        }
    }

    #[test]
    fn test_collect_and_basic() {
        let (_d, factory) = PuffinManagerFactory::new_for_test_block("test_collect_and_basic_");

        let metadata = test_region_metadata();
        let mut builder = InvertedIndexApplierBuilder::new(
            "test".to_string(),
            PathType::Bare,
            test_object_store(),
            &metadata,
            HashSet::from_iter([1, 2, 3]),
            factory,
        );

        let expr = Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::BinaryExpr(BinaryExpr {
                left: Box::new(tag_column()),
                op: Operator::RegexMatch,
                right: Box::new(string_lit("bar")),
            })),
            op: Operator::And,
            right: Box::new(Expr::Between(Between {
                expr: Box::new(tag_column2()),
                negated: false,
                low: Box::new(int64_lit(123)),
                high: Box::new(int64_lit(456)),
            })),
        });

        builder.traverse_and_collect(&expr);
        let predicates = builder
            .output
            .get(&index::target::IndexTarget::ColumnId(1))
            .unwrap();
        assert_eq!(predicates.len(), 1);
        assert_eq!(
            predicates[0],
            Predicate::RegexMatch(RegexMatchPredicate {
                pattern: "bar".to_string()
            })
        );
        let predicates = builder
            .output
            .get(&index::target::IndexTarget::ColumnId(2))
            .unwrap();
        assert_eq!(predicates.len(), 1);
        assert_eq!(
            predicates[0],
            Predicate::Range(RangePredicate {
                range: Range {
                    lower: Some(Bound {
                        inclusive: true,
                        value: encoded_int64(123),
                    }),
                    upper: Some(Bound {
                        inclusive: true,
                        value: encoded_int64(456),
                    }),
                },
                extra_key: None,
            })
        );
    }

    /// Collects the predicates of `expr` on an indexed column `v` of the given type.
    pub(crate) fn collect_predicates(data_type: ConcreteDataType, expr: &Expr) -> Vec<Predicate> {
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1, 1));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("v", data_type, true),
                semantic_type: SemanticType::Field,
                column_id: 1,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 2,
            });
        let metadata = builder.build().unwrap();

        let (_d, factory) = PuffinManagerFactory::new_for_test_block("collect_predicates_");
        let mut builder = InvertedIndexApplierBuilder::new(
            "test".to_string(),
            PathType::Bare,
            test_object_store(),
            &metadata,
            HashSet::from([1]),
            factory,
        );
        builder.traverse_and_collect(expr);
        builder
            .output
            .remove(&IndexTarget::ColumnId(1))
            .unwrap_or_default()
    }

    pub(crate) fn test_region_metadata() -> RegionMetadata {
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1234, 5678));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("a", ConcreteDataType::string_datatype(), false),
                semantic_type: SemanticType::Tag,
                column_id: 1,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("b", ConcreteDataType::int64_datatype(), false),
                semantic_type: SemanticType::Tag,
                column_id: 2,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("c", ConcreteDataType::string_datatype(), false),
                semantic_type: SemanticType::Field,
                column_id: 3,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "d",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 4,
            })
            .primary_key(vec![1, 2]);
        builder.build().unwrap()
    }

    pub(crate) fn test_object_store() -> ObjectStore {
        ObjectStore::new(Memory::default()).unwrap()
    }

    pub(crate) fn tag_column() -> Expr {
        Expr::Column(Column::from_name("a"))
    }

    pub(crate) fn tag_column2() -> Expr {
        Expr::Column(Column::from_name("b"))
    }

    pub(crate) fn field_column() -> Expr {
        Expr::Column(Column::from_name("c"))
    }

    pub(crate) fn nonexistent_column() -> Expr {
        Expr::Column(Column::from_name("nonexistence"))
    }

    pub(crate) fn string_lit(s: impl Into<String>) -> Expr {
        s.into().lit()
    }

    pub(crate) fn int64_lit(i: impl Into<i64>) -> Expr {
        i.into().lit()
    }

    pub(crate) fn encoded_string(s: impl Into<String>) -> Vec<u8> {
        let mut bytes = vec![];
        IndexValueCodec::encode_nonnull_value(
            Value::from(s.into()).as_value_ref(),
            &SortField::new(ConcreteDataType::string_datatype()),
            &mut bytes,
        )
        .unwrap();
        bytes
    }

    pub(crate) fn encoded_int64(s: impl Into<i64>) -> Vec<u8> {
        let mut bytes = vec![];
        IndexValueCodec::encode_nonnull_value(
            Value::from(s.into()).as_value_ref(),
            &SortField::new(ConcreteDataType::int64_datatype()),
            &mut bytes,
        )
        .unwrap();
        bytes
    }

    fn json_expr(path: &str, ty: Option<ScalarValue>) -> Expr {
        use datafusion_expr::expr::ScalarFunction;
        let mut args = vec![datafusion_expr::col("attrs"), string_lit(path)];
        if let Some(ty) = ty {
            args.push(Expr::Literal(ty, None));
        }
        Expr::ScalarFunction(ScalarFunction::new_udf(JsonGetWithType::udf(), args))
    }

    fn json_metadata() -> RegionMetadata {
        use datatypes::extension::json::JsonMetadata;
        use datatypes::json::{JsonSettings, JsonTypeHint};
        use datatypes::types::json_type::{JsonNativeType, JsonObjectType};
        let mut column = ColumnSchema::new(
            "attrs",
            ConcreteDataType::json2(JsonNativeType::Object(JsonObjectType::new())),
            true,
        );
        let hints = [
            (vec!["a"], true),
            (vec!["b"], true),
            (vec!["a.b"], true),
            (vec!["nested", "value"], true),
            (vec!["unindexed"], false),
        ]
        .into_iter()
        .map(|(path, inverted_index)| JsonTypeHint {
            path: path.into_iter().map(String::from).collect(),
            data_type: ConcreteDataType::string_datatype(),
            inverted_index,
            skipping_index: None,
            fulltext_index: None,
        })
        .chain(
            [
                ("n", ConcreteDataType::int64_datatype()),
                ("f", ConcreteDataType::float64_datatype()),
            ]
            .map(|(path, data_type)| JsonTypeHint {
                path: vec![path.into()],
                data_type,
                inverted_index: true,
                skipping_index: None,
                fulltext_index: None,
            }),
        )
        .collect();
        column.with_extension_type(&Json2ExtensionType::new(Arc::new(JsonMetadata::new(
            JsonSettings::try_new(hints, Some(0)).unwrap(),
        ))));
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1, 1));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: column,
                column_id: 1,
                semantic_type: SemanticType::Field,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                column_id: 2,
                semantic_type: SemanticType::Timestamp,
            });
        builder.build().unwrap()
    }
}
