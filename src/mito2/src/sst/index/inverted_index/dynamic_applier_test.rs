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

//! Tests of the live-handle dynamic inverted-index applier.
//!
//! Covers the phase-1 admission matrix, the partitioned CASE union, the NULL guards, the
//! live handle (add, generation change), fail-open on an unknown index, rename and type
//! drift, and the differential result check against the parquet-only path.

use std::collections::HashSet;

use api::v1::SemanticType;
use datafusion::physical_plan::PhysicalExpr;
use datafusion::physical_plan::expressions::{
    BinaryExpr as PhysicalBinaryExpr, CaseExpr, CastExpr, Column as PhysicalColumn,
    DynamicFilterPhysicalExpr, InListExpr, IsNullExpr, NotExpr, lit, try_cast,
};
use datafusion_common::ScalarValue;
use datafusion_expr::{Expr, Operator, col};
use datatypes::arrow::array::{
    Array, ArrayRef, BinaryDictionaryBuilder, Int64Array, StringArray, TimestampMillisecondArray,
    UInt8Array, UInt64Array,
};
use datatypes::arrow::datatypes::{
    DataType as ArrowDataType, Field, Schema as ArrowSchema, TimeUnit,
};
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::data_type::ConcreteDataType;
use datatypes::schema::ColumnSchema;
use mito_codec::row_converter::{DensePrimaryKeyCodec, PrimaryKeyCodecExt, SortField};
use parquet::basic::Type as PhysicalType;
use parquet::file::metadata::{
    ColumnChunkMetaData, FileMetaData, ParquetMetaData, RowGroupMetaData,
};
use parquet::file::statistics::Statistics;
use parquet::schema::types::{SchemaDescriptor, Type};
use store_api::metadata::{ColumnMetadata, RegionMetadata, RegionMetadataBuilder};
use store_api::region_request::PathType;
use store_api::storage::RegionId;
use table::predicate::Predicate;

use super::*;
use crate::access_layer::{Metrics, RegionFilePathFactory, WriteType};
use crate::cache::{CacheManager, CacheStrategy};
use crate::config::IndexConfig;
use crate::read::flat_projection::FlatProjectionMapper;
use crate::read::read_columns::ReadColumns;
use crate::region::options::{IndexOptions, InvertedIndexOptions};
use crate::sst::file::{FileHandle, FileMeta};
use crate::sst::file_purger::NoopFilePurger;
use crate::sst::index::registry::IndexRegistry;
use crate::sst::index::{IndexBuildType, IndexerBuilderImpl};
use crate::sst::parquet::WriteOptions;
use crate::sst::parquet::metadata::MetadataLoader;
use crate::sst::parquet::reader::{
    MetadataCacheMetrics, ParquetReader, ParquetReaderBuilder, ReaderMetrics,
};
use crate::sst::parquet::row_selection::RowGroupSelection;
use crate::sst::parquet::writer::ParquetWriter;
use crate::sst::{FlatSchemaOptions, to_flat_sst_arrow_schema};
use crate::test_util::TestEnv;
use crate::test_util::sst_util::{
    new_flat_source_from_record_batches, new_record_batch_with_custom_sequence, sst_region_metadata,
};

const FILE_DIR: &str = "/";
const TAG_COLUMN_ID: ColumnId = 0;
const PAYLOAD_COLUMN_ID: ColumnId = 1;
const TS_COLUMN_ID: ColumnId = 2;

// ---------------------------------------------------------------------------
// Fixtures
// ---------------------------------------------------------------------------

/// Builds the prototype schema: one `Int64` tag (the primary key, so the flat format
/// stores it as a raw column), one wide string field, and the time index.
fn test_metadata() -> Arc<RegionMetadata> {
    tag_metadata(ConcreteDataType::int64_datatype(), false, true)
}

/// The prototype schema with the tag's inverted index switched off.
fn unindexed_metadata() -> Arc<RegionMetadata> {
    tag_metadata(ConcreteDataType::int64_datatype(), false, false)
}

fn tag_metadata(ty: ConcreteDataType, nullable: bool, with_index: bool) -> Arc<RegionMetadata> {
    let mut builder = RegionMetadataBuilder::new(RegionId::new(0, 0));
    builder
        .push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new("tag".to_string(), ty, nullable)
                .with_inverted_index(with_index),
            semantic_type: SemanticType::Tag,
            column_id: TAG_COLUMN_ID,
        })
        .push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new(
                "payload".to_string(),
                ConcreteDataType::string_datatype(),
                true,
            ),
            semantic_type: SemanticType::Field,
            column_id: PAYLOAD_COLUMN_ID,
        })
        .push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new(
                "ts".to_string(),
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            semantic_type: SemanticType::Timestamp,
            column_id: TS_COLUMN_ID,
        })
        .primary_key(vec![TAG_COLUMN_ID]);
    Arc::new(builder.build().unwrap())
}

/// The prototype schema with a `Float64` tag, to test the type slice.
fn float_tag_metadata() -> Arc<RegionMetadata> {
    let mut builder = RegionMetadataBuilder::new(RegionId::new(0, 0));
    builder
        .push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new(
                "tag".to_string(),
                ConcreteDataType::float64_datatype(),
                false,
            )
            .with_inverted_index(true),
            semantic_type: SemanticType::Tag,
            column_id: TAG_COLUMN_ID,
        })
        .push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new(
                "ts".to_string(),
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            semantic_type: SemanticType::Timestamp,
            column_id: TS_COLUMN_ID,
        })
        .primary_key(vec![TAG_COLUMN_ID]);
    Arc::new(builder.build().unwrap())
}

fn indexed_column_ids(metadata: &RegionMetadata) -> HashSet<ColumnId> {
    metadata.inverted_indexed_column_ids(std::iter::empty())
}

/// Two inverted-indexed tags, to pin the conservative multi-column degradation.
fn two_tag_metadata() -> Arc<RegionMetadata> {
    let mut builder = RegionMetadataBuilder::new(RegionId::new(0, 0));
    for (name, column_id) in [("tag_a", TAG_COLUMN_ID), ("tag_b", PAYLOAD_COLUMN_ID)] {
        builder.push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new(
                name.to_string(),
                ConcreteDataType::int64_datatype(),
                false,
            )
            .with_inverted_index(true),
            semantic_type: SemanticType::Tag,
            column_id,
        });
    }
    builder
        .push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new(
                "ts".to_string(),
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            semantic_type: SemanticType::Timestamp,
            column_id: TS_COLUMN_ID,
        })
        .primary_key(vec![TAG_COLUMN_ID, PAYLOAD_COLUMN_ID]);
    Arc::new(builder.build().unwrap())
}

/// Arrow schema used to build physical expressions over the fixture columns.
fn fixture_arrow_schema() -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new(vec![
        Field::new("tag", ArrowDataType::Int64, false),
        Field::new("payload", ArrowDataType::Utf8, true),
        Field::new(
            "ts",
            ArrowDataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        ),
    ]))
}

fn phys_col_on(schema: &ArrowSchema, name: &str) -> Arc<dyn PhysicalExpr> {
    let index = schema.index_of(name).unwrap();
    Arc::new(PhysicalColumn::new(name, index))
}

/// Arrow schema of [`two_tag_metadata`].
fn two_tag_arrow_schema() -> ArrowSchema {
    ArrowSchema::new(vec![
        Field::new("tag_a", ArrowDataType::Int64, false),
        Field::new("tag_b", ArrowDataType::Int64, false),
    ])
}

/// A `Utf8` string list.
fn utf8_list(values: &[&str]) -> Vec<ScalarValue> {
    values
        .iter()
        .map(|value| ScalarValue::Utf8(Some((*value).to_string())))
        .collect()
}

/// The same values as `Dictionary(UInt32, Utf8)` scalars, as a membership published
/// against a dictionary-encoded tag carries them.
fn dictionary_list(values: &[&str]) -> Vec<ScalarValue> {
    utf8_list(values)
        .into_iter()
        .map(|value| ScalarValue::Dictionary(Box::new(ArrowDataType::UInt32), Box::new(value)))
        .collect()
}

/// Builds the lossless `Dictionary(UInt32, Utf8) -> Utf8` cast over `expr`.
fn dictionary_cast(expr: Arc<dyn PhysicalExpr>) -> Arc<dyn PhysicalExpr> {
    Arc::new(CastExpr::new(expr, ArrowDataType::Utf8, None))
}

/// Builds a positive `IN` list over `expr`, coercing nothing.
fn phys_in_list_over(
    schema: &ArrowSchema,
    expr: Arc<dyn PhysicalExpr>,
    values: Vec<ScalarValue>,
) -> Arc<dyn PhysicalExpr> {
    let list = values
        .into_iter()
        .map(|value| lit(value) as Arc<dyn PhysicalExpr>)
        .collect::<Vec<_>>();
    Arc::new(InListExpr::try_new(expr, list, false, schema).unwrap())
}

fn phys_col(name: &str) -> Arc<dyn PhysicalExpr> {
    phys_col_on(&fixture_arrow_schema(), name)
}

fn phys_in_list(name: &str, values: Vec<ScalarValue>, negated: bool) -> Arc<dyn PhysicalExpr> {
    let schema = fixture_arrow_schema();
    let list = values
        .into_iter()
        .map(|value| lit(value) as Arc<dyn PhysicalExpr>)
        .collect::<Vec<_>>();
    Arc::new(InListExpr::try_new(phys_col(name), list, negated, &schema).unwrap())
}

fn phys_eq(name: &str, value: ScalarValue) -> Arc<dyn PhysicalExpr> {
    Arc::new(PhysicalBinaryExpr::new(
        phys_col(name),
        Operator::Eq,
        lit(value),
    ))
}

fn phys_cmp(name: &str, op: Operator, value: ScalarValue) -> Arc<dyn PhysicalExpr> {
    Arc::new(PhysicalBinaryExpr::new(phys_col(name), op, lit(value)))
}

fn phys_combine(
    left: Arc<dyn PhysicalExpr>,
    op: Operator,
    right: Arc<dyn PhysicalExpr>,
) -> Arc<dyn PhysicalExpr> {
    Arc::new(PhysicalBinaryExpr::new(left, op, right))
}

fn int64_list(values: &[i64]) -> Vec<ScalarValue> {
    values
        .iter()
        .map(|value| ScalarValue::Int64(Some(*value)))
        .collect()
}

/// Creates a live dynamic filter handle whose producer declares `children`.
fn dyn_handle_on(
    children: Vec<Arc<dyn PhysicalExpr>>,
    expr: Arc<dyn PhysicalExpr>,
) -> Arc<DynamicFilterPhysicalExpr> {
    Arc::new(DynamicFilterPhysicalExpr::new(children, expr))
}

/// Creates a live dynamic filter handle over `expr`.
fn dyn_handle(expr: Arc<dyn PhysicalExpr>) -> Arc<DynamicFilterPhysicalExpr> {
    dyn_handle_on(vec![phys_col("tag")], expr)
}

fn logical_atom(name: &str, values: Vec<ScalarValue>) -> Expr {
    Expr::InList(datafusion_expr::expr::InList {
        expr: Box::new(col(name)),
        list: values
            .into_iter()
            .map(|value| Expr::Literal(value, None))
            .collect(),
        negated: false,
    })
}

/// Builds a boolean dynamic CASE filter.
fn case_filter(
    route: Option<Arc<dyn PhysicalExpr>>,
    branches: Vec<(Arc<dyn PhysicalExpr>, Arc<dyn PhysicalExpr>)>,
    else_expr: Option<Arc<dyn PhysicalExpr>>,
) -> Arc<dyn PhysicalExpr> {
    Arc::new(CaseExpr::try_new(route, branches, else_expr).unwrap())
}

fn bool_lit(value: bool) -> Arc<dyn PhysicalExpr> {
    lit(ScalarValue::Boolean(Some(value)))
}

// ---------------------------------------------------------------------------
// Admission matrix
// ---------------------------------------------------------------------------

#[test]
fn test_dynamic_index_admission_matrix() {
    let metadata = test_metadata();
    let indexed = indexed_column_ids(&metadata);

    let schema = fixture_arrow_schema();
    let admit = |exprs: Vec<Arc<dyn PhysicalExpr>>| {
        admit_dynamic_filters(&metadata, &indexed, &schema, &exprs)
            .map(|admitted| admitted.column.name)
    };

    // Accepted: a positive IN list and an equality on the indexed Int64 tag.
    assert_eq!(
        Some("tag".to_string()),
        admit(vec![phys_in_list("tag", int64_list(&[1, 2, 3]), false)])
    );
    assert_eq!(
        Some("tag".to_string()),
        admit(vec![phys_eq("tag", ScalarValue::Int64(Some(7)))])
    );
    // Accepted: several top-level conjuncts on the same single column.
    assert_eq!(
        Some("tag".to_string()),
        admit(vec![phys_combine(
            phys_in_list("tag", int64_list(&[1, 2]), false),
            Operator::And,
            phys_eq("tag", ScalarValue::Int64(Some(9))),
        )])
    );

    // Rejected: a negated IN list.
    assert_eq!(
        None,
        admit(vec![phys_in_list("tag", int64_list(&[1, 2]), true)])
    );
    // Rejected: OR of two admitted atoms.
    assert_eq!(
        None,
        admit(vec![phys_combine(
            phys_eq("tag", ScalarValue::Int64(Some(1))),
            Operator::Or,
            phys_eq("tag", ScalarValue::Int64(Some(2))),
        )])
    );
    // Rejected: NOT.
    assert_eq!(
        None,
        admit(vec![Arc::new(NotExpr::new(phys_in_list(
            "tag",
            int64_list(&[1, 2]),
            false
        )))])
    );
    // Rejected: IS NULL / IS NOT NULL.
    assert_eq!(
        None,
        admit(vec![Arc::new(IsNullExpr::new(phys_col("tag")))])
    );
    assert_eq!(
        None,
        admit(vec![Arc::new(
            datafusion::physical_plan::expressions::IsNotNullExpr::new(phys_col("tag"))
        )])
    );
    // Rejected: a CASE whose branch is not a necessary membership.
    let case = CaseExpr::try_new(
        None,
        vec![(
            phys_eq("tag", ScalarValue::Int64(Some(1))),
            lit(ScalarValue::Int64(Some(1))),
        )],
        Some(lit(ScalarValue::Int64(Some(0)))),
    )
    .unwrap();
    assert_eq!(None, admit(vec![Arc::new(case)]));
    // Rejected: a function/struct/hash-lookup style wrapper (a cast function here).
    assert_eq!(
        None,
        admit(vec![
            try_cast(
                phys_col("tag"),
                &fixture_arrow_schema(),
                ArrowDataType::Int64
            )
            .unwrap()
        ])
    );
    // Range comparisons are declined by the inverted translator.
    for op in [Operator::Gt, Operator::GtEq, Operator::Lt, Operator::LtEq] {
        assert_eq!(
            None,
            admit(vec![phys_cmp("tag", op, ScalarValue::Int64(Some(5)))])
        );
    }
    // Rejected: two range conjuncts on one column, i.e. what a physical BETWEEN looks like.
    assert_eq!(
        None,
        admit(vec![phys_combine(
            phys_cmp("tag", Operator::GtEq, ScalarValue::Int64(Some(1))),
            Operator::And,
            phys_cmp("tag", Operator::LtEq, ScalarValue::Int64(Some(9))),
        )])
    );
    // Rejected: a mirrored range (`lit < col`) is not the published shape.
    assert_eq!(
        None,
        admit(vec![phys_combine(
            lit(ScalarValue::Int64(Some(1))),
            Operator::Lt,
            phys_col("tag"),
        )])
    );
    // Rejected: NotEq.
    assert_eq!(
        None,
        admit(vec![phys_cmp(
            "tag",
            Operator::NotEq,
            ScalarValue::Int64(Some(1))
        )])
    );
    // Rejected: a non-literal right-hand side.
    assert_eq!(
        None,
        admit(vec![phys_combine(
            phys_col("tag"),
            Operator::Gt,
            phys_col("payload"),
        )])
    );
    assert_eq!(
        None,
        admit(vec![phys_combine(
            phys_col("tag"),
            Operator::Gt,
            phys_combine(
                phys_col("tag"),
                Operator::Plus,
                lit(ScalarValue::Int64(Some(1))),
            ),
        )])
    );
    // Rejected: a NULL range literal.
    assert_eq!(
        None,
        admit(vec![phys_cmp(
            "tag",
            Operator::Gt,
            ScalarValue::Int64(None)
        )])
    );
    // Rejected: a range on a nullable column of the wrong type.
    assert_eq!(
        None,
        admit(vec![phys_cmp(
            "tag",
            Operator::Gt,
            ScalarValue::Float64(Some(1.5))
        )])
    );
    // Rejected: a range on a non-tag column.
    assert_eq!(
        None,
        admit(vec![phys_cmp(
            "payload",
            Operator::Gt,
            ScalarValue::Utf8(Some("a".to_string()))
        )])
    );

    // Rejected: a NULL literal inside the list.
    assert_eq!(
        None,
        admit(vec![phys_in_list(
            "tag",
            vec![ScalarValue::Int64(Some(1)), ScalarValue::Int64(None)],
            false
        )])
    );
    // Rejected: an empty list.
    assert_eq!(None, admit(vec![phys_in_list("tag", vec![], false)]));

    // Rejected: a non-tag column, even when it is inverted indexed.
    assert_eq!(
        None,
        admit(vec![phys_in_list(
            "payload",
            vec![ScalarValue::Utf8(Some("a".to_string()))],
            false
        )])
    );
    // Rejected: a tag without an inverted index.
    let plain = (*metadata).clone();
    assert!(
        admit_dynamic_filters(
            &plain,
            &HashSet::new(),
            &schema,
            &[phys_in_list("tag", int64_list(&[1, 2]), false)]
        )
        .is_none()
    );
    // Rejected: a float tag (outside the type slice).
    let float_metadata = float_tag_metadata();
    let float_schema = ArrowSchema::new(vec![Field::new("tag", ArrowDataType::Float64, false)]);
    let float_expr: Arc<dyn PhysicalExpr> = Arc::new(
        InListExpr::try_new(
            phys_col_on(&float_schema, "tag"),
            vec![lit(ScalarValue::Float64(Some(1.5)))],
            false,
            &float_schema,
        )
        .unwrap(),
    );
    assert!(
        admit_dynamic_filters(
            &float_metadata,
            &indexed_column_ids(&float_metadata),
            &float_schema,
            &[float_expr]
        )
        .is_none()
    );

    // Rejected: a literal type that does not match the column type exactly. DataFusion
    // rejects such a list before the applier sees it, so the type guard is checked on
    // the logical atoms directly.
    let int_type = ConcreteDataType::int64_datatype();
    assert!(atom_literals_match(
        &logical_atom("tag", vec![ScalarValue::Int64(Some(1))]),
        &int_type
    ));
    assert!(!atom_literals_match(
        &logical_atom("tag", vec![ScalarValue::Utf8(Some("a".to_string()))]),
        &int_type
    ));
    assert!(!atom_literals_match(
        &logical_atom("tag", vec![ScalarValue::Float64(Some(1.5))]),
        &int_type
    ));
    assert!(!atom_literals_match(
        &logical_atom("tag", vec![ScalarValue::Int32(Some(1))]),
        &int_type
    ));
    // No dictionary or view reinterpretation.
    assert!(!atom_literals_match(
        &logical_atom(
            "tag",
            vec![ScalarValue::Dictionary(
                Box::new(ArrowDataType::Int32),
                Box::new(ScalarValue::Utf8(Some("a".to_string())))
            )]
        ),
        &ConcreteDataType::string_datatype()
    ));
    // String columns accept exactly a `Utf8` literal.
    assert!(atom_literals_match(
        &logical_atom("tag", vec![ScalarValue::Utf8(Some("a".to_string()))]),
        &ConcreteDataType::string_datatype()
    ));
    assert!(!atom_literals_match(
        &logical_atom("tag", vec![ScalarValue::Utf8View(Some("a".into()))]),
        &ConcreteDataType::string_datatype()
    ));

    // Two guarded columns: the first eligible tag column is kept.
    let two_columns = phys_combine(
        phys_in_list("tag", int64_list(&[1, 2]), false),
        Operator::And,
        phys_in_list(
            "payload",
            vec![ScalarValue::Utf8(Some("a".to_string()))],
            false,
        ),
    );
    let admitted = admit_dynamic_filters(&metadata, &indexed, &schema, &[two_columns])
        .expect("the first eligible tag is kept");
    assert_eq!("tag", admitted.column.name);
    assert_eq!(1, admitted.atoms.len());
}

#[test]
fn test_dynamic_index_extracts_membership_under_bounds_and_skips_unsupported_siblings() {
    let metadata = test_metadata();
    let indexed = indexed_column_ids(&metadata);
    let schema = fixture_arrow_schema();
    let admit = |exprs: Vec<Arc<dyn PhysicalExpr>>| {
        admit_dynamic_filters(&metadata, &indexed, &schema, &exprs)
    };

    // The producer's flat `bounds AND lookup` shape, with the lookup represented as a
    // positive `IN` list: bounds are skipped and the membership alone is admitted.
    let bounds = phys_combine(
        phys_cmp("tag", Operator::GtEq, ScalarValue::Int64(Some(1))),
        Operator::And,
        phys_cmp("tag", Operator::LtEq, ScalarValue::Int64(Some(9))),
    );
    let in_list = phys_in_list("tag", int64_list(&[2, 4, 6]), false);
    for filter in [
        phys_combine(bounds.clone(), Operator::And, in_list.clone()),
        phys_combine(in_list, Operator::And, bounds.clone()),
    ] {
        let admitted = admit(vec![filter]).expect("membership under bounds is admitted");
        assert_eq!("tag", admitted.column.name);
        assert_eq!(TAG_COLUMN_ID, admitted.column.column_id);
        assert_eq!(1, admitted.atoms.len());
        assert_eq!(
            logical_atom("tag", int64_list(&[2, 4, 6])),
            admitted.atoms[0]
        );
    }

    // The same producer shape with an equality atom.
    let equality = phys_combine(
        bounds.clone(),
        Operator::And,
        phys_eq("tag", ScalarValue::Int64(Some(5))),
    );
    let admitted = admit(vec![equality]).expect("equality under bounds is admitted");
    assert_eq!(1, admitted.atoms.len());
    assert_eq!(
        col("tag").eq(Expr::Literal(ScalarValue::Int64(Some(5)), None)),
        admitted.atoms[0]
    );
    // A bounds-only filter still declines.
    assert!(admit(vec![bounds.clone()]).is_none());

    // No descent through OR or NOT; a CASE whose THEN branch is not membership declines.
    let in_or = phys_combine(
        phys_in_list("tag", int64_list(&[1]), false),
        Operator::Or,
        phys_in_list("tag", int64_list(&[2]), false),
    );
    assert!(admit(vec![in_or.clone()]).is_none());
    assert!(admit(vec![phys_combine(bounds.clone(), Operator::And, in_or)]).is_none());
    let not_in: Arc<dyn PhysicalExpr> =
        Arc::new(NotExpr::new(phys_in_list("tag", int64_list(&[1]), false)));
    assert!(admit(vec![phys_combine(bounds.clone(), Operator::And, not_in)]).is_none());
    let case_in: Arc<dyn PhysicalExpr> = Arc::new(
        CaseExpr::try_new(
            None,
            vec![(
                phys_in_list("tag", int64_list(&[1]), false),
                lit(ScalarValue::Boolean(Some(true))),
            )],
            Some(lit(ScalarValue::Boolean(Some(false)))),
        )
        .unwrap(),
    );
    assert!(admit(vec![phys_combine(bounds.clone(), Operator::And, case_in)]).is_none());

    // A malformed filter next to bounds still declines instead of being partially
    // translated: a NULL IN literal is not dropped, and an equality with a mismatched
    // literal type is refused.
    for bad_expr in [
        phys_in_list(
            "tag",
            vec![ScalarValue::Int64(Some(1)), ScalarValue::Int64(None)],
            false,
        ),
        phys_eq("tag", ScalarValue::Float64(Some(1.5))),
    ] {
        let filter = phys_combine(bounds.clone(), Operator::And, bad_expr);
        assert!(admit(vec![filter]).is_none());
    }
}

/// A partitioned join publishes a routed CASE whose branches carry
/// `bounds AND IN` / equality membership and whose ELSE is false. The union of every
/// branch's necessary set is a necessary condition.
#[test]
fn test_dynamic_index_partitioned_case_unions_branch_membership() {
    let metadata = test_metadata();
    let indexed = indexed_column_ids(&metadata);
    let schema = fixture_arrow_schema();
    let admit =
        |expr: Arc<dyn PhysicalExpr>| admit_dynamic_filters(&metadata, &indexed, &schema, &[expr]);
    let bounds = || {
        phys_combine(
            phys_cmp("tag", Operator::GtEq, ScalarValue::Int64(Some(0))),
            Operator::And,
            phys_cmp("tag", Operator::LtEq, ScalarValue::Int64(Some(100))),
        )
    };
    let when = |value: i64| lit(ScalarValue::Int64(Some(value)));

    // `CASE tag WHEN 0 THEN bounds AND IN (1, 2) WHEN 1 THEN tag = 3
    //  WHEN 2 THEN false ELSE false END`
    let case = case_filter(
        Some(phys_col("tag")),
        vec![
            (
                when(0),
                phys_combine(
                    bounds(),
                    Operator::And,
                    phys_in_list("tag", int64_list(&[1, 2]), false),
                ),
            ),
            (when(1), phys_eq("tag", ScalarValue::Int64(Some(3)))),
            (when(2), bool_lit(false)),
        ],
        Some(bool_lit(false)),
    );
    let admitted = admit(case).expect("the partitioned CASE union is admitted");
    assert_eq!("tag", admitted.column.name);
    assert_eq!(TAG_COLUMN_ID, admitted.column.column_id);
    assert_eq!(
        vec![logical_atom("tag", int64_list(&[1, 2, 3]))],
        admitted.atoms
    );

    // Membership conjuncts within one branch intersect before the branches are unioned.
    let case = case_filter(
        Some(phys_col("tag")),
        vec![
            (
                when(0),
                phys_combine(
                    phys_in_list("tag", int64_list(&[1, 2, 3]), false),
                    Operator::And,
                    phys_eq("tag", ScalarValue::Int64(Some(2))),
                ),
            ),
            (when(1), phys_eq("tag", ScalarValue::Int64(Some(4)))),
        ],
        Some(bool_lit(false)),
    );
    let admitted = admit(case).expect("the branch intersection is admitted");
    assert_eq!(
        vec![logical_atom("tag", int64_list(&[2, 4]))],
        admitted.atoms
    );

    // A searched CASE needs no router; each WHEN still selects a membership branch.
    let case = case_filter(
        None,
        vec![
            (
                phys_eq("tag", ScalarValue::Int64(Some(1))),
                phys_in_list("tag", int64_list(&[5, 6]), false),
            ),
            (
                phys_eq("tag", ScalarValue::Int64(Some(2))),
                phys_eq("tag", ScalarValue::Int64(Some(7))),
            ),
        ],
        Some(bool_lit(false)),
    );
    let admitted = admit(case).expect("the searched CASE union is admitted");
    assert_eq!(
        vec![logical_atom("tag", int64_list(&[5, 6, 7]))],
        admitted.atoms
    );
}

#[test]
fn test_dynamic_index_partitioned_case_declines_unsupported_shapes() {
    let metadata = test_metadata();
    let indexed = indexed_column_ids(&metadata);
    let schema = fixture_arrow_schema();
    let admit =
        |expr: Arc<dyn PhysicalExpr>| admit_dynamic_filters(&metadata, &indexed, &schema, &[expr]);
    let when = |value: i64| lit(ScalarValue::Int64(Some(value)));
    let membership = || phys_in_list("tag", int64_list(&[1, 2]), false);
    let bounds_only = || phys_cmp("tag", Operator::GtEq, ScalarValue::Int64(Some(1)));
    let one_branch = |then_expr: Arc<dyn PhysicalExpr>,
                      else_expr: Option<Arc<dyn PhysicalExpr>>| {
        case_filter(Some(phys_col("tag")), vec![(when(0), then_expr)], else_expr)
    };

    // ELSE must be an explicit false. `CaseExpr::try_new` normalizes a NULL literal to a
    // missing ELSE, so both NULL and absent ELSE decline, as does true.
    assert!(admit(one_branch(membership(), None)).is_none());
    assert!(admit(one_branch(membership(), Some(bool_lit(true)))).is_none());

    // Every non-false branch must contribute membership; bounds-only and true branches
    // decline the whole CASE.
    for then_expr in [bounds_only(), bool_lit(true)] {
        let case = case_filter(
            Some(phys_col("tag")),
            vec![(when(0), membership()), (when(1), then_expr)],
            Some(bool_lit(false)),
        );
        assert!(admit(case).is_none());
    }
    // A CASE whose only branch is false contributes an empty union and declines.
    let false_only = case_filter(
        Some(phys_col("tag")),
        vec![(when(0), bool_lit(false))],
        Some(bool_lit(false)),
    );
    assert!(admit(false_only).is_none());

    // Mixed columns, whether across branches or within one conjunction, decline.
    let payload_member = phys_in_list(
        "payload",
        vec![ScalarValue::Utf8(Some("a".to_string()))],
        false,
    );
    let mixed_branches = case_filter(
        Some(phys_col("tag")),
        vec![(when(0), membership()), (when(1), payload_member.clone())],
        Some(bool_lit(false)),
    );
    assert!(admit(mixed_branches).is_none());
    let mixed_conjunction = case_filter(
        Some(phys_col("tag")),
        vec![(
            when(0),
            phys_combine(membership(), Operator::And, payload_member),
        )],
        Some(bool_lit(false)),
    );
    assert!(admit(mixed_conjunction).is_none());
    let other_column = case_filter(
        Some(phys_col("tag")),
        vec![(
            when(0),
            phys_in_list(
                "payload",
                vec![ScalarValue::Utf8(Some("a".to_string()))],
                false,
            ),
        )],
        Some(bool_lit(false)),
    );
    assert!(admit(other_column).is_none());

    // NULL list literals and empty intersections decline.
    let null_literal = case_filter(
        Some(phys_col("tag")),
        vec![(
            when(0),
            phys_in_list(
                "tag",
                vec![ScalarValue::Int64(Some(1)), ScalarValue::Int64(None)],
                false,
            ),
        )],
        Some(bool_lit(false)),
    );
    assert!(admit(null_literal).is_none());
    let empty_intersection = case_filter(
        Some(phys_col("tag")),
        vec![(
            when(0),
            phys_combine(
                phys_in_list("tag", int64_list(&[1]), false),
                Operator::And,
                phys_in_list("tag", int64_list(&[2]), false),
            ),
        )],
        Some(bool_lit(false)),
    );
    assert!(admit(empty_intersection).is_none());

    // A null-preserving OR wrapper is not entered.
    let valid = one_branch(membership(), Some(bool_lit(false)));
    let wrapped = phys_combine(
        Arc::new(IsNullExpr::new(phys_col("tag"))),
        Operator::Or,
        valid,
    );
    assert!(admit(wrapped).is_none());

    // The union budget is all-or-nothing: one value past it declines.
    let over = MAX_CASE_UNION_VALUES + 1;
    let split = over / 2;
    let values: Vec<i64> = (0..over as i64).collect();
    let large = case_filter(
        Some(phys_col("tag")),
        vec![
            (
                when(0),
                phys_in_list("tag", int64_list(&values[..split]), false),
            ),
            (
                when(1),
                phys_in_list("tag", int64_list(&values[split..]), false),
            ),
        ],
        Some(bool_lit(false)),
    );
    assert!(admit(large).is_none());
}

/// A `STRING` primary-key tag is read as `Dictionary(UInt32, Utf8)`, so a join reaches it
/// through the lossless dictionary-to-`Utf8` cast or through dictionary literals. Both
/// keep the column's identity, its declared type and its per-file guards; every other cast
/// declines.
#[test]
fn test_dynamic_index_admits_dictionary_string_tag() {
    let metadata = tag_metadata(ConcreteDataType::string_datatype(), false, true);
    let indexed = indexed_column_ids(&metadata);
    let mapper = FlatProjectionMapper::new(&metadata, 0..3).unwrap();
    let plain_schema = mapper.output_schema().arrow_schema().clone();
    let schema = mapper
        .with_pk_dictionary_encoding()
        .output_schema()
        .arrow_schema()
        .clone();
    let admit = |exprs: Vec<Arc<dyn PhysicalExpr>>| {
        admit_dynamic_filters(&metadata, &indexed, &schema, &exprs)
    };

    let dictionary_column: Arc<dyn PhysicalExpr> = Arc::new(PhysicalColumn::new("tag", 0));
    let cast = dictionary_cast(Arc::clone(&dictionary_column));

    // Accepted: the join's `CAST(tag AS Utf8) IN (...)` shape.
    let admitted = admit(vec![phys_in_list_over(
        &schema,
        Arc::clone(&cast),
        utf8_list(&["a", "b"]),
    )])
    .expect("a dictionary cast over a string tag is admitted");
    assert_eq!("tag", admitted.column.name);
    assert_eq!(TAG_COLUMN_ID, admitted.column.column_id);
    // The cast is only a representation change: the declared type stays `String`,
    // which is what the index keys are encoded from.
    assert_eq!(
        ConcreteDataType::string_datatype(),
        admitted.column.data_type
    );
    assert!(!admitted.column.nullable);
    assert_eq!(
        vec![logical_atom("tag", utf8_list(&["a", "b"]))],
        admitted.atoms
    );

    // Accepted: the equality shape.
    let equality: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
        Arc::clone(&cast),
        Operator::Eq,
        lit(ScalarValue::Utf8(Some("x".to_string()))),
    ));
    let admitted_equality = admit(vec![equality]).expect("a dictionary cast equality is admitted");
    assert_eq!(
        col("tag").eq(Expr::Literal(
            ScalarValue::Utf8(Some("x".to_string())),
            None
        )),
        admitted_equality.atoms[0]
    );

    // Accepted: a join against another dictionary tag keeps a bare column and publishes
    // dictionary literals; the atom is the same one the `Utf8` publication produces.
    let admitted_literals = admit(vec![phys_in_list_over(
        &schema,
        Arc::clone(&dictionary_column),
        dictionary_list(&["a", "b"]),
    )])
    .expect("dictionary literals are unwrapped");
    assert_eq!(
        vec![logical_atom("tag", utf8_list(&["a", "b"]))],
        admitted_literals.atoms
    );

    // The declared children of the producer's handle carry the same cast.
    let handle = dyn_handle_on(
        vec![Arc::clone(&cast)],
        phys_in_list_over(&schema, Arc::clone(&cast), utf8_list(&["a"])),
    );
    assert_eq!(
        Some("tag".to_string()),
        declared_column_name(&handle, &schema)
    );
    // A plain column declaration keeps working.
    assert_eq!(
        Some("tag".to_string()),
        declared_column_name(
            &dyn_handle_on(
                vec![Arc::clone(&dictionary_column)],
                lit(ScalarValue::Boolean(Some(true)))
            ),
            &schema
        )
    );

    for target in [ArrowDataType::Utf8View, ArrowDataType::LargeUtf8] {
        let other: Arc<dyn PhysicalExpr> =
            Arc::new(CastExpr::new(dictionary_column.clone(), target, None));
        assert!(physical_tag_column(&other, &schema).is_none());
    }
    assert!(physical_tag_column(&cast, &plain_schema).is_none());
    assert!(physical_tag_column(&dictionary_cast(cast.clone()), &schema).is_none());
    let mismatched = dictionary_cast(Arc::new(PhysicalColumn::new("tag", 1)));
    assert!(physical_tag_column(&mismatched, &schema).is_none());
    let wrong_key = ArrowSchema::new(vec![Field::new(
        "tag",
        ArrowDataType::Dictionary(
            Box::new(ArrowDataType::Int32),
            Box::new(ArrowDataType::Utf8),
        ),
        false,
    )]);
    assert!(physical_tag_column(&cast, &wrong_key).is_none());
    // A dictionary literal keyed by anything else is left untouched and then rejected by
    // the string type guard; a NULL dictionary literal declines outright.
    let int_keyed = ScalarValue::Dictionary(
        Box::new(ArrowDataType::Int32),
        Box::new(ScalarValue::Utf8(Some("a".to_string()))),
    );
    assert_eq!(Some(int_keyed.clone()), nonnull_literal(&lit(int_keyed)));
    assert_eq!(
        None,
        nonnull_literal(&lit(ScalarValue::Dictionary(
            Box::new(ArrowDataType::UInt32),
            Box::new(ScalarValue::Utf8(None)),
        )))
    );

    // The per-file guards are those of the declared `String` tag. A non-nullable tag
    // needs no proof, and a nullable one needs zero NULLs in this file.
    assert!(guards_pass(
        &admitted.column,
        &metadata,
        &test_read_format(&metadata),
        &synthetic_parquet_meta(None)
    ));
    let nullable = tag_metadata(ConcreteDataType::string_datatype(), true, true);
    let nullable_format = test_read_format(&nullable);
    let nullable_admitted = admit_dynamic_filters(
        &nullable,
        &indexed_column_ids(&nullable),
        &schema,
        &[phys_in_list_over(&schema, cast, utf8_list(&["a"]))],
    )
    .expect("a nullable dictionary tag is admitted behind the NULL proof");
    assert!(nullable_admitted.column.nullable);
    assert!(guards_pass(
        &nullable_admitted.column,
        &nullable,
        &nullable_format,
        &synthetic_parquet_meta(Some(0))
    ));
    assert!(!guards_pass(
        &nullable_admitted.column,
        &nullable,
        &nullable_format,
        &synthetic_parquet_meta(Some(2))
    ));
    assert!(!guards_pass(
        &nullable_admitted.column,
        &nullable,
        &nullable_format,
        &synthetic_parquet_meta(None)
    ));
}

#[test]
fn test_dynamic_index_keeps_one_of_two_indexed_tags() {
    // Both indexed tags stay tracked; one column's atoms are retained and the other is
    // dropped instead of declining the whole translation.
    let two_tags = two_tag_metadata();
    let two_schema = two_tag_arrow_schema();
    let eq_on = |name: &str| -> Arc<dyn PhysicalExpr> {
        Arc::new(PhysicalBinaryExpr::new(
            phys_col_on(&two_schema, name),
            Operator::Eq,
            lit(ScalarValue::Int64(Some(1))),
        ))
    };
    let handle_a = dyn_handle_on(vec![phys_col_on(&two_schema, "tag_a")], eq_on("tag_a"));
    let handle_b = dyn_handle_on(vec![phys_col_on(&two_schema, "tag_b")], eq_on("tag_b"));
    let two_indexed = indexed_column_ids(&two_tags);
    assert_eq!(
        2,
        eligible_dynamic_filters(
            &[Arc::clone(&handle_a), Arc::clone(&handle_b)],
            &two_tags,
            &two_indexed,
            &two_schema,
        )
        .len()
    );
    let admitted = admit_dynamic_filters(
        &two_tags,
        &two_indexed,
        &two_schema,
        &[eq_on("tag_a"), eq_on("tag_b")],
    )
    .expect("one indexed tag stays admitted");
    assert_eq!("tag_a", admitted.column.name);
    assert_eq!(TAG_COLUMN_ID, admitted.column.column_id);
    assert_eq!(
        vec![col("tag_a").eq(Expr::Literal(ScalarValue::Int64(Some(1)), None))],
        admitted.atoms
    );

    // A malformed first tag does not prevent keeping the second tag.
    let bad_a: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
        phys_col_on(&two_schema, "tag_a"),
        Operator::Eq,
        lit(ScalarValue::Float64(Some(1.5))),
    ));
    let admitted = admit_dynamic_filters(
        &two_tags,
        &two_indexed,
        &two_schema,
        &[bad_a, eq_on("tag_b")],
    )
    .expect("the second tag is kept when the first is malformed");
    assert_eq!("tag_b", admitted.column.name);
    assert_eq!(PAYLOAD_COLUMN_ID, admitted.column.column_id);

    // The retained column carries its own nullable flag for the per-file NULL guard.
    let mut nullable_metadata = (*two_tags).clone();
    nullable_metadata.column_metadatas[0].column_schema = ColumnSchema::new(
        "tag_a".to_string(),
        ConcreteDataType::int64_datatype(),
        true,
    )
    .with_inverted_index(true);
    let nullable_metadata = Arc::new(nullable_metadata);
    let admitted = admit_dynamic_filters(
        &nullable_metadata,
        &two_indexed,
        &two_schema,
        &[eq_on("tag_a"), eq_on("tag_b")],
    )
    .unwrap();
    assert_eq!("tag_a", admitted.column.name);
    assert!(admitted.column.nullable);
    let format = test_read_format(&nullable_metadata);
    assert!(guards_pass(
        &admitted.column,
        &nullable_metadata,
        &format,
        &synthetic_parquet_meta(Some(0))
    ));
    assert!(!guards_pass(
        &admitted.column,
        &nullable_metadata,
        &format,
        &synthetic_parquet_meta(Some(1))
    ));
    assert!(!guards_pass(
        &admitted.column,
        &nullable_metadata,
        &format,
        &synthetic_parquet_meta(None)
    ));
}

// ---------------------------------------------------------------------------
// NULL guards
// ---------------------------------------------------------------------------

/// Builds a synthetic parquet file metadata whose first leaf is the tag column.
///
/// `nulls` is the tag's null count; `None` means "the file has no statistics".
fn synthetic_parquet_meta(nulls: Option<u64>) -> ParquetMetaData {
    let names = [
        "tag",
        "payload",
        "ts",
        "__primary_key",
        "__sequence",
        "__op_type",
    ];
    let fields: Vec<std::sync::Arc<Type>> = names
        .iter()
        .map(|name| {
            let physical = if *name == "tag" || *name == "ts" || *name == "__sequence" {
                PhysicalType::INT64
            } else {
                PhysicalType::BYTE_ARRAY
            };
            std::sync::Arc::new(
                Type::primitive_type_builder(name, physical)
                    .build()
                    .unwrap(),
            )
        })
        .collect();
    let schema_descr = std::sync::Arc::new(SchemaDescriptor::new(std::sync::Arc::new(
        Type::group_type_builder("schema")
            .with_fields(fields)
            .build()
            .unwrap(),
    )));
    let chunks: Vec<_> = (0..schema_descr.num_columns())
        .map(|index| {
            let mut builder = ColumnChunkMetaData::builder(schema_descr.column(index));
            if index == 0
                && let Some(nulls) = nulls
            {
                builder = builder.set_statistics(Statistics::int64(
                    Some(1),
                    Some(100),
                    None,
                    Some(nulls),
                    true,
                ));
            }
            builder.build().unwrap()
        })
        .collect();
    let row_group = RowGroupMetaData::builder(schema_descr.clone())
        .set_num_rows(100)
        .set_total_byte_size(0)
        .set_column_metadata(chunks)
        .build()
        .unwrap();
    let file_meta = FileMetaData::new(1, 100, None, None, schema_descr, None);
    ParquetMetaData::new(file_meta, vec![row_group])
}

fn test_read_format(metadata: &Arc<RegionMetadata>) -> FlatReadFormat {
    FlatReadFormat::new(
        metadata.clone(),
        ReadColumns::new([TAG_COLUMN_ID, PAYLOAD_COLUMN_ID, TS_COLUMN_ID]),
        None,
        "test.parquet",
        false,
    )
    .unwrap()
}

#[test]
fn test_dynamic_index_null_guards() {
    let metadata = test_metadata();
    let schema = fixture_arrow_schema();
    let format = test_read_format(&metadata);

    // A non-nullable tag needs no per-file proof.
    let nonnull = admit_dynamic_filters(
        &metadata,
        &indexed_column_ids(&metadata),
        &schema,
        &[phys_in_list("tag", int64_list(&[1, 2]), false)],
    )
    .unwrap();
    assert!(!nonnull.column.nullable);
    assert!(guards_pass(
        &nonnull.column,
        &metadata,
        &format,
        &synthetic_parquet_meta(None)
    ));

    // An older file can remain nullable even when the current tag is not.
    let mut old_metadata = (*metadata).clone();
    old_metadata.column_metadatas[0].column_schema =
        ColumnSchema::new("tag", ConcreteDataType::int64_datatype(), true)
            .with_inverted_index(true);
    let old_metadata = Arc::new(old_metadata);
    let old_format = test_read_format(&old_metadata);
    assert!(!guards_pass(
        &nonnull.column,
        &old_metadata,
        &old_format,
        &synthetic_parquet_meta(None)
    ));
    assert!(!guards_pass(
        &nonnull.column,
        &old_metadata,
        &old_format,
        &synthetic_parquet_meta(Some(1))
    ));
    assert!(guards_pass(
        &nonnull.column,
        &old_metadata,
        &old_format,
        &synthetic_parquet_meta(Some(0))
    ));

    // A nullable tag with a per-file `null_count == 0` proof is accepted.
    let nullable = GuardedColumn {
        name: "tag".to_string(),
        column_id: TAG_COLUMN_ID,
        data_type: ConcreteDataType::int64_datatype(),
        nullable: true,
    };
    assert!(guards_pass(
        &nullable,
        &metadata,
        &format,
        &synthetic_parquet_meta(Some(0))
    ));
    // A nullable tag with NULLs in the file is declined.
    assert!(!guards_pass(
        &nullable,
        &metadata,
        &format,
        &synthetic_parquet_meta(Some(3))
    ));
    // Unknown statistics are not a proof: declined.
    assert!(!guards_pass(
        &nullable,
        &metadata,
        &format,
        &synthetic_parquet_meta(None)
    ));

    // The raw helper agrees with the guard.
    assert!(file_has_no_nulls(
        &format,
        &synthetic_parquet_meta(Some(0)),
        TAG_COLUMN_ID
    ));
    assert!(!file_has_no_nulls(
        &format,
        &synthetic_parquet_meta(Some(1)),
        TAG_COLUMN_ID
    ));
    assert!(!file_has_no_nulls(
        &format,
        &synthetic_parquet_meta(None),
        TAG_COLUMN_ID
    ));
    // A column this file does not store has no proof either.
    assert!(!file_has_no_nulls(
        &format,
        &synthetic_parquet_meta(Some(0)),
        99
    ));

    // One guarded column stays admitted even with two conjuncts on it.
    assert!(
        admit_dynamic_filters(
            &metadata,
            &indexed_column_ids(&metadata),
            &schema,
            &[phys_combine(
                phys_in_list("tag", int64_list(&[1]), false),
                Operator::And,
                phys_in_list("tag", int64_list(&[2]), false),
            )]
        )
        .is_some()
    );
    // A second guarded child (another column) is dropped, keeping the eligible tag.
    let admitted = admit_dynamic_filters(
        &metadata,
        &indexed_column_ids(&metadata),
        &schema,
        &[phys_combine(
            phys_in_list("tag", int64_list(&[1]), false),
            Operator::And,
            phys_eq("payload", ScalarValue::Utf8(Some("a".to_string()))),
        )],
    )
    .expect("the eligible tag is kept");
    assert_eq!("tag", admitted.column.name);
    assert_eq!(1, admitted.atoms.len());
}

// ---------------------------------------------------------------------------
// File harness
// ---------------------------------------------------------------------------

/// A written SST with everything needed to read it.
struct WrittenFile {
    handle: FileHandle,
    parquet_meta: std::sync::Arc<ParquetMetaData>,
    index_file_size: u64,
}

fn file_path(handle: &FileHandle) -> String {
    crate::sst::location::sst_file_path(FILE_DIR, handle.file_id(), PathType::Bare)
}

fn indexer_builder(
    env: &TestEnv,
    object_store: object_store::ObjectStore,
    path_factory: RegionFilePathFactory,
    metadata: std::sync::Arc<RegionMetadata>,
) -> IndexerBuilderImpl {
    let puffin_manager = env.get_puffin_manager().build(object_store, path_factory);
    IndexerBuilderImpl {
        index_build_inputs: None,
        build_type: IndexBuildType::Flush,
        metadata,
        puffin_manager,
        write_cache_enabled: false,
        intermediate_manager: env.get_intermediate_manager(),
        index_options: IndexOptions {
            inverted_index: InvertedIndexOptions {
                segment_row_count: 1,
                ..Default::default()
            },
        },
        registry: std::sync::Arc::new(IndexRegistry::new(
            Default::default(),
            Default::default(),
            Default::default(),
        )),
    }
}

/// Builds a flat-format batch of the prototype schema.
fn new_batch(start: i64, rows: &[(i64, String)]) -> RecordBatch {
    let metadata = test_metadata();
    let flat_schema = to_flat_sst_arrow_schema(&metadata, &FlatSchemaOptions::default());
    let num_rows = rows.len();
    let tags: Vec<i64> = rows.iter().map(|(tag, _)| *tag).collect();
    let payloads: Vec<String> = rows.iter().map(|(_, payload)| payload.clone()).collect();
    let timestamps: Vec<i64> = (start..start + num_rows as i64).collect();

    let codec = DensePrimaryKeyCodec::with_fields(vec![(
        TAG_COLUMN_ID,
        SortField::new(ConcreteDataType::int64_datatype()),
    )]);
    let mut pk_builder = BinaryDictionaryBuilder::<datatypes::arrow::datatypes::UInt32Type>::new();
    for tag in &tags {
        let pk = codec
            .encode(std::iter::once(datatypes::value::ValueRef::Int64(*tag)))
            .unwrap();
        pk_builder.append(&pk).unwrap();
    }

    let columns: Vec<ArrayRef> = vec![
        std::sync::Arc::new(Int64Array::from(tags)),
        std::sync::Arc::new(StringArray::from(payloads)),
        std::sync::Arc::new(TimestampMillisecondArray::from(timestamps)),
        std::sync::Arc::new(pk_builder.finish()),
        std::sync::Arc::new(UInt64Array::from_value(1, num_rows)),
        std::sync::Arc::new(UInt8Array::from_value(api::v1::OpType::Put as u8, num_rows)),
    ];
    RecordBatch::try_new(flat_schema, columns).unwrap()
}

async fn write_sst(
    env: &TestEnv,
    object_store: object_store::ObjectStore,
    metadata: std::sync::Arc<RegionMetadata>,
    batches: Vec<RecordBatch>,
    row_group_size: usize,
    with_index: bool,
) -> WrittenFile {
    let path_factory = RegionFilePathFactory::new(FILE_DIR.to_string(), PathType::Bare);
    let builder = if with_index {
        indexer_builder(
            env,
            object_store.clone(),
            path_factory.clone(),
            metadata.clone(),
        )
    } else {
        IndexerBuilderImpl {
            index_build_inputs: None,
            build_type: IndexBuildType::Flush,
            metadata: metadata.clone(),
            puffin_manager: env
                .get_puffin_manager()
                .build(object_store.clone(), path_factory.clone()),
            write_cache_enabled: false,
            intermediate_manager: env.get_intermediate_manager(),
            // No index options: this file gets no inverted index.
            index_options: IndexOptions::default(),
            registry: std::sync::Arc::new(IndexRegistry::new(
                Default::default(),
                Default::default(),
                Default::default(),
            )),
        }
    };

    let mut metrics = Metrics::new(WriteType::Flush);
    let mut writer = ParquetWriter::new_with_object_store(
        object_store.clone(),
        metadata.clone(),
        IndexConfig::default(),
        builder,
        path_factory,
        &mut metrics,
    )
    .await;
    let info = writer
        .write_all_flat(
            new_flat_source_from_record_batches(batches),
            None,
            &WriteOptions {
                row_group_size,
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .remove(0);

    if with_index {
        assert!(
            info.index_metadata.file_size > 0,
            "the indexed file must carry an index blob"
        );
    }
    let handle = FileHandle::new(
        FileMeta {
            region_id: metadata.region_id,
            file_id: info.file_id,
            time_range: info.time_range,
            level: 0,
            file_size: info.file_size,
            max_row_group_uncompressed_size: info.max_row_group_uncompressed_size,
            available_indexes: info.index_metadata.build_available_indexes(),
            indexes: info.index_metadata.build_indexes().unwrap(),
            index_file_size: info.index_metadata.file_size,
            index_version: 0,
            num_row_groups: info.num_row_groups,
            num_rows: info.num_rows as u64,
            ..Default::default()
        },
        std::sync::Arc::new(NoopFilePurger),
    );
    let path = file_path(&handle);
    let parquet_meta = MetadataLoader::new(object_store.clone(), &path, info.file_size)
        .load(&mut MetadataCacheMetrics::default())
        .await
        .unwrap();

    WrittenFile {
        handle,
        parquet_meta: std::sync::Arc::new(parquet_meta),
        index_file_size: info.index_metadata.file_size,
    }
}

fn test_cache() -> std::sync::Arc<CacheManager> {
    std::sync::Arc::new(
        CacheManager::builder()
            .index_result_cache_size(1024 * 1024)
            .index_metadata_size(1024 * 1024)
            .index_content_page_size(1024 * 1024)
            .index_content_size(1024 * 1024)
            .puffin_metadata_size(1024 * 1024)
            .build(),
    )
}

fn dynamic_applier(
    env: &TestEnv,
    object_store: object_store::ObjectStore,
    metadata: std::sync::Arc<RegionMetadata>,
    predicate: Predicate,
    cache: &std::sync::Arc<CacheManager>,
) -> std::sync::Arc<DynamicInvertedIndexApplier> {
    std::sync::Arc::new(DynamicInvertedIndexApplier::new(
        DynamicInvertedIndexConfig {
            table_dir: FILE_DIR.to_string(),
            path_type: PathType::Bare,
            store: object_store,
            puffin_manager_factory: env.get_puffin_manager(),
            file_cache: None,
            download_on_miss: false,
            inverted_index_cache: cache.inverted_index_cache().cloned(),
            puffin_metadata_cache: cache.puffin_metadata_cache().cloned(),
            indexed_column_ids: metadata.inverted_indexed_column_ids(std::iter::empty()),
            output_schema: metadata.schema.arrow_schema().clone(),
            metadata,
            predicate,
        },
    ))
}

/// Applies the dynamic index to one written file.
async fn apply_to_file(
    applier: &DynamicInvertedIndexApplier,
    format: &FlatReadFormat,
    file: &WrittenFile,
) -> Option<index::inverted_index::search::index_apply::ApplyOutput> {
    applier
        .apply(
            format,
            &file.parquet_meta,
            file.handle.index_id(),
            Some(file.index_file_size),
            None,
        )
        .await
}

/// Number of rows an inverted-index apply output selects.
///
/// `ApplyOutput::total_row_count` is the row count of the whole index, so the selection is
/// reconstructed exactly like the reader does.
fn matched_rows(
    file: &WrittenFile,
    output: index::inverted_index::search::index_apply::ApplyOutput,
) -> usize {
    let row_group_size = file.parquet_meta.row_group(0).num_rows() as usize;
    let num_row_groups = file.parquet_meta.num_row_groups();
    let total_row_count = file.parquet_meta.file_metadata().num_rows() as usize;
    RowGroupSelection::from_inverted_index_apply_output(
        row_group_size,
        num_row_groups,
        total_row_count,
        output,
    )
    .expect("the index row count matches the file")
    .row_count()
}

/// What one read returned for one file.
struct ReadResult {
    rows: Vec<(i64, i64)>,
    filter_metrics: crate::sst::parquet::reader::ReaderFilterMetrics,
}

/// Reads one file and collects `(ts, tag)` pairs plus the reader counters.
async fn read_file(
    object_store: object_store::ObjectStore,
    metadata: std::sync::Arc<RegionMetadata>,
    file: &WrittenFile,
    cache: &std::sync::Arc<CacheManager>,
    predicate: Option<Predicate>,
    dynamic: Option<std::sync::Arc<DynamicInvertedIndexApplier>>,
) -> ReadResult {
    let builder = ParquetReaderBuilder::new(
        FILE_DIR.to_string(),
        PathType::Bare,
        file.handle.clone(),
        object_store,
    )
    .predicate(predicate)
    .expected_metadata(Some(metadata))
    .enable_predicate_prefilter(false)
    .cache(CacheStrategy::EnableAll(cache.clone()))
    .dynamic_inverted_index_applier(dynamic);

    let mut metrics = ReaderMetrics::default();
    // The reader only fills the applier metrics when they are already present.
    metrics.filter_metrics.dynamic_inverted_index_apply_metrics = Some(Default::default());
    let mut rows = Vec::new();
    if let Some((context, selection)) = builder.build_reader_input(&mut metrics).await.unwrap() {
        let mut reader = ParquetReader::new(std::sync::Arc::new(context), selection)
            .await
            .unwrap();
        while let Some(batch) = reader.next_record_batch().await.unwrap() {
            let ts = batch.column_by_name("ts").unwrap();
            let ts = ts
                .as_any()
                .downcast_ref::<datatypes::arrow::array::TimestampMillisecondArray>()
                .unwrap();
            let tag = batch.column_by_name("tag").unwrap();
            let tag = tag.as_any().downcast_ref::<Int64Array>().unwrap();
            for index in 0..batch.num_rows() {
                rows.push((ts.value(index), tag.value(index)));
            }
        }
    }

    ReadResult {
        rows,
        filter_metrics: metrics.filter_metrics,
    }
}

// ---------------------------------------------------------------------------
// Live handle and fail-open tests
// ---------------------------------------------------------------------------

async fn single_file_env() -> (TestEnv, object_store::ObjectStore, WrittenFile) {
    let mut env = TestEnv::new().await;
    let object_store = env.init_object_store_manager();
    let rows: Vec<(i64, String)> = (0..100).map(|i| (i % 10, format!("p{i}"))).collect();
    let file = write_sst(
        &env,
        object_store.clone(),
        test_metadata(),
        vec![new_batch(0, &rows)],
        100,
        true,
    )
    .await;
    (env, object_store, file)
}

#[tokio::test]
async fn test_dynamic_index_projected_column_binding_declines() {
    let mut env = TestEnv::new().await;
    let object_store = env.init_object_store_manager();
    let metadata = Arc::new(sst_region_metadata());
    let first = new_record_batch_with_custom_sequence(&["z", "x"], 0, 1, 1);
    let second = new_record_batch_with_custom_sequence(&["x", "z"], 1, 2, 1);
    let file = write_sst(
        &env,
        object_store.clone(),
        metadata.clone(),
        vec![first.clone(), second.clone()],
        2,
        true,
    )
    .await;
    let cache = test_cache();
    let predicate = Predicate::new(vec![]);
    // Display name says tag_0, but index 1 actually refers to tag_1.
    let mismatched: Arc<dyn PhysicalExpr> = Arc::new(PhysicalColumn::new("tag_0", 1));
    let expr: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
        mismatched.clone(),
        Operator::Eq,
        lit("x"),
    ));
    let handle = Arc::new(DynamicFilterPhysicalExpr::new(vec![mismatched], expr));
    predicate.add_dyn_filters(vec![handle.clone()]);
    let projected_schema = Arc::new(ArrowSchema::new(vec![
        Field::new("tag_0", ArrowDataType::Utf8, true),
        Field::new("tag_1", ArrowDataType::Utf8, true),
    ]));
    let applier = Arc::new(DynamicInvertedIndexApplier::new(
        DynamicInvertedIndexConfig {
            table_dir: FILE_DIR.to_string(),
            path_type: PathType::Bare,
            store: object_store.clone(),
            puffin_manager_factory: env.get_puffin_manager(),
            file_cache: None,
            download_on_miss: false,
            inverted_index_cache: cache.inverted_index_cache().cloned(),
            puffin_metadata_cache: cache.puffin_metadata_cache().cloned(),
            indexed_column_ids: indexed_column_ids(&metadata),
            metadata: metadata.clone(),
            output_schema: projected_schema.clone(),
            predicate: predicate.clone(),
        },
    ));
    let format = FlatReadFormat::new(
        metadata.clone(),
        ReadColumns::new(metadata.column_metadatas.iter().map(|c| c.column_id)),
        None,
        "test",
        false,
    )
    .unwrap();
    assert!(
        applier
            .apply(
                &format,
                &file.parquet_meta,
                file.handle.index_id(),
                Some(file.index_file_size),
                None
            )
            .await
            .is_none()
    );
    assert_eq!(1, applier.stats().declined_files);
    assert_eq!(0, applier.stats().translations);

    // Physical evaluation retains the row whose second tag is x, despite its
    // first tag being z; a name-based index lookup would lose precisely this row.
    let batch = RecordBatch::try_new(
        projected_schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["z", "x"])),
            Arc::new(StringArray::from(vec!["x", "z"])),
        ],
    )
    .unwrap();
    let mask = handle
        .evaluate(&batch)
        .unwrap()
        .into_array(batch.num_rows())
        .unwrap();
    let selected = datatypes::arrow::compute::filter_record_batch(
        &batch,
        mask.as_any()
            .downcast_ref::<datatypes::arrow::array::BooleanArray>()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        "z",
        selected
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0)
    );
    assert_eq!(
        "x",
        selected
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0)
    );
    assert_eq!(1, selected.num_rows());

    // Declared columns that bind correctly do not excuse an invalid column in
    // the publication, and out-of-bounds projected indexes decline as well.
    let valid: Arc<dyn PhysicalExpr> = Arc::new(PhysicalColumn::new("tag_0", 0));
    let wrong: Arc<dyn PhysicalExpr> = Arc::new(PhysicalColumn::new("tag_0", 1));
    let wrong_expr: Arc<dyn PhysicalExpr> =
        Arc::new(PhysicalBinaryExpr::new(wrong, Operator::Eq, lit("x")));
    let wrong_publication = DynamicFilterPhysicalExpr::new(vec![valid], wrong_expr.clone());
    assert!(approved_dynamic_column(&wrong_publication, &wrong_expr, &projected_schema).is_none());
    let out_of_bounds: Arc<dyn PhysicalExpr> = Arc::new(PhysicalColumn::new("tag_0", 2));
    let out_expr: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
        out_of_bounds.clone(),
        Operator::Eq,
        lit("x"),
    ));
    let out_handle = DynamicFilterPhysicalExpr::new(vec![out_of_bounds], out_expr.clone());
    assert!(approved_dynamic_column(&out_handle, &out_expr, &projected_schema).is_none());

    // Exercise the actual reader as well, isolating the inverted-index path.
    let builder = ParquetReaderBuilder::new(
        FILE_DIR.to_string(),
        PathType::Bare,
        file.handle.clone(),
        object_store,
    )
    .expected_metadata(Some(metadata))
    .dynamic_inverted_index_applier(Some(applier))
    .enable_predicate_prefilter(false);
    let mut metrics = ReaderMetrics::default();
    let (context, selection) = builder
        .build_reader_input(&mut metrics)
        .await
        .unwrap()
        .unwrap();
    let mut reader = ParquetReader::new(Arc::new(context), selection)
        .await
        .unwrap();
    let mut kept = 0;
    while let Some(batch) = reader.next_record_batch().await.unwrap() {
        kept += batch.num_rows();
    }
    assert_eq!(2, kept);
    assert_eq!(0, metrics.filter_metrics.rows_dynamic_inverted_filtered);
}

#[tokio::test]
async fn test_dynamic_index_live_handle() {
    let (env, object_store, file) = single_file_env().await;
    let metadata = test_metadata();
    let cache = test_cache();
    let format = test_read_format(&metadata);

    // The scan's static predicate is empty; the dynamic filter is added later.
    let predicate = Predicate::new(vec![]);
    let applier = dynamic_applier(
        &env,
        object_store.clone(),
        metadata.clone(),
        predicate.clone(),
        &cache,
    );

    // Nothing published yet: keep every row.
    assert!(
        applier
            .apply(
                &format,
                &file.parquet_meta,
                file.handle.index_id(),
                Some(file.index_file_size),
                None
            )
            .await
            .is_none()
    );
    assert_eq!(0, applier.stats().translations);
    assert_eq!(0, applier.stats().applied_files);

    // With no live filters, wiring the applier leaves the static rows unchanged
    // and does not translate or read an index.
    let baseline = read_file(
        object_store.clone(),
        metadata.clone(),
        &file,
        &cache,
        None,
        None,
    )
    .await;
    let empty = read_file(
        object_store.clone(),
        metadata.clone(),
        &file,
        &cache,
        Some(predicate.clone()),
        Some(applier.clone()),
    )
    .await;
    assert_eq!(baseline.rows, empty.rows);
    assert_eq!(0, applier.stats().translations);
    assert!(
        empty
            .filter_metrics
            .dynamic_inverted_index_apply_metrics
            .as_ref()
            .unwrap()
            .is_empty()
    );

    // A filter added after construction is visible at the next file read.
    let handle = dyn_handle(phys_in_list("tag", int64_list(&[1, 2]), false));
    predicate.add_dyn_filters(vec![handle.clone()]);
    let output = applier
        .apply(
            &format,
            &file.parquet_meta,
            file.handle.index_id(),
            Some(file.index_file_size),
            None,
        )
        .await
        .unwrap_or_else(|| panic!("the dynamic index prunes the file: {:?}", applier.stats()));
    assert_eq!(20, matched_rows(&file, output));
    assert_eq!(1, applier.stats().translations);
    assert_eq!(1, applier.stats().applied_files);

    // Same generation: the translation is reused.
    let generation = applier.generation_for_test();
    let before = applier.stats().translations;
    let output = applier
        .apply(
            &format,
            &file.parquet_meta,
            file.handle.index_id(),
            Some(file.index_file_size),
            None,
        )
        .await
        .expect("same generation still prunes");
    assert_eq!(20, matched_rows(&file, output));
    assert_eq!(before, applier.stats().translations);
    assert_eq!(generation, applier.generation_for_test());

    // A generation change retranslates and prunes with the new expression.
    handle
        .update(phys_in_list("tag", int64_list(&[3]), false))
        .unwrap();
    let output = applier
        .apply(
            &format,
            &file.parquet_meta,
            file.handle.index_id(),
            Some(file.index_file_size),
            None,
        )
        .await
        .expect("the new generation prunes");
    assert_eq!(10, matched_rows(&file, output));
    assert_eq!(before + 1, applier.stats().translations);

    // Appending a new same-generation handle changes the ArcSwap vector identity.
    // The new conjunct must be included rather than reusing the old plan.
    predicate.add_dyn_filters(vec![dyn_handle(phys_in_list(
        "tag",
        int64_list(&[4]),
        false,
    ))]);
    let output = applier
        .apply(
            &format,
            &file.parquet_meta,
            file.handle.index_id(),
            Some(file.index_file_size),
            None,
        )
        .await
        .expect("appended handle is translated");
    assert_eq!(0, matched_rows(&file, output));
    assert_eq!(before + 2, applier.stats().translations);
}

#[tokio::test]
async fn test_dynamic_index_partitioned_case_prunes() {
    let (env, object_store, file) = single_file_env().await;
    let metadata = test_metadata();
    let cache = test_cache();
    let format = test_read_format(&metadata);
    let predicate = Predicate::new(vec![]);
    let case = case_filter(
        Some(phys_col("tag")),
        vec![
            (
                lit(ScalarValue::Int64(Some(0))),
                phys_combine(
                    phys_cmp("tag", Operator::GtEq, ScalarValue::Int64(Some(0))),
                    Operator::And,
                    phys_in_list("tag", int64_list(&[1, 2]), false),
                ),
            ),
            (
                lit(ScalarValue::Int64(Some(1))),
                phys_eq("tag", ScalarValue::Int64(Some(3))),
            ),
        ],
        Some(bool_lit(false)),
    );
    predicate.add_dyn_filters(vec![dyn_handle(case)]);
    let applier = dynamic_applier(&env, object_store, metadata, predicate, &cache);
    let output = apply_to_file(&applier, &format, &file)
        .await
        .expect("the CASE union prunes the file");
    assert_eq!(30, matched_rows(&file, output));
    assert_eq!(1, applier.stats().translations);
}

/// A TopK filter on the time index publishes next to a join's membership. It cannot change
/// the translation, so its updates must not rebuild it, while the handle identity checks
/// still apply.
#[tokio::test]
async fn test_dynamic_index_ignores_unindexed_time_index_handle() {
    let (env, object_store, file) = single_file_env().await;
    let metadata = test_metadata();
    let cache = test_cache();
    let format = test_read_format(&metadata);

    // `... FROM dim JOIN fact ON dim.tag = fact.tag ORDER BY fact.ts LIMIT n` publishes
    // both the join's membership on the indexed tag and TopK's filter on the time index,
    // which is not inverted indexed.
    let predicate = Predicate::new(vec![]);
    let membership = dyn_handle(phys_in_list("tag", int64_list(&[1, 2]), false));
    let topk = dyn_handle_on(
        vec![phys_col("ts")],
        phys_cmp(
            "ts",
            Operator::GtEq,
            ScalarValue::TimestampMillisecond(Some(5), None),
        ),
    );
    predicate.add_dyn_filters(vec![membership, Arc::clone(&topk)]);
    let applier = dynamic_applier(
        &env,
        object_store.clone(),
        metadata.clone(),
        predicate.clone(),
        &cache,
    );

    let output = apply_to_file(&applier, &format, &file)
        .await
        .expect("the membership prunes the file");
    assert_eq!(20, matched_rows(&file, output));
    assert_eq!(1, applier.stats().translations);
    assert_eq!(1, applier.stats().builds);

    // TopK republishes on every batch. The tracked publication is unchanged, so the
    // translation is reused instead of being rebuilt or declined.
    topk.update(phys_cmp(
        "ts",
        Operator::GtEq,
        ScalarValue::TimestampMillisecond(Some(9), None),
    ))
    .unwrap();
    let output = apply_to_file(&applier, &format, &file)
        .await
        .expect("a time-index publication is ignored");
    assert_eq!(20, matched_rows(&file, output));
    assert_eq!(1, applier.stats().translations);
    assert_eq!(1, applier.stats().builds);
    assert_eq!(0, applier.stats().declined_files);
    assert_eq!(1, applier.generation_for_test().len());

    // A new handle on the indexed tag changes the identity of the published vector, so
    // the cached translation is not reused and the appended conjunct is translated.
    predicate.add_dyn_filters(vec![dyn_handle(phys_in_list(
        "tag",
        int64_list(&[1]),
        false,
    ))]);
    let output = apply_to_file(&applier, &format, &file)
        .await
        .expect("the appended handle is translated");
    assert_eq!(10, matched_rows(&file, output));
    assert_eq!(2, applier.stats().translations);
    assert_eq!(2, applier.stats().builds);
    assert_eq!(0, applier.stats().declined_files);

    // The time index stays untracked after the append.
    topk.update(phys_cmp(
        "ts",
        Operator::GtEq,
        ScalarValue::TimestampMillisecond(Some(11), None),
    ))
    .unwrap();
    let output = apply_to_file(&applier, &format, &file)
        .await
        .expect("a time-index publication is still ignored");
    assert_eq!(10, matched_rows(&file, output));
    assert_eq!(2, applier.stats().translations);
    assert_eq!(2, applier.stats().builds);
    assert_eq!(4, applier.stats().applied_files);

    // Only an unindexed handle: the dynamic index declines without building anything.
    let only_topk = Predicate::new(vec![]);
    only_topk.add_dyn_filters(vec![topk]);
    let topk_applier = dynamic_applier(&env, object_store, metadata, only_topk, &cache);
    assert!(apply_to_file(&topk_applier, &format, &file).await.is_none());
    assert_eq!(0, topk_applier.stats().builds);
    assert_eq!(0, topk_applier.stats().translations);
    assert_eq!(1, topk_applier.stats().declined_files);
}

#[tokio::test]
async fn test_dynamic_index_single_flight_and_build_failure() {
    let (env, object_store, file) = single_file_env().await;
    let metadata = test_metadata();
    let cache = test_cache();
    let format = test_read_format(&metadata);
    let predicate = Predicate::new(vec![]);
    let handle = dyn_handle(phys_in_list("tag", int64_list(&[1, 2]), false));
    predicate.add_dyn_filters(vec![handle.clone()]);
    let applier = dynamic_applier(
        &env,
        object_store.clone(),
        metadata.clone(),
        predicate.clone(),
        &cache,
    );
    let run_concurrent = |applier: Arc<DynamicInvertedIndexApplier>| {
        let format = &format;
        let file = &file;
        async move {
            futures::future::join_all((0..16).map(|_| async {
                applier
                    .apply(
                        format,
                        &file.parquet_meta,
                        file.handle.index_id(),
                        Some(file.index_file_size),
                        None,
                    )
                    .await
            }))
            .await
        }
    };
    let results = run_concurrent(applier.clone()).await;
    assert!(
        results
            .into_iter()
            .all(|result| matched_rows(&file, result.unwrap()) == 20)
    );
    assert_eq!(applier.stats().builds, 1);
    assert_eq!(applier.stats().translations, 1);

    // Updating a handle and appending another handle each produces one build,
    // despite the concurrent readers observing the same publication.
    handle
        .update(phys_in_list("tag", int64_list(&[1]), false))
        .unwrap();
    let results = run_concurrent(applier.clone()).await;
    assert!(
        results
            .into_iter()
            .all(|result| matched_rows(&file, result.unwrap()) == 10)
    );
    assert_eq!(applier.stats().builds, 2);
    predicate.add_dyn_filters(vec![dyn_handle(phys_in_list(
        "tag",
        int64_list(&[1]),
        false,
    ))]);
    let results = run_concurrent(applier.clone()).await;
    assert!(
        results
            .into_iter()
            .all(|result| matched_rows(&file, result.unwrap()) == 10)
    );
    assert_eq!(applier.stats().builds, 3);

    // A failed build is shared and keeps the static selection unchanged. A new
    // generation retries once instead of poisoning the whole execution.
    handle
        .update(phys_in_list("tag", int64_list(&[1, 2]), false))
        .unwrap();
    applier
        .counters
        .fail_next_build
        .store(true, Ordering::Relaxed);
    let baseline = read_file(
        object_store.clone(),
        metadata.clone(),
        &file,
        &cache,
        None,
        None,
    )
    .await;
    let failed = read_file(
        object_store.clone(),
        metadata.clone(),
        &file,
        &cache,
        None,
        Some(applier.clone()),
    )
    .await;
    assert_eq!(baseline.rows, failed.rows);
    let results = run_concurrent(applier.clone()).await;
    assert!(results.into_iter().all(|result| result.is_none()));
    assert_eq!(applier.stats().builds, 4);
    assert_eq!(applier.stats().failed_files, 17);
    handle
        .update(phys_in_list("tag", int64_list(&[1]), false))
        .unwrap();
    let results = run_concurrent(applier.clone()).await;
    assert!(
        results
            .into_iter()
            .all(|result| matched_rows(&file, result.unwrap()) == 10)
    );
    assert_eq!(applier.stats().builds, 5);

    // Clearing and publishing a new handle changes the filter vector identity, so the
    // same applier translates the new publication on its next file.
    predicate.clear_dyn_filters();
    predicate.add_dyn_filters(vec![dyn_handle(phys_in_list(
        "tag",
        int64_list(&[2]),
        false,
    ))]);
    let results = run_concurrent(applier.clone()).await;
    assert!(
        results
            .into_iter()
            .all(|result| matched_rows(&file, result.unwrap()) == 10)
    );
    assert_eq!(applier.stats().builds, 6);
    assert_eq!(applier.stats().translations, 5);
}

#[tokio::test]
async fn test_dynamic_index_fail_open() {
    let mut env = TestEnv::new().await;
    let object_store = env.init_object_store_manager();
    let metadata = test_metadata();
    let rows: Vec<(i64, String)> = (0..100).map(|i| (i % 10, format!("p{i}"))).collect();
    let batch = new_batch(0, &rows);
    let indexed_file = write_sst(
        &env,
        object_store.clone(),
        metadata.clone(),
        vec![batch.clone()],
        100,
        true,
    )
    .await;
    let unindexed_file = write_sst(
        &env,
        object_store.clone(),
        unindexed_metadata(),
        vec![batch],
        100,
        false,
    )
    .await;
    assert!(!unindexed_file.handle.meta_ref().inverted_index_available());

    let cache = test_cache();
    let predicate = Predicate::new(vec![]);
    predicate.add_dyn_filters(vec![dyn_handle(phys_in_list(
        "tag",
        int64_list(&[1, 2]),
        false,
    ))]);
    let applier = dynamic_applier(
        &env,
        object_store.clone(),
        metadata.clone(),
        predicate,
        &cache,
    );
    let format = test_read_format(&metadata);

    // Unknown index in this file: keep every row, never panic.
    let unindexed_format = test_read_format(&unindexed_metadata());
    assert!(
        applier
            .apply(
                &unindexed_format,
                &unindexed_file.parquet_meta,
                unindexed_file.handle.index_id(),
                Some(unindexed_file.index_file_size),
                None,
            )
            .await
            .is_none()
    );

    // The indexed file still prunes.
    assert!(
        applier
            .apply(
                &format,
                &indexed_file.parquet_meta,
                indexed_file.handle.index_id(),
                Some(indexed_file.index_file_size),
                None,
            )
            .await
            .is_some()
    );

    // A renamed column in the file is declined.
    let mut renamed = (*metadata).clone();
    renamed.column_metadatas[0].column_schema = ColumnSchema::new(
        "tag_old".to_string(),
        ConcreteDataType::int64_datatype(),
        false,
    )
    .with_inverted_index(true);
    let renamed_metadata = std::sync::Arc::new(renamed);
    assert!(
        applier
            .apply(
                &test_read_format(&renamed_metadata),
                &indexed_file.parquet_meta,
                indexed_file.handle.index_id(),
                Some(indexed_file.index_file_size),
                None,
            )
            .await
            .is_none()
    );

    // Type drift between the latest metadata and the file is declined.
    let mut drifted = (*metadata).clone();
    drifted.column_metadatas[0].column_schema =
        ColumnSchema::new("tag".to_string(), ConcreteDataType::int32_datatype(), false)
            .with_inverted_index(true);
    let drifted_metadata = std::sync::Arc::new(drifted);
    assert!(
        applier
            .apply(
                &test_read_format(&drifted_metadata),
                &indexed_file.parquet_meta,
                indexed_file.handle.index_id(),
                Some(indexed_file.index_file_size),
                None,
            )
            .await
            .is_none()
    );
}
