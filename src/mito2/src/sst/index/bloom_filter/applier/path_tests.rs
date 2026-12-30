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

use std::ops::Range;
use std::slice;
use std::sync::Arc;

use common_function::scalars::json::json_get::JsonGetWithType;
use datafusion_expr::expr::ScalarFunction;
use datafusion_expr::{Expr, col, lit};
use datatypes::arrow::array::{Array, ArrayRef, StringArray, StructArray};
use datatypes::arrow::datatypes::{Field, Schema};
use datatypes::extension::json::{JSON2_REMAINDER_FIELD_NAME, Json2ExtensionType};
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::SkippingIndexOptions;
use datatypes::types::json_type::JsonNativeType;
use futures::io::Cursor;
use index::json_path::{Builder, Edge};
use index::target::IndexTarget;
use object_store::ObjectStore;
use parquet::schema::parser::parse_message_type;
use parquet::schema::types::SchemaDescriptor;
use parquet::variant::json_to_variant;
use puffin::puffin_manager::{PuffinManager, PuffinWriter};
use store_api::metadata::RegionMetadata;
use store_api::region_request::PathType;
use store_api::storage::FileId;

use super::path::{combine_groups, narrow_groups, valid_hits};
use super::*;
use crate::access_layer::RegionFilePathFactory;
use crate::sst::file::{RegionFileId, RegionIndexId};
use crate::sst::index::bloom_filter::INDEX_BLOB_TYPE;
use crate::sst::index::bloom_filter::creator::tests::{mock_object_store, mock_region_metadata};
use crate::sst::index::json_path::{PathCondition, blob_key, required_paths};
use crate::sst::index::puffin_manager::PuffinManagerFactory;

const ROWS: usize = 8;
const PATH_SET_COLUMN: u32 = 3;
const TABLE_DIR: &str = "path_index_test";

fn range_vec(range: Range<usize>) -> Vec<Range<usize>> {
    vec![range]
}

fn path_metadata() -> Arc<RegionMetadata> {
    let mut metadata = (*mock_region_metadata()).clone();
    let column = &mut metadata.column_metadatas[2].column_schema;
    column.data_type = ConcreteDataType::json2(JsonNativeType::object());
    column.unset_skipping_options().unwrap();
    column
        .set_path_index_options(&SkippingIndexOptions::new(2, 0.01, Default::default()).unwrap())
        .unwrap();
    Arc::new(metadata)
}

fn json2_schema() -> Schema {
    let values: ArrayRef = Arc::new(StringArray::from(vec![Some("{}")]));
    let variant = json_to_variant(&values).unwrap();
    let root = StructArray::new(
        vec![Arc::new(variant.field(JSON2_REMAINDER_FIELD_NAME))].into(),
        vec![Arc::new(variant.into_inner())],
        None,
    );
    let field = Field::new("field_u64", root.data_type().clone(), true)
        .with_extension_type(Json2ExtensionType::default());
    Schema::new(vec![field])
}

fn parquet_schema(extra: &str) -> SchemaDescriptor {
    let message = format!(
        "message schema {{ optional group field_u64 {{ optional group {JSON2_REMAINDER_FIELD_NAME} (VARIANT) {{ required binary metadata; required binary value; }} {extra} }} }}"
    );
    SchemaDescriptor::new(Arc::new(parse_message_type(&message).unwrap()))
}

fn json_path(name: &str) -> Expr {
    Expr::ScalarFunction(ScalarFunction::new_udf(
        JsonGetWithType::udf(),
        vec![col("field_u64"), lit(name)],
    ))
    .is_not_null()
}

/// The paths the indexed rows of [`PATH_SET_COLUMN`] hold, per row.
fn test_paths() -> Vec<(usize, Vec<Edge<'static>>)> {
    let a = || vec![Edge::Field("a")];
    let b = || vec![Edge::Field("b")];
    vec![
        (0, a()),
        (2, b()),
        (4, a()),
        (4, b()),
        (
            4,
            vec![Edge::Field("items"), Edge::ArrayElement, Edge::Field("x")],
        ),
        (6, vec![Edge::Field("c")]),
    ]
}

/// Builds a path index blob of `total_rows` one-row segments holding `paths`.
fn path_blob(column_id: u32, total_rows: usize, paths: &[(usize, Vec<Edge<'static>>)]) -> Vec<u8> {
    let mut builder = Builder::new(column_id, 1, 1024 * 1024).unwrap();
    for row in 0..total_rows {
        for (_, path) in paths.iter().filter(|(at, _)| *at == row) {
            let mut parent = 0;
            for edge in path {
                let edge = match edge {
                    Edge::Field(name) => Edge::Field(name),
                    Edge::ArrayElement => Edge::ArrayElement,
                };
                parent = builder.child(parent, edge).unwrap();
            }
        }
        assert!(builder.finish_row());
    }
    builder.finish().unwrap()
}

fn new_index_id(metadata: &RegionMetadata) -> RegionIndexId {
    RegionIndexId::new(RegionFileId::new(metadata.region_id, FileId::random()), 0)
}

async fn write_blobs(
    factory: &PuffinManagerFactory,
    object_store: &ObjectStore,
    index_id: RegionIndexId,
    blobs: Vec<(String, Vec<u8>)>,
) {
    let manager = factory.build(
        object_store.clone(),
        RegionFilePathFactory::new(TABLE_DIR.to_string(), PathType::Bare),
    );
    let mut writer = manager.writer(&index_id).await.unwrap();
    for (name, blob) in blobs {
        writer
            .put_blob(
                &name,
                Cursor::new(blob),
                Default::default(),
                Default::default(),
            )
            .await
            .unwrap();
    }
    writer.finish().await.unwrap();
}

fn new_applier(
    object_store: &ObjectStore,
    metadata: &RegionMetadata,
    condition: PathCondition,
    factory: &PuffinManagerFactory,
) -> BloomFilterIndexApplier {
    BloomFilterIndexApplierBuilder::new(
        TABLE_DIR.to_string(),
        PathType::Bare,
        object_store.clone(),
        metadata,
        factory.clone(),
    )
    .with_path_condition(Some(condition))
    .build(&[])
    .unwrap()
    .unwrap()
}

#[tokio::test]
async fn test_path_index_applies_boolean_conditions_and_fail_open() {
    let (_dir, factory) = PuffinManagerFactory::new_for_test_async("path_index_apply_").await;
    let object_store = mock_object_store();
    let metadata = path_metadata();
    let index_id = new_index_id(&metadata);
    write_blobs(
        &factory,
        &object_store,
        index_id,
        vec![(
            blob_key(PATH_SET_COLUMN),
            path_blob(PATH_SET_COLUMN, ROWS, &test_paths()),
        )],
    )
    .await;

    let file_schema = json2_schema();
    let schema = parquet_schema("");
    let schema_materialized_b = parquet_schema("optional int64 b;");
    // A configured Bloom cache must neither serve nor corrupt path lookups.
    let bloom_cache = Arc::new(
        crate::cache::index::bloom_filter_index::BloomFilterIndexCache::new(
            1024 * 1024,
            1024 * 1024,
            1024,
        ),
    );
    let (a, b) = (json_path("$.a"), json_path("$.b"));
    let two_groups = || vec![(4, true), (4, true)];
    for (expr, schema, columns, groups, expected) in [
        (
            a.clone(),
            &schema,
            vec![PATH_SET_COLUMN],
            two_groups(),
            vec![(0, range_vec(0..1)), (1, range_vec(0..1))],
        ),
        (
            json_path("$.missing"),
            &schema,
            vec![PATH_SET_COLUMN],
            two_groups(),
            vec![(0, vec![]), (1, vec![])],
        ),
        (
            json_path("$.items[0].x"),
            &schema,
            vec![PATH_SET_COLUMN],
            two_groups(),
            vec![(0, vec![]), (1, range_vec(0..1))],
        ),
        (
            a.clone().and(b.clone()),
            &schema,
            vec![PATH_SET_COLUMN],
            two_groups(),
            vec![(0, vec![]), (1, range_vec(0..1))],
        ),
        (
            a.clone().or(b.clone()),
            &schema,
            vec![PATH_SET_COLUMN],
            two_groups(),
            vec![(0, vec![0..1, 2..3]), (1, range_vec(0..1))],
        ),
        // `b` lives in a materialized field here, so only the `$.a` leaf prunes.
        (
            a.clone().or(b.clone()),
            &schema_materialized_b,
            vec![PATH_SET_COLUMN],
            two_groups(),
            vec![(0, range_vec(0..4)), (1, range_vec(0..4))],
        ),
        (
            a.clone().and(b.clone()),
            &schema_materialized_b,
            vec![PATH_SET_COLUMN],
            two_groups(),
            vec![(0, range_vec(0..1)), (1, range_vec(0..1))],
        ),
        // Unsearched row groups stay out of the output.
        (
            json_path("$.c"),
            &schema,
            vec![PATH_SET_COLUMN],
            vec![(2, true), (2, false), (2, true), (2, true)],
            vec![(0, vec![]), (2, vec![]), (3, range_vec(0..1))],
        ),
        (
            a.clone(),
            &schema,
            vec![PATH_SET_COLUMN],
            vec![(2, true), (2, false), (2, true), (2, true)],
            vec![(0, range_vec(0..1)), (2, range_vec(0..1)), (3, vec![])],
        ),
        // A column without the path index keeps every row.
        (
            a.clone(),
            &schema,
            vec![],
            two_groups(),
            vec![(0, range_vec(0..4)), (1, range_vec(0..4))],
        ),
    ] {
        let condition = required_paths(&[expr], &metadata).unwrap();
        let applier = BloomFilterIndexApplierBuilder::new(
            TABLE_DIR.to_string(),
            PathType::Bare,
            object_store.clone(),
            &metadata,
            factory.clone(),
        )
        .with_bloom_filter_index_cache(Some(bloom_cache.clone()))
        .with_path_condition(Some(condition))
        .build(&[])
        .unwrap()
        .unwrap();
        assert!(applier.compatible_predicate_for_sst(&metadata).is_none());
        if columns == [PATH_SET_COLUMN] && schema.num_columns() == 2 {
            let mut metrics = BloomFilterIndexApplyMetrics::default();
            applier
                .apply_paths(
                    index_id,
                    None,
                    &metadata,
                    schema,
                    &file_schema,
                    &columns,
                    groups.clone().into_iter(),
                    None,
                    Some(&mut metrics),
                )
                .await
                .unwrap();
            assert!(metrics.blob_read_bytes > 0);
            assert_eq!(metrics.read_metrics.total_ranges, 1);
        }
        for _ in 0..2 {
            assert_eq!(
                applier
                    .apply_paths(
                        index_id,
                        None,
                        &metadata,
                        schema,
                        &file_schema,
                        &columns,
                        groups.clone().into_iter(),
                        None,
                        None
                    )
                    .await
                    .unwrap(),
                expected
            );
        }
    }

    let no_opt_in = {
        let mut metadata = (*metadata).clone();
        let column = &mut metadata.column_metadatas[2].column_schema;
        let mut options = column.metadata().clone();
        options.remove(datatypes::schema::PATH_INDEX_KEY);
        *column = column.clone().with_metadata(options);
        metadata
    };
    let condition = required_paths(&[a], &no_opt_in).unwrap();
    let applier = BloomFilterIndexApplierBuilder::new(
        TABLE_DIR.to_string(),
        PathType::Bare,
        object_store,
        &no_opt_in,
        factory,
    )
    .with_path_condition(Some(condition))
    .build(&[])
    .unwrap()
    .unwrap();
    assert_eq!(
        applier
            .apply_paths(
                index_id,
                None,
                &no_opt_in,
                &schema,
                &file_schema,
                &[PATH_SET_COLUMN],
                [(ROWS, true)].into_iter(),
                None,
                None
            )
            .await
            .unwrap(),
        vec![(0, range_vec(0..ROWS))]
    );
}

#[tokio::test]
async fn path_directory_cache_is_scoped_and_skips_blob_reads() {
    use crate::cache::index::result_cache::IndexResultCache;

    let (_dir, factory) = PuffinManagerFactory::new_for_test_async("path_cache_").await;
    let store = mock_object_store();
    let other = mock_object_store();
    let metadata = path_metadata();
    let id = new_index_id(&metadata);
    let rebuilt = RegionIndexId::new(id.file_id, 1);
    for (backend, version, row) in [(&store, id, 0), (&store, rebuilt, 1), (&other, id, 2)] {
        write_blobs(
            &factory,
            backend,
            version,
            vec![(
                blob_key(PATH_SET_COLUMN),
                path_blob(PATH_SET_COLUMN, ROWS, &[(row, vec![Edge::Field("a")])]),
            )],
        )
        .await;
    }
    let cache = IndexResultCache::new(1024 * 1024);
    let tiny = IndexResultCache::new(1);
    let schema = parquet_schema("");
    let arrow = json2_schema();
    for (backend, version, rows, expected, hit, cache) in [
        (&store, id, ROWS, 0..1, false, &tiny),
        (&store, id, ROWS, 0..1, false, &tiny),
        (&store, id, ROWS, 0..1, false, &cache),
        (&store, id, ROWS, 0..1, true, &cache),
        (&store, rebuilt, ROWS, 1..2, false, &cache),
        (&other, id, ROWS, 2..3, false, &cache),
        (&store, id, ROWS + 1, 0..ROWS + 1, false, &cache),
        (&store, id, ROWS, 0..1, true, &cache),
    ] {
        let condition = required_paths(&[json_path("$.a")], &metadata).unwrap();
        let applier = new_applier(backend, &metadata, condition, &factory);
        let mut metrics = BloomFilterIndexApplyMetrics::default();
        let ranges = applier
            .apply_paths(
                version,
                None,
                &metadata,
                &schema,
                &arrow,
                &[PATH_SET_COLUMN],
                [(rows, true)].into_iter(),
                Some(cache),
                Some(&mut metrics),
            )
            .await
            .unwrap();
        assert_eq!(ranges, vec![(0, range_vec(expected))]);
        assert_eq!(metrics.blob_read_bytes == 0, hit);
    }
    cache.invalidate_file(id.file_id());
    let condition = required_paths(&[json_path("$.a")], &metadata).unwrap();
    let applier = new_applier(&store, &metadata, condition, &factory);
    let mut metrics = BloomFilterIndexApplyMetrics::default();
    applier
        .apply_paths(
            id,
            None,
            &metadata,
            &schema,
            &arrow,
            &[PATH_SET_COLUMN],
            [(ROWS, true)].into_iter(),
            Some(&cache),
            Some(&mut metrics),
        )
        .await
        .unwrap();
    assert!(metrics.blob_read_bytes > 0);
}

#[tokio::test]
async fn test_path_index_without_trustworthy_blob_keeps_rows() {
    let (_dir, factory) = PuffinManagerFactory::new_for_test_async("path_index_stale_").await;
    let object_store = mock_object_store();
    let metadata = path_metadata();
    let file_schema = json2_schema();
    let schema = parquet_schema("");
    let expr = json_path("$.a");
    let condition = required_paths(&[expr], &metadata).unwrap();
    let applier = new_applier(&object_store, &metadata, condition, &factory);
    let bloom_name = format!(
        "{INDEX_BLOB_TYPE}-{}",
        IndexTarget::JsonPathSet(PATH_SET_COLUMN).encode()
    );

    // A path index that cannot be trusted must keep every row.
    for blobs in [
        // An SST that only carries the ordinary Bloom blob of the column.
        vec![(bloom_name, vec![0xff; 64])],
        // A blob that is not a path directory.
        vec![(blob_key(PATH_SET_COLUMN), vec![0xff; 8])],
        // A directory built for fewer rows than the SST holds.
        vec![(
            blob_key(PATH_SET_COLUMN),
            path_blob(PATH_SET_COLUMN, ROWS - 1, &test_paths()),
        )],
    ] {
        let index_id = new_index_id(&metadata);
        write_blobs(&factory, &object_store, index_id, blobs).await;
        assert_eq!(
            applier
                .apply_paths(
                    index_id,
                    None,
                    &metadata,
                    &schema,
                    &file_schema,
                    &[PATH_SET_COLUMN],
                    [(ROWS, true)].into_iter(),
                    None,
                    None
                )
                .await
                .unwrap(),
            vec![(0, range_vec(0..ROWS))]
        );
    }

    let index_id = new_index_id(&metadata);
    write_blobs(
        &factory,
        &object_store,
        index_id,
        vec![(
            blob_key(PATH_SET_COLUMN),
            path_blob(PATH_SET_COLUMN, ROWS, &test_paths()),
        )],
    )
    .await;
    assert_eq!(
        applier
            .apply_paths(
                index_id,
                None,
                &metadata,
                &schema,
                &file_schema,
                &[PATH_SET_COLUMN],
                [(ROWS, true)].into_iter(),
                None,
                None
            )
            .await
            .unwrap(),
        vec![(0, vec![0..1, 4..5])]
    );
}

#[tokio::test]
async fn test_path_index_of_another_column_keeps_rows() {
    let (_dir, factory) = PuffinManagerFactory::new_for_test_async("path_index_column_").await;
    let object_store = mock_object_store();
    let metadata = path_metadata();
    let file_schema = json2_schema();
    let schema = parquet_schema("");
    let expr = json_path("$.a");
    let condition = required_paths(&[expr], &metadata).unwrap();
    let applier = new_applier(&object_store, &metadata, condition, &factory);

    // The same rows under this column's key, distinguishable only by the column the
    // directory was built for.
    for (column_id, expected) in [
        (PATH_SET_COLUMN + 4, range_vec(0..ROWS)),
        (PATH_SET_COLUMN, vec![0..1, 4..5]),
    ] {
        let index_id = new_index_id(&metadata);
        write_blobs(
            &factory,
            &object_store,
            index_id,
            vec![(
                blob_key(PATH_SET_COLUMN),
                path_blob(column_id, ROWS, &test_paths()),
            )],
        )
        .await;
        assert_eq!(
            applier
                .apply_paths(
                    index_id,
                    None,
                    &metadata,
                    &schema,
                    &file_schema,
                    &[PATH_SET_COLUMN],
                    [(ROWS, true)].into_iter(),
                    None,
                    None
                )
                .await
                .unwrap(),
            vec![(0, expected)]
        );
    }
}

#[test]
fn test_path_index_rejects_unordered_overlapping_or_out_of_range_hits() {
    let rows = ROWS as u64;
    assert!(valid_hits(&[], rows));
    assert!(valid_hits(&[0..1, 4..5], rows));
    assert!(valid_hits(&[0..4, 4..5], rows));
    assert!(!valid_hits(&[4..5, 0..1], rows));
    assert!(!valid_hits(&[0..4, 2..5], rows));
    assert!(!valid_hits(slice::from_ref(&(2..2)), rows));
    assert!(!valid_hits(slice::from_ref(&(0..rows + 1)), rows));
}

#[test]
fn test_path_index_narrows_groups_across_row_boundaries() {
    // An index hit can split a row group or end outside it.
    let mut groups: Vec<(usize, Vec<Range<usize>>)> =
        vec![(0, range_vec(0..3)), (3, range_vec(3..6))];
    narrow_groups(&mut groups, slice::from_ref(&(0..4)));
    assert_eq!(groups, vec![(0, range_vec(0..3)), (3, range_vec(3..4))]);

    let mut groups = vec![(0, range_vec(0..3)), (3, range_vec(3..6))];
    narrow_groups(&mut groups, &[0..2, 5..8]);
    assert_eq!(groups, vec![(0, range_vec(0..2)), (3, range_vec(5..6))]);

    let mut groups = vec![(2, range_vec(6..8))];
    narrow_groups(&mut groups, &[]);
    assert_eq!(groups, vec![(2, vec![])]);
}

#[test]
fn test_path_index_narrows_hits_spanning_groups() {
    // A hit reaching into later groups must narrow each of them.
    let mut groups: Vec<(usize, Vec<Range<usize>>)> = vec![
        (0, range_vec(0..2)),
        (2, range_vec(2..4)),
        (5, range_vec(4..6)),
    ];
    narrow_groups(&mut groups, slice::from_ref(&(1..5)));
    assert_eq!(
        groups,
        vec![
            (0, range_vec(1..2)),
            (2, range_vec(2..4)),
            (5, range_vec(4..5))
        ]
    );

    // Row group ids need not be contiguous, and a hit between two groups matches neither.
    let mut groups = vec![(0, range_vec(0..2)), (4, range_vec(6..8))];
    narrow_groups(&mut groups, slice::from_ref(&(0..7)));
    assert_eq!(groups, vec![(0, range_vec(0..2)), (4, range_vec(6..7))]);

    let mut groups = vec![(0, range_vec(0..2)), (4, range_vec(6..8))];
    narrow_groups(&mut groups, &[2..4, 8..9]);
    assert_eq!(groups, vec![(0, vec![]), (4, vec![])]);

    // Several ranges of one group stay narrowed in order.
    let mut groups = vec![(1, vec![0..2, 4..6])];
    narrow_groups(&mut groups, slice::from_ref(&(1..5)));
    assert_eq!(groups, vec![(1, vec![1..2, 4..5])]);
}

#[test]
fn test_path_index_range_combination_different_granularities() {
    let a = vec![(0, vec![0..3, 6..9])];
    let b = vec![(0, range_vec(2..7))];
    let mut and = a.clone();
    combine_groups(&mut and, b.clone(), true);
    assert_eq!(and, vec![(0, vec![2..3, 6..7])]);
    let mut or = a;
    combine_groups(&mut or, b, false);
    assert_eq!(or, vec![(0, range_vec(0..9))]);
}
