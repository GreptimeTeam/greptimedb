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

use std::sync::Arc;

use datatypes::arrow::array::{Array, ArrayRef, BinaryBuilder, UInt64Array};
use datatypes::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::arrow_array::{is_string_null_at, string_array_value_at_index};
use mito_codec::row_converter::SparsePrimaryKeyCodec;
pub use mito_codec::tsid::TsidHash;
use snafu::ResultExt;
use store_api::storage::ColumnId;
use store_api::storage::consts::PRIMARY_KEY_COLUMN_NAME;

use crate::error::{EncodePrimaryKeySnafu, Result, UnexpectedRequestSnafu};

/// Info about a tag column for TSID computation and sparse primary key encoding.
#[allow(dead_code)]
pub struct TagColumnInfo {
    /// Column name (used for label-name hash).
    pub name: String,
    /// Column index in the RecordBatch.
    pub index: usize,
    /// Column ID in the physical region.
    pub column_id: ColumnId,
}

/// Computes the TSID for each row in a [RecordBatch].
///
/// The TSID is a stable hash of the set of labels (tags) present in each row.
/// It accounts for both the names and values of all non-null tag columns.
///
/// # Logic
/// - If a row has no nulls across all `sorted_tag_columns`, it uses a precomputed hash of all label names.
/// - If a row has nulls, it dynamically computes a hash of the names of labels that are present (non-null).
/// - In both cases, it then hashes the values of those present labels in the order specified by `sorted_tag_columns`.
///
/// `tsid_hash` must be the hash of the data region the batch is written to; the caller has to
/// pass it explicitly so that no write path silently falls back to another algorithm.
pub fn compute_tsid_array(
    batch: &RecordBatch,
    sorted_tag_columns: &[TagColumnInfo],
    tag_arrays: &[&ArrayRef],
    tsid_hash: TsidHash,
) -> UInt64Array {
    let num_rows = batch.num_rows();

    let label_name_hash =
        tsid_hash.label_name_hash(sorted_tag_columns.iter().map(|c| c.name.as_str()));

    let mut name_hasher = tsid_hash.builder();
    let mut value_hasher = tsid_hash.builder();
    let mut tsid_values = Vec::with_capacity(num_rows);
    for row in 0..num_rows {
        let has_null = tag_arrays.iter().any(|arr| is_string_null_at(arr, row));

        let tsid = if !has_null {
            value_hasher.start_with_label_name_hash(label_name_hash);
            for arr in tag_arrays {
                if let Some(value) = string_array_value_at_index(arr, row) {
                    value_hasher.write_str(value);
                }
            }
            value_hasher.finish()
        } else {
            name_hasher.clear();
            for (tc, arr) in sorted_tag_columns.iter().zip(tag_arrays.iter()) {
                if !is_string_null_at(arr, row) {
                    name_hasher.write_str(&tc.name);
                }
            }
            let row_label_hash = name_hasher.finish();

            value_hasher.start_with_label_name_hash(row_label_hash);
            for arr in tag_arrays {
                if let Some(value) = string_array_value_at_index(arr, row) {
                    value_hasher.write_str(value);
                }
            }
            value_hasher.finish()
        };

        tsid_values.push(tsid);
    }

    UInt64Array::from(tsid_values)
}

fn build_tag_arrays<'a>(
    batch: &'a RecordBatch,
    sorted_tag_columns: &[TagColumnInfo],
) -> Result<Vec<&'a ArrayRef>> {
    sorted_tag_columns
        .iter()
        .map(|tc| {
            let array = batch.column(tc.index);
            match array.data_type() {
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Ok(array),
                DataType::Dictionary(key_type, value_type)
                    if key_type.is_integer() && value_type.is_string() =>
                {
                    Ok(array)
                }
                data_type => UnexpectedRequestSnafu {
                    reason: format!(
                        "Tag column '{}' must be a string, given: {data_type}",
                        tc.name
                    ),
                }
                .fail(),
            }
        })
        .collect()
}

/// Modifies a [RecordBatch] to include a sparse primary key column.
///
/// This function transforms the input `batch` into a new `RecordBatch` where the first column
/// is the generated primary key (named [PRIMARY_KEY_COLUMN_NAME]), followed by columns
/// indicated by `extra_column_indices`.
///
/// The primary key uses a "sparse" encoding, which compactly represents the row's identity
/// by only including non-null tag values. The encoding, handled by [SparsePrimaryKeyCodec],
/// consists of:
/// 1. The `table_id`.
/// 2. A `tsid` (Time Series ID), which is a hash of the present tags.
/// 3. The actual non-null tag values paired with their `column_id`.
///
/// # Parameters
/// - `batch`: The source [RecordBatch].
/// - `table_id`: The ID of the table.
/// - `sorted_tag_columns`: Metadata for tag columns, used for both TSID computation and PK encoding.
/// - `extra_column_indices`: Indices of columns from the original batch to keep in the output
///   (typically the timestamp and value fields).
/// - `tsid_hash`: The hash of the data region the batch is written to.
pub fn modify_batch_sparse(
    batch: RecordBatch,
    table_id: u32,
    sorted_tag_columns: &[TagColumnInfo],
    extra_column_indices: &[usize],
    tsid_hash: TsidHash,
) -> Result<RecordBatch> {
    let num_rows = batch.num_rows();
    let codec = SparsePrimaryKeyCodec::schemaless();
    let tag_arrays = build_tag_arrays(&batch, sorted_tag_columns)?;
    let tsid_array = compute_tsid_array(&batch, sorted_tag_columns, &tag_arrays, tsid_hash);

    let mut pk_builder = BinaryBuilder::with_capacity(num_rows, 0);
    let mut buffer = Vec::new();
    for row in 0..num_rows {
        buffer.clear();
        let tags = sorted_tag_columns
            .iter()
            .zip(tag_arrays.iter())
            .filter_map(|(tc, arr)| {
                string_array_value_at_index(arr, row).map(|value| (tc.column_id, value.as_bytes()))
            });
        codec
            .encode_raw(table_id, tsid_array.value(row), tags, &mut buffer)
            .context(EncodePrimaryKeySnafu)?;

        pk_builder.append_value(&buffer);
    }

    let pk_array = pk_builder.finish();

    let mut fields = vec![Arc::new(Field::new(
        PRIMARY_KEY_COLUMN_NAME,
        DataType::Binary,
        false,
    ))];
    let mut columns: Vec<Arc<dyn Array>> = vec![Arc::new(pk_array)];

    for &idx in extra_column_indices {
        fields.push(batch.schema().fields()[idx].clone());
        columns.push(batch.column(idx).clone());
    }

    let new_schema = Arc::new(ArrowSchema::new(fields));
    RecordBatch::try_new(new_schema, columns).map_err(|e| {
        UnexpectedRequestSnafu {
            reason: format!("Failed to build modified sparse RecordBatch: {e}"),
        }
        .build()
    })
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use api::v1::value::ValueData;
    use api::v1::{ColumnDataType, ColumnSchema, Row, Rows, SemanticType, Value};
    use common_query::prelude::{greptime_timestamp, greptime_value};
    use datatypes::arrow::array::{
        Array, ArrayRef, BinaryArray, DictionaryArray, Float64Array, Int64Array, StringArray,
        StringViewArray, UInt32Array,
    };
    use datatypes::arrow::datatypes::{DataType, Field, Schema as ArrowSchema, UInt32Type};
    use datatypes::arrow::record_batch::RecordBatch;
    use mito_codec::row_converter::SparseOffsetsCache;
    use mito_codec::row_converter::sparse::SparsePrimaryKeyView;
    use store_api::codec::PrimaryKeyEncoding;
    use store_api::metadata::ColumnMetadata;
    use store_api::storage::consts::PRIMARY_KEY_COLUMN_NAME;

    use super::*;
    use crate::row_modifier::{RowModifier, RowsIter, TableIdInput};

    fn build_sparse_test_batch() -> RecordBatch {
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("greptime_timestamp", DataType::Int64, false),
            Field::new("greptime_value", DataType::Float64, true),
            Field::new("namespace", DataType::Utf8, true),
            Field::new("host", DataType::Utf8, true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1000])),
                Arc::new(datatypes::arrow::array::Float64Array::from(vec![42.0])),
                Arc::new(StringArray::from(vec!["greptimedb"])),
                Arc::new(StringArray::from(vec!["127.0.0.1"])),
            ],
        )
        .unwrap()
    }

    fn sparse_tag_columns() -> Vec<TagColumnInfo> {
        vec![
            TagColumnInfo {
                name: "host".to_string(),
                index: 3,
                column_id: 3,
            },
            TagColumnInfo {
                name: "namespace".to_string(),
                index: 2,
                column_id: 2,
            },
        ]
    }

    #[test]
    fn test_compute_tsid_basic() {
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("namespace", DataType::Utf8, true),
            Field::new("host", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["greptimedb"])),
                Arc::new(StringArray::from(vec!["127.0.0.1"])),
            ],
        )
        .unwrap();

        let tag_columns: Vec<TagColumnInfo> = vec![
            TagColumnInfo {
                name: "host".to_string(),
                index: 1,
                column_id: 2,
            },
            TagColumnInfo {
                name: "namespace".to_string(),
                index: 0,
                column_id: 1,
            },
        ];
        let tag_arrays = build_tag_arrays(&batch, &tag_columns).unwrap();
        let tsid_array = compute_tsid_array(&batch, &tag_columns, &tag_arrays, TsidHash::Fxhash);

        assert_eq!(tsid_array.value(0), 2721566936019240841);
    }

    #[test]
    fn test_compute_tsid_with_nulls() {
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("a", DataType::Utf8, true),
            Field::new("b", DataType::Utf8, true),
        ]));
        let batch_no_null = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["A"])),
                Arc::new(StringArray::from(vec!["B"])),
            ],
        )
        .unwrap();
        let tag_cols_2: Vec<TagColumnInfo> = vec![
            TagColumnInfo {
                name: "a".to_string(),
                index: 0,
                column_id: 1,
            },
            TagColumnInfo {
                name: "b".to_string(),
                index: 1,
                column_id: 2,
            },
        ];
        let tag_arrays_2 = build_tag_arrays(&batch_no_null, &tag_cols_2).unwrap();
        let tsid_no_null =
            compute_tsid_array(&batch_no_null, &tag_cols_2, &tag_arrays_2, TsidHash::Fxhash);

        let schema3 = Arc::new(ArrowSchema::new(vec![
            Field::new("a", DataType::Utf8, true),
            Field::new("b", DataType::Utf8, true),
            Field::new("c", DataType::Utf8, true),
        ]));
        let batch_with_null = RecordBatch::try_new(
            schema3,
            vec![
                Arc::new(StringArray::from(vec!["A"])),
                Arc::new(StringArray::from(vec!["B"])),
                Arc::new(StringArray::from(vec![None as Option<&str>])),
            ],
        )
        .unwrap();
        let tag_cols_3: Vec<TagColumnInfo> = vec![
            TagColumnInfo {
                name: "a".to_string(),
                index: 0,
                column_id: 1,
            },
            TagColumnInfo {
                name: "b".to_string(),
                index: 1,
                column_id: 2,
            },
            TagColumnInfo {
                name: "c".to_string(),
                index: 2,
                column_id: 3,
            },
        ];
        let tag_arrays_3 = build_tag_arrays(&batch_with_null, &tag_cols_3).unwrap();
        let tsid_with_null = compute_tsid_array(
            &batch_with_null,
            &tag_cols_3,
            &tag_arrays_3,
            TsidHash::Fxhash,
        );

        assert_eq!(tsid_no_null.value(0), tsid_with_null.value(0));
    }

    #[test]
    fn test_modify_batch_sparse() {
        let batch = build_sparse_test_batch();
        let tag_columns = sparse_tag_columns();
        let non_tag_indices = vec![0, 1];
        let table_id: u32 = 1025;

        let modified = modify_batch_sparse(
            batch,
            table_id,
            &tag_columns,
            &non_tag_indices,
            TsidHash::Fxhash,
        )
        .unwrap();

        assert_eq!(modified.num_columns(), 3);
        assert_eq!(modified.schema().field(0).name(), PRIMARY_KEY_COLUMN_NAME);
        assert_eq!(modified.schema().field(1).name(), "greptime_timestamp");
        assert_eq!(modified.schema().field(2).name(), "greptime_value");
    }

    #[test]
    fn label_replace_with_utf8view_labels_does_not_panic() {
        // Tag (label) columns may arrive as any string representation (`Utf8`,
        // `LargeUtf8`, `Utf8View`, or dictionary-encoded). `modify_batch_sparse`
        // must not assume the tag columns are plain `StringArray`s.
        let tag_arrays: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(vec!["greptimedb"])),
            Arc::new(datatypes::arrow::array::LargeStringArray::from(vec![
                "greptimedb",
            ])),
            Arc::new(datatypes::arrow::array::StringViewArray::from(vec![
                "greptimedb",
            ])),
            Arc::new(datatypes::arrow::array::DictionaryArray::<
                datatypes::arrow::datatypes::UInt32Type,
            >::new(
                datatypes::arrow::array::UInt32Array::from(vec![0]),
                Arc::new(StringArray::from(vec!["greptimedb"])),
            )),
        ];
        let tag_columns = vec![TagColumnInfo {
            name: "namespace".to_string(),
            index: 2,
            column_id: 2,
        }];
        let non_tag_indices = vec![0, 1];

        let primary_keys = tag_arrays
            .into_iter()
            .map(|tag_array| {
                let schema = Arc::new(ArrowSchema::new(vec![
                    Field::new("greptime_timestamp", DataType::Int64, false),
                    Field::new("greptime_value", DataType::Float64, true),
                    Field::new("namespace", tag_array.data_type().clone(), true),
                ]));
                let batch = RecordBatch::try_new(
                    schema,
                    vec![
                        Arc::new(Int64Array::from(vec![1000])),
                        Arc::new(datatypes::arrow::array::Float64Array::from(vec![42.0])),
                        tag_array,
                    ],
                )
                .unwrap();
                let modified = modify_batch_sparse(
                    batch,
                    1025,
                    &tag_columns,
                    &non_tag_indices,
                    TsidHash::Fxhash,
                )
                .unwrap();
                modified
                    .column(0)
                    .as_any()
                    .downcast_ref::<BinaryArray>()
                    .unwrap()
                    .value(0)
                    .to_vec()
            })
            .collect::<Vec<_>>();

        assert!(primary_keys.windows(2).all(|keys| keys[0] == keys[1]));
    }

    #[test]
    fn test_compute_tsid_utf8view_with_nulls_matches_utf8() {
        for tsid_hash in TsidHash::ALL {
            check_compute_tsid_utf8view_with_nulls_matches_utf8(tsid_hash);
        }
    }

    fn check_compute_tsid_utf8view_with_nulls_matches_utf8(tsid_hash: TsidHash) {
        // Regression test for Utf8View tag/label columns: the whole
        // `build_tag_arrays` -> `compute_tsid_array` -> sparse primary key path must handle
        // `Utf8View` columns exactly like `Utf8`, including rows with null tags, instead of
        // panicking or producing different TSIDs.
        let namespace_values: Vec<Option<&str>> =
            vec![Some("ns-a"), Some("ns-b"), None, Some("ns-c")];
        let host_values: Vec<Option<&str>> = vec![Some("host-1"), None, Some("host-2"), None];

        let build_batch = |data_type: DataType| {
            let (namespace, host): (ArrayRef, ArrayRef) = match &data_type {
                DataType::Utf8 => (
                    Arc::new(StringArray::from(namespace_values.clone())),
                    Arc::new(StringArray::from(host_values.clone())),
                ),
                DataType::Utf8View => (
                    Arc::new(datatypes::arrow::array::StringViewArray::from(
                        namespace_values.clone(),
                    )),
                    Arc::new(datatypes::arrow::array::StringViewArray::from(
                        host_values.clone(),
                    )),
                ),
                _ => unreachable!(),
            };
            let schema = Arc::new(ArrowSchema::new(vec![
                Field::new("greptime_timestamp", DataType::Int64, false),
                Field::new("greptime_value", DataType::Float64, true),
                Field::new("namespace", data_type.clone(), true),
                Field::new("host", data_type, true),
            ]));
            RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(Int64Array::from(vec![1000, 1001, 1002, 1003])),
                    Arc::new(datatypes::arrow::array::Float64Array::from(vec![
                        1.0, 2.0, 3.0, 4.0,
                    ])),
                    namespace,
                    host,
                ],
            )
            .unwrap()
        };

        let tag_columns = vec![
            TagColumnInfo {
                name: "host".to_string(),
                index: 3,
                column_id: 3,
            },
            TagColumnInfo {
                name: "namespace".to_string(),
                index: 2,
                column_id: 2,
            },
        ];

        let utf8_batch = build_batch(DataType::Utf8);
        let utf8view_batch = build_batch(DataType::Utf8View);

        // Both representations must be accepted by `build_tag_arrays`.
        let utf8_tag_arrays = build_tag_arrays(&utf8_batch, &tag_columns).unwrap();
        let utf8view_tag_arrays = build_tag_arrays(&utf8view_batch, &tag_columns).unwrap();

        // TSIDs must be identical across representations, including rows with null tags.
        let utf8_tsids = compute_tsid_array(&utf8_batch, &tag_columns, &utf8_tag_arrays, tsid_hash);
        let utf8view_tsids = compute_tsid_array(
            &utf8view_batch,
            &tag_columns,
            &utf8view_tag_arrays,
            tsid_hash,
        );
        assert_eq!(utf8_tsids, utf8view_tsids);

        // The full sparse primary key (TSID + tag values) must also be identical.
        let non_tag_indices = vec![0, 1];
        let modified_utf8 =
            modify_batch_sparse(utf8_batch, 1025, &tag_columns, &non_tag_indices, tsid_hash)
                .unwrap();
        let modified_utf8view = modify_batch_sparse(
            utf8view_batch,
            1025,
            &tag_columns,
            &non_tag_indices,
            tsid_hash,
        )
        .unwrap();
        let utf8_pks = modified_utf8
            .column(0)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        let utf8view_pks = modified_utf8view
            .column(0)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        for row in 0..utf8_pks.len() {
            assert_eq!(utf8_pks.value(row), utf8view_pks.value(row));
        }
    }

    /// String representation of a logical tag column on its way to the batch path.
    #[derive(Debug, Clone, Copy)]
    enum StringRepr {
        Utf8,
        Utf8View,
        Dictionary,
    }

    const STRING_REPRS: [StringRepr; 3] = [
        StringRepr::Utf8,
        StringRepr::Utf8View,
        StringRepr::Dictionary,
    ];

    /// Column ids of the tag columns of the test schema, clear of the reserved ids.
    const TAG_COLUMN_IDS: [ColumnId; 3] = [8, 9, 10];

    fn tag_array(values: &[Option<&str>], repr: StringRepr) -> ArrayRef {
        match repr {
            StringRepr::Utf8 => Arc::new(StringArray::from(values.to_vec())),
            StringRepr::Utf8View => Arc::new(StringViewArray::from(values.to_vec())),
            StringRepr::Dictionary => Arc::new(DictionaryArray::<UInt32Type>::new(
                UInt32Array::from((0..values.len() as u32).collect::<Vec<_>>()),
                Arc::new(StringArray::from(values.to_vec())),
            )),
        }
    }

    fn name_to_column_id(tags: &[&str]) -> HashMap<String, ColumnMetadata> {
        let make_info = |name: &str, column_id: ColumnId| ColumnMetadata {
            column_schema: datatypes::schema::ColumnSchema::new(
                name.to_string(),
                datatypes::prelude::ConcreteDataType::string_datatype(),
                true,
            ),
            semantic_type: SemanticType::Tag,
            column_id,
        };
        let mut map = HashMap::from([
            (greptime_timestamp().to_string(), {
                let mut info = make_info(greptime_timestamp(), 0);
                info.semantic_type = SemanticType::Timestamp;
                info
            }),
            (greptime_value().to_string(), {
                let mut info = make_info(greptime_value(), 1);
                info.semantic_type = SemanticType::Field;
                info
            }),
        ]);
        for (index, tag) in tags.iter().enumerate() {
            map.insert(tag.to_string(), make_info(tag, TAG_COLUMN_IDS[index]));
        }
        map
    }

    /// Every sparse primary key the batch path produces for `rows`.
    fn batch_path_primary_keys(
        tags: &[&str],
        rows: &[Vec<Option<&str>>],
        repr: StringRepr,
        table_id: u32,
        tsid_hash: TsidHash,
    ) -> Vec<Vec<u8>> {
        let mut fields = vec![
            Field::new(greptime_timestamp(), DataType::Int64, false),
            Field::new(greptime_value(), DataType::Float64, true),
        ];
        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from((0..rows.len() as i64).collect::<Vec<_>>())),
            Arc::new(Float64Array::from(vec![0.0; rows.len()])),
        ];
        let mut tag_columns = Vec::with_capacity(tags.len());
        for (tag_index, tag) in tags.iter().enumerate() {
            let values = rows
                .iter()
                .map(|row| row[tag_index])
                .collect::<Vec<Option<&str>>>();
            let array = tag_array(&values, repr);
            fields.push(Field::new(*tag, array.data_type().clone(), true));
            tag_columns.push(TagColumnInfo {
                name: (*tag).to_string(),
                index: columns.len(),
                column_id: TAG_COLUMN_IDS[tag_index],
            });
            columns.push(array);
        }
        // Callers hand `modify_batch_sparse` tag columns sorted by name; the label-name digest
        // depends on that order.
        tag_columns.sort_by(|left, right| left.name.cmp(&right.name));
        let batch = RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).unwrap();
        let modified =
            modify_batch_sparse(batch, table_id, &tag_columns, &[0, 1], tsid_hash).unwrap();
        let pk = modified
            .column(0)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        (0..pk.len()).map(|row| pk.value(row).to_vec()).collect()
    }

    /// Every sparse primary key the row path produces for the same logical rows.
    fn row_path_primary_keys(
        tags: &[&str],
        rows: &[Vec<Option<&str>>],
        table_id: u32,
        tsid_hash: TsidHash,
    ) -> Vec<Vec<u8>> {
        let mut schema = vec![
            ColumnSchema {
                column_name: greptime_timestamp().to_string(),
                datatype: ColumnDataType::TimestampMillisecond as i32,
                semantic_type: SemanticType::Timestamp as i32,
                ..Default::default()
            },
            ColumnSchema {
                column_name: greptime_value().to_string(),
                datatype: ColumnDataType::Float64 as i32,
                semantic_type: SemanticType::Field as i32,
                ..Default::default()
            },
        ];
        for tag in tags {
            schema.push(ColumnSchema {
                column_name: (*tag).to_string(),
                datatype: ColumnDataType::String as i32,
                semantic_type: SemanticType::Tag as i32,
                ..Default::default()
            });
        }
        let rows = rows
            .iter()
            .map(|row| Row {
                values: std::iter::once(ValueData::TimestampMillisecondValue(0).into())
                    .chain(std::iter::once(ValueData::F64Value(0.0).into()))
                    .chain(row.iter().map(|value| match value {
                        Some(value) => ValueData::StringValue((*value).to_string()).into(),
                        None => Value { value_data: None },
                    }))
                    .collect(),
            })
            .collect();
        let iter = RowsIter::new(Rows { schema, rows }, &name_to_column_id(tags), tsid_hash);
        let modified = RowModifier::default()
            .modify_rows(
                iter,
                TableIdInput::Single(table_id),
                PrimaryKeyEncoding::Sparse,
            )
            .unwrap();
        modified
            .rows
            .into_iter()
            .map(|row| match row.values[0].value_data.clone() {
                Some(ValueData::BinaryValue(pk)) => pk,
                other => panic!("expected an encoded primary key, got {other:?}"),
            })
            .collect()
    }

    /// Returns the table id, the series id and the non-null labels of a sparse primary key.
    fn decode_primary_key(pk: &[u8]) -> (u32, u64, Vec<(ColumnId, String)>) {
        let mut cache = SparseOffsetsCache::new();
        let mut view = SparsePrimaryKeyView::new(pk, &mut cache).unwrap();
        let table_id = view.table_id();
        let tsid = view.tsid();
        let mut label_ids = Vec::new();
        view.visit_label_ids(|column_id| {
            label_ids.push(column_id);
            Ok(())
        })
        .unwrap();
        let mut buffer = Vec::new();
        let mut labels = Vec::with_capacity(label_ids.len());
        for column_id in label_ids {
            if let Some(value) = view.label(column_id, &mut buffer).unwrap() {
                labels.push((column_id, value.to_string()));
            }
        }
        (table_id, tsid, labels)
    }

    /// One comparison case: tag names in schema order and the values of each row, where
    /// `None` is a null label.
    type LabelCase = (Vec<&'static str>, Vec<Vec<Option<&'static str>>>);

    /// The row path and the batch path must produce one id per label set, whatever the
    /// label order, representation or logical table the row arrives with.
    #[test]
    fn test_row_and_batch_paths_agree_on_decoded_primary_key() {
        // Label names in schema order (not sorted) and rows: `None` is a null label,
        // `Some("")` an empty one, and a missing name an omitted label.
        let cases: Vec<LabelCase> = vec![
            (vec!["host"], vec![vec![Some("host1")]]),
            // Declared in one order, encoded in name order.
            (vec!["zone", "host"], vec![vec![Some("z1"), Some("host1")]]),
            (
                vec!["host", "job", "zone"],
                vec![
                    vec![Some("host1"), Some("job1"), Some("z1")],
                    vec![Some("host1"), None, Some("z1")],
                    vec![Some("host1"), Some(""), None],
                    vec![None, None, None],
                ],
            ),
            // No labels at all.
            (vec![], vec![vec![]]),
        ];

        for tsid_hash in TsidHash::ALL {
            for (tags, rows) in &cases {
                for table_id in [1025u32, 2049] {
                    let row_keys = row_path_primary_keys(tags, rows, table_id, tsid_hash);
                    for repr in STRING_REPRS {
                        let batch_keys =
                            batch_path_primary_keys(tags, rows, repr, table_id, tsid_hash);
                        assert_eq!(batch_keys.len(), row_keys.len());
                        for (batch_key, row_key) in batch_keys.iter().zip(&row_keys) {
                            let decoded_batch = decode_primary_key(batch_key);
                            let decoded_row = decode_primary_key(row_key);
                            assert_eq!(
                                decoded_batch, decoded_row,
                                "{tsid_hash:?} table {table_id} {repr:?} {tags:?} {rows:?}"
                            );
                            assert_eq!(decoded_batch.0, table_id);
                        }
                    }
                }
            }
        }
    }

    /// Omitting a label and sending it as null are the same label set, in both paths.
    #[test]
    fn test_omitted_and_null_labels_share_one_id() {
        let cases: [(Vec<&str>, Vec<Option<&str>>); 2] = [
            (vec!["host"], vec![Some("host1")]),
            (vec!["host", "job"], vec![Some("host1"), None]),
        ];
        for tsid_hash in TsidHash::ALL {
            let mut ids = Vec::new();
            for (tags, values) in &cases {
                let rows = [values.clone()];
                let row_key = row_path_primary_keys(tags, &rows, 1025, tsid_hash);
                let batch_key =
                    batch_path_primary_keys(tags, &rows, StringRepr::Utf8, 1025, tsid_hash);
                assert_eq!(
                    decode_primary_key(&row_key[0]),
                    decode_primary_key(&batch_key[0])
                );
                ids.push(decode_primary_key(&row_key[0]).1);
            }
            assert_eq!(ids[0], ids[1], "{tsid_hash:?}");
        }
    }
}
