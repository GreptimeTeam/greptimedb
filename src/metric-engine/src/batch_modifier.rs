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

use datatypes::arrow::record_batch::RecordBatch;
use mito_codec::batch_modifier::{self, BatchError};
pub use mito_codec::batch_modifier::{TagColumnInfo, compute_tsid_array};
pub use mito_codec::tsid::TsidHash;

use crate::error::{Error, Result};

/// Encodes a sparse batch while preserving the metric engine error contract.
pub fn modify_batch_sparse(
    batch: RecordBatch,
    table_id: u32,
    sorted_tag_columns: &[TagColumnInfo],
    extra_column_indices: &[usize],
    tsid_hash: TsidHash,
) -> Result<RecordBatch> {
    batch_modifier::modify_batch_sparse(
        batch,
        table_id,
        sorted_tag_columns,
        extra_column_indices,
        tsid_hash,
    )
    .map_err(|err| match err {
        BatchError::EncodePrimaryKey { source, location } => {
            Error::EncodePrimaryKey { source, location }
        }
        BatchError::UnexpectedRequest { reason, location } => {
            Error::UnexpectedRequest { reason, location }
        }
    })
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use api::v1::value::ValueData;
    use api::v1::{ColumnDataType, ColumnSchema, Row, Rows, SemanticType, Value};
    use common_error::ext::{ErrorExt, RetryHint};
    use common_error::status_code::StatusCode;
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
    use store_api::storage::ColumnId;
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
    fn test_invalid_tag_preserves_batch_error() {
        let batch = build_sparse_test_batch();
        let tags = [TagColumnInfo {
            name: "greptime_timestamp".to_string(),
            index: 0,
            column_id: 1,
        }];
        let codec_error =
            batch_modifier::modify_batch_sparse(batch.clone(), 1025, &tags, &[1], TsidHash::Fxhash)
                .unwrap_err();
        let engine_error =
            modify_batch_sparse(batch, 1025, &tags, &[1], TsidHash::Fxhash).unwrap_err();

        assert!(matches!(engine_error, Error::UnexpectedRequest { .. }));
        assert_eq!(engine_error.to_string(), codec_error.to_string());
        assert_eq!(codec_error.status_code(), StatusCode::InvalidArguments);
        assert_eq!(codec_error.retry_hint(), RetryHint::NonRetryable);
        assert_eq!(engine_error.status_code(), codec_error.status_code());
        assert_eq!(engine_error.retry_hint(), codec_error.retry_hint());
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
