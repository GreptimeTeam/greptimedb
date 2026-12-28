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

use std::collections::HashMap;

use api::v1::value::ValueData;
use api::v1::{ColumnSchema, Mutation, OpType, Row, Rows};
use datatypes::prelude::ConcreteDataType;
use datatypes::value::ValueRef;
use memcomparable::Deserializer;
use store_api::codec::{PrimaryKeyEncoding, infer_primary_key_encoding_from_hint};
use store_api::metadata::{ColumnMetadata, RegionMetadata};
use store_api::storage::SequenceNumber;

use crate::row_converter::{COLUMN_ID_ENCODE_SIZE, SortField};

/// Key value view of a mutation.
#[derive(Debug)]
pub struct KeyValues {
    /// Mutation to read.
    ///
    /// This mutation must be a valid mutation and rows in the mutation
    /// must not be `None`.
    pub mutation: Mutation,
    /// Key value read helper.
    helper: SparseReadRowHelper,
    /// Primary key encoding hint.
    primary_key_encoding: PrimaryKeyEncoding,
}

impl KeyValues {
    /// Creates [KeyValues] from specific `mutation`.
    ///
    /// Returns `None` if `rows` of the `mutation` is `None`.
    pub fn new(metadata: &RegionMetadata, mutation: Mutation) -> Option<KeyValues> {
        let rows = mutation.rows.as_ref()?;
        let primary_key_encoding =
            infer_primary_key_encoding_from_hint(mutation.write_hint.as_ref());
        let helper = SparseReadRowHelper::new(metadata, rows, primary_key_encoding);

        Some(KeyValues {
            mutation,
            helper,
            primary_key_encoding,
        })
    }

    /// Returns a key value iterator.
    pub fn iter(&self) -> impl Iterator<Item = KeyValue<'_>> {
        let rows = self.mutation.rows.as_ref().unwrap();
        let schema = &rows.schema;
        rows.rows.iter().enumerate().map(|(idx, row)| {
            KeyValue {
                row,
                schema,
                helper: &self.helper,
                sequence: self.mutation.sequence + idx as u64, // Calculate sequence for each row.
                // Safety: This is a valid mutation.
                op_type: OpType::try_from(self.mutation.op_type).unwrap(),
                primary_key_encoding: self.primary_key_encoding,
            }
        })
    }

    /// Returns number of rows.
    pub fn num_rows(&self) -> usize {
        // Safety: rows is not None.
        self.mutation.rows.as_ref().unwrap().rows.len()
    }

    /// Returns if this container is empty
    pub fn is_empty(&self) -> bool {
        self.mutation.rows.is_none()
    }

    /// Return the max sequence in this container.
    ///
    /// When the mutation has no rows, the sequence is the same as the mutation sequence.
    pub fn max_sequence(&self) -> SequenceNumber {
        let mut sequence = self.mutation.sequence;
        let num_rows = self.mutation.rows.as_ref().unwrap().rows.len() as u64;
        sequence += num_rows;
        if num_rows > 0 {
            sequence -= 1;
        }

        sequence
    }
}

/// Returns the index in `rows.schema` of each column that [KeyValue] decodes for a region, with
/// the region column it is read as. Other columns of `rows` are never decoded. The encoded
/// primary key of sparse rows has no region column.
pub fn decoded_columns<'a>(
    metadata: &'a RegionMetadata,
    rows: &Rows,
    primary_key_encoding: PrimaryKeyEncoding,
) -> Vec<(usize, Option<&'a ColumnMetadata>)> {
    read_order(metadata, rows, primary_key_encoding)
        .columns
        .into_iter()
        .filter_map(|(index, region_column)| Some((index?, region_column)))
        .collect()
}

/// Key value view of a row.
///
/// A key value view divides primary key columns and field (value) columns.
/// Primary key columns have the same order as region's primary key. Field
/// columns are ordered by their position in the region schema (The same order
/// as users defined while creating the region).
#[derive(Debug, Clone, Copy)]
pub struct KeyValue<'a> {
    row: &'a Row,
    schema: &'a Vec<ColumnSchema>,
    helper: &'a SparseReadRowHelper,
    sequence: SequenceNumber,
    op_type: OpType,
    primary_key_encoding: PrimaryKeyEncoding,
}

impl KeyValue<'_> {
    /// Returns primary key encoding.
    pub fn primary_key_encoding(&self) -> PrimaryKeyEncoding {
        self.primary_key_encoding
    }

    /// Returns the partition key.
    pub fn partition_key(&self) -> u32 {
        // TODO(yingwen): refactor this code
        if self.primary_key_encoding == PrimaryKeyEncoding::Sparse {
            let Some(primary_key) = self.primary_keys().next() else {
                return 0;
            };
            let key = primary_key.try_into_binary().unwrap().unwrap();

            let mut deserializer = Deserializer::new(key);
            deserializer.advance(COLUMN_ID_ENCODE_SIZE);
            let field = SortField::new(ConcreteDataType::uint32_datatype());
            let table_id = field.deserialize(&mut deserializer).unwrap();
            table_id.as_value_ref().try_into_u32().unwrap().unwrap()
        } else {
            let Some(value) = self.primary_keys().next() else {
                return 0;
            };

            value.try_into_u32().unwrap().unwrap()
        }
    }

    /// Get primary key columns.
    pub fn primary_keys(&self) -> impl Iterator<Item = ValueRef<'_>> {
        self.helper.indices[..self.helper.num_primary_key_column]
            .iter()
            .map(|idx| match idx {
                Some(c) => decode_validated_value(&self.row.values[c.index], &self.schema[c.index]),
                None => ValueRef::Null,
            })
    }

    /// Get field columns.
    ///
    /// A value of a JSON2 v2 column is returned without its native type, which is inferred when
    /// it is first read. An object without entries is then typed as an empty object, not as null.
    pub fn fields(&self) -> impl Iterator<Item = ValueRef<'_>> {
        self.helper.indices[self.helper.num_primary_key_column + 1..]
            .iter()
            .map(|idx| match idx {
                Some(ColumnIndex { index, is_json2_v2 }) => {
                    let value = &self.row.values[*index];
                    if *is_json2_v2 && let Some(ValueData::JsonValue(json)) = &value.value_data {
                        let variant = api::helper::decode_json_variant(json);
                        return ValueRef::Json(Box::new(variant.into()));
                    }
                    decode_validated_value(value, &self.schema[*index])
                }
                None => ValueRef::Null,
            })
    }

    /// Get timestamp.
    pub fn timestamp(&self) -> ValueRef<'_> {
        // Timestamp is primitive, we clone it.
        let ts = self.helper.indices[self.helper.num_primary_key_column].unwrap();
        decode_validated_value(&self.row.values[ts.index], &self.schema[ts.index])
    }

    /// Returns the timestamp, or `None` if the row has no column for it. A row with a pre-encoded
    /// primary key can lack one, as such rows are not checked against the region schema.
    pub fn try_timestamp(&self) -> Option<ValueRef<'_>> {
        let ts = self.helper.indices[self.helper.num_primary_key_column]?;
        let value = self.row.values.get(ts.index)?;
        Some(decode_validated_value(value, &self.schema[ts.index]))
    }

    /// Get number of primary key columns.
    pub fn num_primary_keys(&self) -> usize {
        self.helper.num_primary_key_column
    }

    /// Get number of field columns.
    pub fn num_fields(&self) -> usize {
        self.helper.indices.len() - self.helper.num_primary_key_column - 1
    }

    /// Get sequence.
    pub fn sequence(&self) -> SequenceNumber {
        self.sequence
    }

    /// Get op type.
    pub fn op_type(&self) -> OpType {
        self.op_type
    }
}

/// Decodes a value of rows that mito2 already validated: `WriteRequest::new` converts every column
/// type, which checks its type extension, and decodes every list and struct value once, whatever
/// the primary key encoding. WAL replay gives each decoded column of entries written by older
/// releases the region column's type, and decodes their list and struct values once. Mutations
/// built from a bulk part (`BulkPart::to_mutation`) take each column type, with its extension, from
/// the region and each value from an array of that type.
fn decode_validated_value<'a>(value: &'a api::v1::Value, column: &'a ColumnSchema) -> ValueRef<'a> {
    api::helper::pb_value_to_value_ref(value, column.datatype_extension.as_ref()).expect(
        "values are validated by WriteRequest::new or WAL replay, or come from a region-typed bulk part",
    )
}

/// Where a column is in the rows and how [KeyValue] decodes it.
#[derive(Debug, Clone, Copy)]
struct ColumnIndex {
    /// Index in the schema and in the values of the rows.
    index: usize,
    /// Whether this is a field column with the JSON2 v2 layout. Its vector builders take the
    /// types of the paths they store from the type hints of the column and from the buffered
    /// values, and never read the type of a whole value.
    is_json2_v2: bool,
}

/// Helper to read rows in key, value order for sparse data.
#[derive(Debug)]
struct SparseReadRowHelper {
    /// Key and value column indices.
    ///
    /// `indices[..num_primary_key_column]` are primary key columns, `indices[num_primary_key_column]`
    /// is the timestamp column and remainings are field columns.
    indices: Vec<Option<ColumnIndex>>,
    /// Number of primary key columns.
    num_primary_key_column: usize,
}

impl SparseReadRowHelper {
    /// Creates a [SparseReadRowHelper] for specific `rows`.
    ///
    /// # Panics
    /// Time index column must exist.
    fn new(
        metadata: &RegionMetadata,
        rows: &Rows,
        primary_key_encoding: PrimaryKeyEncoding,
    ) -> SparseReadRowHelper {
        let order = read_order(metadata, rows, primary_key_encoding);
        let num_primary_key_column = order.num_primary_key_column;
        let indices = order
            .columns
            .into_iter()
            .enumerate()
            .map(|(position, (index, column))| {
                Some(ColumnIndex {
                    index: index?,
                    is_json2_v2: position > num_primary_key_column
                        && column.is_some_and(|c| c.column_schema.json2_v2_extension().is_some()),
                })
            })
            .collect();
        SparseReadRowHelper {
            indices,
            num_primary_key_column,
        }
    }
}

/// The order in which [KeyValue] reads the columns of `rows`.
struct ReadOrder<'a> {
    /// Index in `rows.schema` (if supplied) and region column (`None` for the encoded primary key
    /// of sparse rows) of each primary key column, then the timestamp, then each field column.
    columns: Vec<(Option<usize>, Option<&'a ColumnMetadata>)>,
    /// Number of primary key columns.
    num_primary_key_column: usize,
}

/// Returns the order in which [KeyValue] reads the columns of `rows` for a region.
///
/// # Panics
/// Time index column must exist.
fn read_order<'a>(
    metadata: &'a RegionMetadata,
    rows: &Rows,
    primary_key_encoding: PrimaryKeyEncoding,
) -> ReadOrder<'a> {
    let time_index = metadata.time_index_column();
    if primary_key_encoding == PrimaryKeyEncoding::Sparse {
        // A sparse row contains the encoded key, timestamp, and any supplied fields.
        // Use positional indices only when the region also has a single field.
        if rows.schema.len() == 3
            && metadata.column_metadatas.len() == metadata.primary_key.len() + 2
        {
            // Safety: the region has exactly one field column.
            let field = metadata.field_columns().next().unwrap();
            return ReadOrder {
                columns: vec![
                    (Some(0), None),
                    (Some(1), Some(time_index)),
                    (Some(2), Some(field)),
                ],
                num_primary_key_column: 1,
            };
        }

        let name_to_index = name_to_index(rows);
        let mut columns = Vec::with_capacity(metadata.field_columns().count() + 2);
        columns.push((Some(0), None));
        columns.push((Some(1), Some(time_index)));
        // Get index in request for each field column.
        columns.extend(metadata.field_columns().map(|column| {
            (
                name_to_index.get(&column.column_schema.name).copied(),
                Some(column),
            )
        }));
        return ReadOrder {
            columns,
            num_primary_key_column: 1,
        };
    }

    let name_to_index = name_to_index(rows);
    let mut columns = Vec::with_capacity(metadata.column_metadatas.len());
    // Get primary key indices.
    columns.extend(metadata.primary_key_columns().map(|column| {
        (
            name_to_index.get(&column.column_schema.name).copied(),
            Some(column),
        )
    }));
    // Get timestamp index.
    // Safety: time index must exist
    let ts_index = name_to_index.get(&time_index.column_schema.name).unwrap();
    columns.push((Some(*ts_index), Some(time_index)));
    // Get index in request for each field column.
    columns.extend(metadata.field_columns().map(|column| {
        (
            name_to_index.get(&column.column_schema.name).copied(),
            Some(column),
        )
    }));

    ReadOrder {
        columns,
        num_primary_key_column: metadata.primary_key.len(),
    }
}

fn name_to_index(rows: &Rows) -> HashMap<&String, usize> {
    rows.schema
        .iter()
        .enumerate()
        .map(|(index, col)| (&col.column_name, index))
        .collect()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use api::v1::json_object::Entry;
    use api::v1::{
        self, ColumnDataType, JsonList, JsonObject, JsonValue, SemanticType, json_value,
    };
    use datatypes::extension::json::{Json2ExtensionType, JsonMetadata};
    use datatypes::json::JsonSettings;
    use datatypes::types::json_type::JsonNativeType;
    use store_api::metadata::RegionMetadataBuilder;
    use store_api::storage::consts::PRIMARY_KEY_COLUMN_NAME;

    use super::*;
    use crate::test_util::{TestRegionMetadataBuilder, i64_value};

    const TS_NAME: &str = "ts";
    const START_SEQ: SequenceNumber = 100;

    /// Creates a region: `ts, k0, k1, ..., v0, v1, ...`
    fn new_region_metadata(num_tags: usize, num_fields: usize) -> RegionMetadata {
        TestRegionMetadataBuilder::default()
            .ts_name(TS_NAME)
            .num_tags(num_tags)
            .num_fields(num_fields)
            .build()
    }

    /// Creates rows `[ 0, 1, ..., n ] x num_rows`
    fn new_rows(column_names: &[&str], num_rows: usize) -> Rows {
        let mut rows = Vec::with_capacity(num_rows);
        for _ in 0..num_rows {
            // For simplicity, we use i64 for timestamp millisecond type. This violates the column schema
            // but it's acceptable for tests.
            let values: Vec<_> = (0..column_names.len())
                .map(|idx| i64_value(idx as i64))
                .collect();
            rows.push(Row { values });
        }

        let schema = column_names
            .iter()
            .map(|column_name| {
                let datatype = if *column_name == TS_NAME {
                    ColumnDataType::TimestampMillisecond as i32
                } else {
                    ColumnDataType::Int64 as i32
                };
                let semantic_type = if column_name.starts_with('k') {
                    SemanticType::Tag as i32
                } else if column_name.starts_with('v') {
                    SemanticType::Field as i32
                } else {
                    SemanticType::Timestamp as i32
                };
                v1::ColumnSchema {
                    column_name: column_name.to_string(),
                    datatype,
                    semantic_type,
                    ..Default::default()
                }
            })
            .collect();

        Rows { rows, schema }
    }

    fn new_mutation(column_names: &[&str], num_rows: usize) -> Mutation {
        let rows = new_rows(column_names, num_rows);
        Mutation {
            op_type: OpType::Put as i32,
            sequence: START_SEQ,
            rows: Some(rows),
            write_hint: None,
        }
    }

    fn check_key_values(
        kvs: &KeyValues,
        num_rows: usize,
        keys: &[Option<i64>],
        ts: i64,
        values: &[Option<i64>],
    ) {
        assert_eq!(num_rows, kvs.num_rows());
        let expect_ts = ValueRef::Int64(ts);
        for (expect_seq, kv) in (START_SEQ..).zip(kvs.iter()) {
            assert_eq!(expect_seq, kv.sequence());
            assert_eq!(OpType::Put, kv.op_type);
            assert_eq!(keys.len(), kv.num_primary_keys());
            assert_eq!(values.len(), kv.num_fields());

            assert_eq!(expect_ts, kv.timestamp());
            let expect_keys: Vec<_> = keys.iter().map(|k| ValueRef::from(*k)).collect();
            let actual_keys: Vec<_> = kv.primary_keys().collect();
            assert_eq!(expect_keys, actual_keys);
            let expect_values: Vec<_> = values.iter().map(|v| ValueRef::from(*v)).collect();
            let actual_values: Vec<_> = kv.fields().collect();
            assert_eq!(expect_values, actual_values);
        }
    }

    #[test]
    fn test_empty_key_values() {
        let meta = new_region_metadata(1, 1);
        let mutation = Mutation {
            op_type: OpType::Put as i32,
            sequence: 100,
            rows: None,
            write_hint: None,
        };
        let kvs = KeyValues::new(&meta, mutation);
        assert!(kvs.is_none());
    }

    #[test]
    fn test_ts_only() {
        let meta = new_region_metadata(0, 0);
        let mutation = new_mutation(&["ts"], 2);
        let kvs = KeyValues::new(&meta, mutation).unwrap();
        check_key_values(&kvs, 2, &[], 0, &[]);
    }

    #[test]
    fn test_no_field() {
        let meta = new_region_metadata(2, 0);
        // The value of each row:
        // k1=0, ts=1, k0=2,
        let mutation = new_mutation(&["k1", "ts", "k0"], 3);
        let kvs = KeyValues::new(&meta, mutation).unwrap();
        // KeyValues
        // keys: [k0=2, k1=0]
        // ts: 1,
        check_key_values(&kvs, 3, &[Some(2), Some(0)], 1, &[]);
    }

    #[test]
    fn test_no_tag() {
        let meta = new_region_metadata(0, 2);
        // The value of each row:
        // v1=0, v0=1, ts=2,
        let mutation = new_mutation(&["v1", "v0", "ts"], 3);
        let kvs = KeyValues::new(&meta, mutation).unwrap();
        // KeyValues (note that v0 is in front of v1 in region schema)
        // ts: 2,
        // fields: [v0=1, v1=0]
        check_key_values(&kvs, 3, &[], 2, &[Some(1), Some(0)]);
    }

    #[test]
    fn test_tag_field() {
        let meta = new_region_metadata(2, 2);
        // The value of each row:
        // k0=0, v0=1, ts=2, k1=3, v1=4,
        let mutation = new_mutation(&["k0", "v0", "ts", "k1", "v1"], 3);
        let kvs = KeyValues::new(&meta, mutation).unwrap();
        // KeyValues
        // keys: [k0=0, k1=3]
        // ts: 2,
        // fields: [v0=1, v1=4]
        check_key_values(&kvs, 3, &[Some(0), Some(3)], 2, &[Some(1), Some(4)]);
    }

    #[test]
    fn test_json2_v2_fields_skip_type_inference() {
        let json = |value| JsonValue { value: Some(value) };
        let array = |items| json(json_value::Value::Array(JsonList { items }));
        let object = |entries: Vec<(&str, Option<JsonValue>)>| {
            let entries = entries
                .into_iter()
                .map(|(key, value)| Entry {
                    key: key.to_string(),
                    value,
                })
                .collect();
            json(json_value::Value::Object(JsonObject { entries }))
        };
        let payloads = [
            object(vec![
                ("a", Some(json(json_value::Value::Int(1)))),
                // The last duplicate wins.
                ("a", Some(json(json_value::Value::Str("last".to_string())))),
                ("missing", None),
                (
                    "b",
                    Some(array(vec![
                        JsonValue::default(),
                        json(json_value::Value::Int(i64::MIN)),
                        json(json_value::Value::Uint(u64::MAX)),
                        json(json_value::Value::Float(-2.0)),
                        json(json_value::Value::Boolean(true)),
                        json(json_value::Value::Variant(vec![1, 2, 3])),
                    ])),
                ),
            ]),
            object(vec![("nested", Some(object(vec![("missing", None)])))]),
            object(vec![]),
        ]
        .map(|payload| v1::Value {
            value_data: Some(ValueData::JsonValue(payload)),
        });

        let explicit_only = JsonSettings::try_new(vec![], Some(0)).unwrap();
        let layouts = [
            (JsonMetadata::new(JsonSettings::new_v2()), false),
            (JsonMetadata::new(explicit_only), false),
            (JsonMetadata::new_v1(JsonSettings::default()), true),
        ];
        // Every field reads each payload once, and the fields of a row hold different payloads.
        let payload_index_of =
            |row_index: usize, field: usize| (row_index + field) % payloads.len();
        let sparse = Some(v1::WriteHint {
            primary_key_encoding: v1::PrimaryKeyEncoding::Sparse.into(),
        });
        for (layouts, column_names, write_hint) in [
            (&layouts[..], &["v2", "v0", TS_NAME, "v1"][..], None),
            // The fields of a sparse row are found by name.
            (
                &layouts[..],
                &[PRIMARY_KEY_COLUMN_NAME, TS_NAME, "v2", "v0", "v1"][..],
                sparse,
            ),
            // The only field of the region is found by position.
            (
                &layouts[..1],
                &[PRIMARY_KEY_COLUMN_NAME, TS_NAME, "v0"][..],
                sparse,
            ),
        ] {
            let mut region = new_region_metadata(0, layouts.len());
            for (column, (json_metadata, _)) in region.column_metadatas[1..].iter_mut().zip(layouts)
            {
                let schema = &mut column.column_schema;
                schema.data_type = ConcreteDataType::json2(JsonNativeType::object());
                schema
                    .with_extension_type(&Json2ExtensionType::new(Arc::new(json_metadata.clone())));
            }
            let region = RegionMetadataBuilder::from_existing(region)
                .build()
                .unwrap();

            let mut mutation = new_mutation(column_names, payloads.len());
            mutation.write_hint = write_hint;
            let rows = mutation.rows.as_mut().unwrap();
            for field in 0..layouts.len() {
                let name = format!("v{field}");
                let index = column_names.iter().position(|n| *n == name).unwrap();
                rows.schema[index].datatype = ColumnDataType::Json as i32;
                for (row_index, row) in rows.rows.iter_mut().enumerate() {
                    row.values[index] = payloads[payload_index_of(row_index, field)].clone();
                }
            }

            let kvs = KeyValues::new(&region, mutation).unwrap();
            for (row_index, kv) in kvs.iter().enumerate() {
                let fields: Vec<_> = kv.fields().collect();
                assert_eq!(layouts.len(), fields.len());
                for (field, (value, (_, infers_type))) in fields.iter().zip(layouts).enumerate() {
                    let payload_index = payload_index_of(row_index, field);
                    let typed =
                        api::helper::pb_value_to_value_ref(&payloads[payload_index], None).unwrap();
                    assert_eq!(typed, *value);
                    // Only the decoder that infers the type gives an object without entries the
                    // null type. The first payload has no such object.
                    assert_eq!(
                        *infers_type || payload_index == 0,
                        typed.data_type() == value.data_type(),
                        "{column_names:?}, field {field}"
                    );
                }
            }
        }
    }

    #[test]
    fn test_sparse_encoded_row_with_one_supplied_field() {
        for (num_fields, field, expected) in [
            (1, "v0", &[Some(2)][..]),
            (2, "v0", &[Some(2), None][..]),
            (2, "v1", &[None, Some(2)][..]),
        ] {
            let meta = new_region_metadata(2, num_fields);
            let mut mutation = new_mutation(&[PRIMARY_KEY_COLUMN_NAME, TS_NAME, field], 1);
            mutation.write_hint = Some(v1::WriteHint {
                primary_key_encoding: v1::PrimaryKeyEncoding::Sparse.into(),
            });
            let kvs = KeyValues::new(&meta, mutation).unwrap();
            check_key_values(&kvs, 1, &[Some(0)], 1, expected);
        }
    }

    #[test]
    fn test_sparse_field() {
        let meta = new_region_metadata(2, 2);
        // The value of each row:
        // k0=0, v0=1, ts=2, k1=3, (v1 will be null)
        let mutation = new_mutation(&["k0", "v0", "ts", "k1"], 3);
        let kvs = KeyValues::new(&meta, mutation).unwrap();
        // KeyValues
        // keys: [k0=0, k1=3]
        // ts: 2,
        // fields: [v0=1, v1=null]
        check_key_values(&kvs, 3, &[Some(0), Some(3)], 2, &[Some(1), None]);
    }

    #[test]
    fn test_sparse_tag_field() {
        let meta = new_region_metadata(2, 2);
        // The value of each row:
        // k0 = 0, v0=1, ts=2, (k1, v1 will be null)
        let mutation = new_mutation(&["k0", "v0", "ts"], 3);
        let kvs = KeyValues::new(&meta, mutation).unwrap();
        // KeyValues
        // keys: [k0=0, k1=null]
        // ts: 2,
        // fields: [v0=1, v1=null]
        check_key_values(&kvs, 3, &[Some(0), None], 2, &[Some(1), None]);
    }
}
