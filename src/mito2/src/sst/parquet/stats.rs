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

//! Statistics of parquet SSTs.

use std::borrow::Borrow;
use std::collections::HashSet;
use std::sync::Arc;

use api::v1::SemanticType;
use datafusion_common::pruning::PruningStatistics;
use datafusion_common::{Column, ScalarValue};
use datatypes::arrow::array::{
    ArrayRef, BooleanArray, Float32Array, Float64Array, UInt64Array, new_null_array,
};
use datatypes::arrow::datatypes::DataType as ArrowDataType;
use datatypes::data_type::{ConcreteDataType, DataType};
use parquet::file::metadata::{KeyValue, ParquetMetaData, RowGroupMetaData};
use parquet::file::statistics::Statistics;
use store_api::metadata::RegionMetadataRef;
use store_api::storage::ColumnId;

use crate::sst::parquet::JSON2_NAN_FREE_KEY;
use crate::sst::parquet::flat_format::FlatReadFormat;
use crate::sst::parquet::format::{StatValues, leaf_null_counts, leaf_values_by_type};
use crate::sst::parquet::json_leaf::{JsonFilterBinding, JsonLeafBindings};

/// Statistics for pruning row groups.
pub(crate) struct RowGroupPruningStats<'a, T> {
    /// Metadata of SST row groups.
    row_groups: &'a [T],
    /// Helper to read the SST.
    read_format: &'a FlatReadFormat,
    /// The metadata of the region.
    /// It contains the schema a query expects to read. If it is not None, we use it instead
    /// of the metadata in the SST to get the column id of a column as the SST may have
    /// different columns.
    expected_metadata: Option<RegionMetadataRef>,
    /// If true, skip columns with Field semantic type during pruning.
    skip_fields: bool,
    /// Optional file-local JSON2 leaf bindings to read leaf statistics.
    bindings: Option<&'a JsonLeafBindings>,
    /// Validated footer evidence indexed by the full file row-group order.
    json2_nan_free: Option<&'a [u8]>,
}

impl<'a, T: Borrow<RowGroupMetaData>> RowGroupPruningStats<'a, T> {
    /// Creates a new statistics to prune specific `row_groups`.
    pub(crate) fn new(
        row_groups: &'a [T],
        read_format: &'a FlatReadFormat,
        expected_metadata: Option<RegionMetadataRef>,
        skip_fields: bool,
    ) -> Self {
        Self {
            row_groups,
            read_format,
            expected_metadata,
            skip_fields,
            bindings: None,
            json2_nan_free: None,
        }
    }

    /// Attaches the file-local JSON2 leaf bindings of the pruning predicate.
    pub(crate) fn with_bindings(
        mut self,
        bindings: &'a JsonLeafBindings,
        parquet_meta: &'a ParquetMetaData,
    ) -> Self {
        let has_float = bindings.bindings().iter().any(|binding| {
            matches!(
                binding.leaf_type(),
                ArrowDataType::Float32 | ArrowDataType::Float64
            )
        });
        // The marker uses full-file positions, never positions within a reordered subset.
        if has_float
            && self.row_groups.len() == parquet_meta.num_row_groups()
            && self
                .row_groups
                .iter()
                .zip(parquet_meta.row_groups())
                .all(|(group, expected)| std::ptr::eq(group.borrow(), expected))
        {
            self.json2_nan_free = json2_nan_free_evidence(
                parquet_meta
                    .file_metadata()
                    .key_value_metadata()
                    .map(Vec::as_slice),
                parquet_meta.num_row_groups(),
            );
        }
        self.bindings = Some(bindings);
        self
    }

    /// Returns the binding for a rewritten internal column name.
    fn binding(&self, name: &str) -> Option<&JsonFilterBinding> {
        self.bindings?.by_name(name)
    }

    /// Returns the column id of specific column name if we need to read it.
    /// Prefers the column id in the expected metadata if it exists.
    /// Returns None if skip_fields is true and the column is a Field.
    fn column_id_to_prune(&self, name: &str) -> Option<ColumnId> {
        let metadata = self
            .expected_metadata
            .as_ref()
            .unwrap_or_else(|| self.read_format.metadata());
        let col = metadata.column_by_name(name)?;

        // Skip field columns when skip_fields is enabled
        if self.skip_fields && col.semantic_type == SemanticType::Field {
            return None;
        }

        Some(col.column_id)
    }

    /// Casts stats values to the expected data type when the SST stores the
    /// column with a different type (e.g. after `MODIFY COLUMN` changed the
    /// column type, including widening the time index unit). The pruning
    /// predicate is built against the expected schema, so raw file-typed
    /// stats would prune wrongly.
    ///
    /// Timestamp stats are raw integers: first reinterpret them in the file's
    /// type, then convert to the expected type. A single-step cast would
    /// reinterpret (not rescale) the value. Returns `None` on cast failure so
    /// the row group is kept (conservative).
    fn cast_stats_to_expected(&self, column_id: ColumnId, values: ArrayRef) -> Option<ArrayRef> {
        // Without expected metadata the file metadata is the expected one,
        // so there is nothing to cast toward.
        let Some(expected_metadata) = self.expected_metadata.as_ref() else {
            return Some(values);
        };
        let expected_col = expected_metadata.column_by_id(column_id)?;
        let file_col = self.read_format.metadata().column_by_id(column_id)?;
        if expected_col.column_schema.data_type == file_col.column_schema.data_type {
            return Some(values);
        }
        // Min/max stay valid bounds only if the cast keeps the order, e.g. 9 and 10 become
        // '9' and '10', but '10' < '9' as strings.
        if !cast_preserves_order(
            &file_col.column_schema.data_type,
            &expected_col.column_schema.data_type,
        ) {
            return None;
        }
        let file_arrow_type = file_col.column_schema.data_type.as_arrow_type();
        let expected_arrow_type = expected_col.column_schema.data_type.as_arrow_type();
        let values = if values.data_type() == &file_arrow_type {
            values
        } else {
            datatypes::arrow::compute::cast(&values, &file_arrow_type).ok()?
        };
        datatypes::arrow::compute::cast(&values, &expected_arrow_type).ok()
    }

    /// Returns whether the file's null counts still describe the values after
    /// the expected-schema cast.
    ///
    /// Safe casts preserve NULL, but casts such as string to integer turn
    /// non-NULL values into NULL when parsing fails. Those casts make the old
    /// null count unreliable, so pruning must treat the count as unknown.
    fn null_counts_are_exact(&self, column_id: ColumnId) -> bool {
        let Some(expected_metadata) = self.expected_metadata.as_ref() else {
            return true;
        };
        let Some(expected_column) = expected_metadata.column_by_id(column_id) else {
            return false;
        };
        let Some(file_column) = self.read_format.metadata().column_by_id(column_id) else {
            return false;
        };
        cast_never_introduces_null(
            &file_column.column_schema.data_type,
            &expected_column.column_schema.data_type,
        )
    }

    /// Returns the default value of all row groups for `column` according to the metadata.
    fn compat_default_value(&self, column: &str) -> Option<ArrayRef> {
        let metadata = self.expected_metadata.as_ref()?;
        let col_metadata = metadata.column_by_name(column)?;
        col_metadata
            .column_schema
            .create_default_vector(self.row_groups.len())
            .unwrap_or(None)
            .map(|vector| vector.to_arrow_array())
    }
}

impl<T: Borrow<RowGroupMetaData>> RowGroupPruningStats<'_, T> {
    /// Parquet min/max can omit NaNs, which participate in DataFusion's float ordering.
    fn json_leaf_values(&self, binding: &JsonFilterBinding, is_min: bool) -> Option<ArrayRef> {
        let data_type = binding.leaf_type();
        let leaf_index = binding.leaf_index()?;
        if matches!(data_type, ArrowDataType::Float32 | ArrowDataType::Float64)
            && self.json2_nan_free.is_none()
        {
            return Some(new_null_array(data_type, self.row_groups.len()));
        }
        match data_type {
            ArrowDataType::Float32 => Some(Arc::new(Float32Array::from_iter(
                self.row_groups.iter().enumerate().map(|(index, group)| {
                    if self.json2_nan_free?.get(index) != Some(&b'1') {
                        return None;
                    }
                    let Statistics::Float(stats) =
                        group.borrow().column(leaf_index).statistics()?
                    else {
                        return None;
                    };
                    let value = if is_min {
                        stats.min_opt()
                    } else {
                        stats.max_opt()
                    };
                    value.copied().filter(|value| !value.is_nan())
                }),
            ))),
            ArrowDataType::Float64 => Some(Arc::new(Float64Array::from_iter(
                self.row_groups.iter().enumerate().map(|(index, group)| {
                    if self.json2_nan_free?.get(index) != Some(&b'1') {
                        return None;
                    }
                    let Statistics::Double(stats) =
                        group.borrow().column(leaf_index).statistics()?
                    else {
                        return None;
                    };
                    let value = if is_min {
                        stats.min_opt()
                    } else {
                        stats.max_opt()
                    };
                    value.copied().filter(|value| !value.is_nan())
                }),
            ))),
            _ => leaf_values_by_type(self.row_groups, data_type, leaf_index, is_min),
        }
    }

    /// Returns the null count of all row groups for `column` according to the metadata.
    fn compat_null_count(&self, column: &str) -> Option<ArrayRef> {
        let metadata = self.expected_metadata.as_ref()?;
        let col_metadata = metadata.column_by_name(column)?;
        let value = col_metadata
            .column_schema
            .create_default()
            .unwrap_or(None)?;
        let values = self.row_groups.iter().map(|meta| {
            if value.is_null() {
                u64::try_from(meta.borrow().num_rows()).ok()
            } else {
                Some(0)
            }
        });
        Some(Arc::new(UInt64Array::from_iter(values)))
    }
}

impl<T: Borrow<RowGroupMetaData>> PruningStatistics for RowGroupPruningStats<'_, T> {
    fn min_values(&self, column: &Column) -> Option<ArrayRef> {
        if let Some(binding) = self.binding(&column.name) {
            return self.json_leaf_values(binding, true);
        }
        let column_id = self.column_id_to_prune(&column.name)?;
        match self.read_format.min_values(self.row_groups, column_id) {
            StatValues::Values(values) => self.cast_stats_to_expected(column_id, values),
            StatValues::NoColumn => self.compat_default_value(&column.name),
            StatValues::NoStats => None,
        }
    }

    fn max_values(&self, column: &Column) -> Option<ArrayRef> {
        if let Some(binding) = self.binding(&column.name) {
            return self.json_leaf_values(binding, false);
        }
        let column_id = self.column_id_to_prune(&column.name)?;
        match self.read_format.max_values(self.row_groups, column_id) {
            StatValues::Values(values) => self.cast_stats_to_expected(column_id, values),
            StatValues::NoColumn => self.compat_default_value(&column.name),
            StatValues::NoStats => None,
        }
    }

    fn num_containers(&self) -> usize {
        self.row_groups.len()
    }

    fn null_counts(&self, column: &Column) -> Option<ArrayRef> {
        if let Some(binding) = self.binding(&column.name) {
            return leaf_null_counts(self.row_groups, binding.leaf_index()?);
        }
        let column_id = self.column_id_to_prune(&column.name)?;
        match self.read_format.null_counts(self.row_groups, column_id) {
            // File null counts describe the file's values, not the values after
            // a lossy read-time cast. Keep them only when the cast cannot turn
            // a non-NULL value into NULL.
            StatValues::Values(values) => self.null_counts_are_exact(column_id).then_some(values),
            StatValues::NoColumn => self.compat_null_count(&column.name),
            StatValues::NoStats => None,
        }
    }

    fn row_counts(&self) -> Option<ArrayRef> {
        // TODO(LFC): Impl it.
        None
    }

    fn contained(&self, _column: &Column, _values: &HashSet<ScalarValue>) -> Option<BooleanArray> {
        // TODO(LFC): Impl it.
        None
    }
}

/// Validates the entire marker before trusting any of its row-group bits.
fn json2_nan_free_evidence(metadata: Option<&[KeyValue]>, groups: usize) -> Option<&[u8]> {
    let mut markers = metadata?
        .iter()
        .filter(|entry| entry.key == JSON2_NAN_FREE_KEY);
    let value = markers.next()?.value.as_deref()?.as_bytes();
    if markers.next().is_some()
        || value.len() != groups
        || !value.iter().all(|bit| matches!(bit, b'0' | b'1'))
    {
        return None;
    }
    Some(value)
}

/// Returns whether casting values from `from` to `to` keeps their order, so cast min/max
/// stats are still valid bounds.
fn cast_preserves_order(from: &ConcreteDataType, to: &ConcreteDataType) -> bool {
    let numeric = |data_type: &ConcreteDataType| data_type.is_numeric() || data_type.is_decimal();
    (numeric(from) && numeric(to)) || (from.is_timestamp() && to.is_timestamp())
}

/// Returns whether casting a non-NULL value from `from` to `to` is guaranteed
/// to stay non-NULL.
///
/// String parsing, integer narrowing, float-to-integer, and timestamp widening
/// can all produce NULL, so their old null counts must not be used for pruning.
/// Float narrowing, numeric-to-string, and timestamp narrowing preserve the
/// input null bitmap (overflow floats become `±inf`, not NULL).
fn cast_never_introduces_null(from: &ConcreteDataType, to: &ConcreteDataType) -> bool {
    if from == to || from.is_null() {
        return true;
    }

    // All numeric values fit in a float (possibly with rounding/inf), and
    // numeric formatting preserves the null bitmap.
    if from.is_numeric() && (to.is_float() || to.is_string()) {
        return true;
    }

    // Timestamp narrowing divides the value; widening can overflow i64.
    if from.is_timestamp() && to.is_timestamp() && !from.is_timestamp_unit_widening_to(to) {
        return true;
    }

    let Some((from_signed, from_bits)) = integer_width(from) else {
        return false;
    };
    let Some((to_signed, to_bits)) = integer_width(to) else {
        return false;
    };
    to_bits > from_bits && (to_signed || !from_signed)
}

fn integer_width(data_type: &ConcreteDataType) -> Option<(bool, u32)> {
    Some(match data_type {
        ConcreteDataType::Int8(_) => (true, 8),
        ConcreteDataType::Int16(_) => (true, 16),
        ConcreteDataType::Int32(_) => (true, 32),
        ConcreteDataType::Int64(_) => (true, 64),
        ConcreteDataType::UInt8(_) => (false, 8),
        ConcreteDataType::UInt16(_) => (false, 16),
        ConcreteDataType::UInt32(_) => (false, 32),
        ConcreteDataType::UInt64(_) => (false, 64),
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion_common::Column;
    use datatypes::arrow::array::{Array, Int64Array, TimestampMicrosecondArray, UInt64Array};
    use datatypes::arrow::datatypes::TimeUnit;
    use datatypes::prelude::ConcreteDataType;
    use parquet::basic::Type as PhysicalType;
    use parquet::file::metadata::{ColumnChunkMetaData, RowGroupMetaData};
    use parquet::file::statistics::Statistics;
    use parquet::schema::types::{SchemaDescriptor, Type};
    use store_api::codec::PrimaryKeyEncoding;
    use store_api::metadata::RegionMetadataRef;

    use super::*;
    use crate::read::read_columns::ReadColumns;
    use crate::test_util::sst_util::sst_region_metadata_with_encoding;

    /// Builds one row group whose `ts` column (the time index of the
    /// `sst_region_metadata_with_encoding` fixture) carries raw Int64
    /// statistics `ts_min..=ts_max`, like a real parquet file does.
    fn row_group_with_ts_stats(
        read_format: &FlatReadFormat,
        ts_min: i64,
        ts_max: i64,
    ) -> RowGroupMetaData {
        let ts_idx = read_format.arrow_schema().index_of("ts").unwrap();
        let fields: Vec<Arc<Type>> = read_format
            .arrow_schema()
            .fields()
            .iter()
            .map(|field| {
                Arc::new(
                    Type::primitive_type_builder(field.name(), PhysicalType::INT64)
                        .build()
                        .unwrap(),
                )
            })
            .collect();
        let schema_descr = Arc::new(SchemaDescriptor::new(Arc::new(
            Type::group_type_builder("schema")
                .with_fields(fields)
                .build()
                .unwrap(),
        )));
        let chunks: Vec<_> = (0..schema_descr.num_columns())
            .map(|i| {
                let mut builder = ColumnChunkMetaData::builder(schema_descr.column(i));
                if i == ts_idx {
                    builder = builder.set_statistics(Statistics::int64(
                        Some(ts_min),
                        Some(ts_max),
                        None,
                        Some(0),
                        true,
                    ));
                }
                builder.build().unwrap()
            })
            .collect();
        RowGroupMetaData::builder(schema_descr)
            .set_num_rows(10)
            .set_total_byte_size(0)
            .set_column_metadata(chunks)
            .build()
            .unwrap()
    }

    /// Builds one row group whose `field` column carries a raw INT64 null count.
    /// The fixture's `field_0` is UInt64, which Parquet stores as INT64.
    fn row_group_with_field_null_count(
        read_format: &FlatReadFormat,
        field: &str,
        null_count: u64,
    ) -> RowGroupMetaData {
        let field_idx = read_format.arrow_schema().index_of(field).unwrap();
        let fields: Vec<Arc<Type>> = read_format
            .arrow_schema()
            .fields()
            .iter()
            .map(|field| {
                Arc::new(
                    Type::primitive_type_builder(field.name(), PhysicalType::INT64)
                        .build()
                        .unwrap(),
                )
            })
            .collect();
        let schema_descr = Arc::new(SchemaDescriptor::new(Arc::new(
            Type::group_type_builder("schema")
                .with_fields(fields)
                .build()
                .unwrap(),
        )));
        let chunks: Vec<_> = (0..schema_descr.num_columns())
            .map(|i| {
                let mut builder = ColumnChunkMetaData::builder(schema_descr.column(i));
                if i == field_idx {
                    builder = builder.set_statistics(Statistics::int64(
                        None,
                        None,
                        None,
                        Some(null_count),
                        true,
                    ));
                }
                builder.build().unwrap()
            })
            .collect();
        RowGroupMetaData::builder(schema_descr)
            .set_num_rows(10)
            .set_total_byte_size(0)
            .set_column_metadata(chunks)
            .build()
            .unwrap()
    }

    /// The same region metadata but with the time index unit widened to
    /// microsecond, as the region looks after a widening alter.
    fn expected_metadata_us(file_metadata: &RegionMetadataRef) -> RegionMetadataRef {
        let mut expected = (**file_metadata).clone();
        for column in expected.column_metadatas.iter_mut() {
            if column.column_schema.name == "ts" {
                column.column_schema.data_type = ConcreteDataType::timestamp_microsecond_datatype();
            }
        }
        Arc::new(expected)
    }

    fn read_format_for(file_metadata: &RegionMetadataRef) -> FlatReadFormat {
        FlatReadFormat::new(
            file_metadata.clone(),
            ReadColumns::new([0, 1, 2, 3]),
            None,
            "test",
            false,
        )
        .unwrap()
    }

    #[test]
    fn test_json2_nan_free_evidence_requires_valid_unique_full_marker() {
        let kv = |value: Option<&str>| KeyValue {
            key: JSON2_NAN_FREE_KEY.to_string(),
            value: value.map(str::to_string),
        };
        assert_eq!(None, json2_nan_free_evidence(None, 3));
        assert_eq!(None, json2_nan_free_evidence(Some(&[]), 3));
        assert_eq!(None, json2_nan_free_evidence(Some(&[kv(None)]), 3));
        assert_eq!(None, json2_nan_free_evidence(Some(&[kv(Some("01"))]), 3));
        assert_eq!(None, json2_nan_free_evidence(Some(&[kv(Some("0111"))]), 3));
        assert_eq!(None, json2_nan_free_evidence(Some(&[kv(Some("01x"))]), 3));
        assert_eq!(None, json2_nan_free_evidence(Some(&[kv(Some("01é"))]), 3));
        assert_eq!(
            None,
            json2_nan_free_evidence(Some(&[kv(Some("011")), kv(Some("011"))]), 3)
        );
        let entries = [
            KeyValue {
                key: "unrelated".to_string(),
                value: Some("anything".to_string()),
            },
            kv(Some("011")),
        ];
        assert_eq!(
            Some(&b"011"[..]),
            json2_nan_free_evidence(Some(&entries), 3)
        );
    }

    #[test]
    fn test_json2_float_stats_use_evidence_for_each_full_file_group() {
        let metadata: RegionMetadataRef =
            Arc::new(sst_region_metadata_with_encoding(PrimaryKeyEncoding::Dense));
        let read_format = read_format_for(&metadata);
        for (data_type, physical_type) in [
            (ArrowDataType::Float32, PhysicalType::FLOAT),
            (ArrowDataType::Float64, PhysicalType::DOUBLE),
        ] {
            let field = Arc::new(
                Type::primitive_type_builder("f", physical_type)
                    .build()
                    .unwrap(),
            );
            let schema = Arc::new(SchemaDescriptor::new(Arc::new(
                Type::group_type_builder("schema")
                    .with_fields(vec![field])
                    .build()
                    .unwrap(),
            )));
            let groups = (0..3)
                .map(|group| {
                    let statistics = match data_type {
                        ArrowDataType::Float32 => {
                            let bound = if group == 2 { f32::NAN } else { 1.25 };
                            Statistics::float(Some(bound), Some(bound), None, Some(1), true)
                        }
                        ArrowDataType::Float64 => {
                            let bound = if group == 2 { f64::NAN } else { 1.25 };
                            Statistics::double(Some(bound), Some(bound), None, Some(1), true)
                        }
                        _ => unreachable!(),
                    };
                    let chunk = ColumnChunkMetaData::builder(schema.column(0))
                        .set_statistics(statistics)
                        .build()
                        .unwrap();
                    RowGroupMetaData::builder(schema.clone())
                        .set_num_rows(2)
                        .set_total_byte_size(0)
                        .set_column_metadata(vec![chunk])
                        .build()
                        .unwrap()
                })
                .collect::<Vec<_>>();
            let binding = JsonFilterBinding {
                synthetic_name: "f".to_string(),
                root_column_name: "j".to_string(),
                root_column_id: 0,
                path: vec!["f".to_string()],
                leaf_type: data_type.clone(),
                source: crate::sst::parquet::json_leaf::JsonFilterSource::Materialized {
                    leaf_index: 0,
                },
            };
            let mut stats = RowGroupPruningStats::new(&groups, &read_format, None, false);
            for evidence in [None, Some(&b"011"[..]), Some(&b"111"[..])] {
                stats.json2_nan_free = evidence;
                for is_min in [true, false] {
                    let values = stats.json_leaf_values(&binding, is_min).unwrap();
                    assert_eq!(&data_type, values.data_type());
                    assert_eq!(evidence != Some(&b"111"[..]), values.is_null(0));
                    assert_eq!(evidence.is_none(), values.is_null(1));
                    assert!(values.is_null(2));
                    match data_type {
                        ArrowDataType::Float32 => {
                            let values = values.as_any().downcast_ref::<Float32Array>().unwrap();
                            if evidence.is_some() {
                                assert_eq!(1.25, values.value(1));
                            }
                        }
                        ArrowDataType::Float64 => {
                            let values = values.as_any().downcast_ref::<Float64Array>().unwrap();
                            if evidence.is_some() {
                                assert_eq!(1.25, values.value(1));
                            }
                        }
                        _ => unreachable!(),
                    }
                }
                let nulls = leaf_null_counts(&groups, 0).unwrap();
                let nulls = nulls.as_any().downcast_ref::<UInt64Array>().unwrap();
                assert_eq!(
                    vec![Some(1), Some(1), Some(1)],
                    nulls.iter().collect::<Vec<_>>()
                );
            }
        }
    }

    #[test]
    fn test_cast_preserves_order() {
        let int64 = ConcreteDataType::int64_datatype();
        let float64 = ConcreteDataType::float64_datatype();
        let string = ConcreteDataType::string_datatype();
        assert!(cast_preserves_order(
            &ConcreteDataType::int32_datatype(),
            &int64
        ));
        assert!(cast_preserves_order(&int64, &float64));
        assert!(cast_preserves_order(
            &ConcreteDataType::timestamp_millisecond_datatype(),
            &ConcreteDataType::timestamp_microsecond_datatype()
        ));
        assert!(!cast_preserves_order(&int64, &string));
        assert!(!cast_preserves_order(&string, &int64));
        assert!(!cast_preserves_order(&float64, &string));
    }

    #[test]
    fn test_cast_never_introduces_null() {
        let int8 = ConcreteDataType::int8_datatype();
        let int16 = ConcreteDataType::int16_datatype();
        let int32 = ConcreteDataType::int32_datatype();
        let int64 = ConcreteDataType::int64_datatype();
        let uint8 = ConcreteDataType::uint8_datatype();
        let uint64 = ConcreteDataType::uint64_datatype();
        let float32 = ConcreteDataType::float32_datatype();
        let float64 = ConcreteDataType::float64_datatype();
        let string = ConcreteDataType::string_datatype();
        let ts_ms = ConcreteDataType::timestamp_millisecond_datatype();
        let ts_us = ConcreteDataType::timestamp_microsecond_datatype();

        assert!(cast_never_introduces_null(&int32, &int64));
        assert!(cast_never_introduces_null(&uint8, &int16));
        assert!(cast_never_introduces_null(&int64, &float64));
        assert!(cast_never_introduces_null(&float32, &float64));
        assert!(cast_never_introduces_null(&float64, &float32));
        assert!(cast_never_introduces_null(&int64, &int64));
        assert!(cast_never_introduces_null(&int64, &string));
        assert!(cast_never_introduces_null(&ts_us, &ts_ms));

        assert!(!cast_never_introduces_null(&int64, &int32));
        assert!(!cast_never_introduces_null(&uint64, &int64));
        assert!(!cast_never_introduces_null(&int8, &uint8));
        assert!(!cast_never_introduces_null(&string, &int64));
        assert!(!cast_never_introduces_null(&float64, &int64));
        assert!(!cast_never_introduces_null(&ts_ms, &ts_us));
    }

    /// A lossy expected-type cast makes the file's null count unreliable.
    #[test]
    fn test_null_counts_ignore_lossy_type_change() {
        let file_metadata: RegionMetadataRef =
            Arc::new(sst_region_metadata_with_encoding(PrimaryKeyEncoding::Dense));
        let read_format = read_format_for(&file_metadata);
        let row_group = row_group_with_field_null_count(&read_format, "field_0", 0);
        let column = Column::new_unqualified("field_0");
        let groups = [&row_group];

        // Same type: the raw Parquet count is exact.
        let stats =
            RowGroupPruningStats::new(&groups, &read_format, Some(file_metadata.clone()), false);
        let nulls = stats.null_counts(&column).unwrap();
        let nulls = nulls.as_any().downcast_ref::<UInt64Array>().unwrap();
        assert_eq!(0, nulls.value(0));

        // UInt64 -> Int64 is a narrowing change: values above i64::MAX read
        // back as NULL, so the old count cannot prune.
        let mut expected = (*file_metadata).clone();
        for column in &mut expected.column_metadatas {
            if column.column_schema.name == "field_0" {
                column.column_schema.data_type = ConcreteDataType::int64_datatype();
            }
        }
        let expected = Arc::new(expected);
        let stats = RowGroupPruningStats::new(&groups, &read_format, Some(expected), false);
        assert!(stats.null_counts(&column).is_none());
    }

    /// Timestamp stats are raw Int64 in the file's unit: when the expected
    /// type differs, they must be *rescaled* (1000ms -> 1_000_000us), not
    /// reinterpreted (1000us).
    #[test]
    fn test_row_group_stats_cast_to_expected_unit() {
        let file_metadata: RegionMetadataRef =
            Arc::new(sst_region_metadata_with_encoding(PrimaryKeyEncoding::Dense));
        let read_format = read_format_for(&file_metadata);
        let row_group = row_group_with_ts_stats(&read_format, 1_000, 9_000);
        let column = Column::new_unqualified("ts");

        // No expected metadata: raw file stats pass through as Int64.
        let groups = [&row_group];
        let stats = RowGroupPruningStats::new(&groups, &read_format, None, false);
        let min = stats.min_values(&column).unwrap();
        let min = min.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(1_000, min.value(0));

        // Same type: passthrough, no cast needed.
        let groups = [&row_group];
        let stats =
            RowGroupPruningStats::new(&groups, &read_format, Some(file_metadata.clone()), false);
        let min = stats.min_values(&column).unwrap();
        let min = min.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(1_000, min.value(0));

        // Widened expected unit: rescaled, not reinterpreted.
        let expected = expected_metadata_us(&file_metadata);
        let groups = [&row_group];
        let stats = RowGroupPruningStats::new(&groups, &read_format, Some(expected), false);
        let min = stats.min_values(&column).unwrap();
        assert_eq!(
            datatypes::arrow::datatypes::DataType::Timestamp(TimeUnit::Microsecond, None),
            min.data_type().clone()
        );
        let min = min
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        assert_eq!(1_000_000, min.value(0));
        let max = stats.max_values(&column).unwrap();
        let max = max
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        assert_eq!(9_000_000, max.value(0));
    }
}
