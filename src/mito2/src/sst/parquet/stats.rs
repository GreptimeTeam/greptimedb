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
use datatypes::arrow::array::{ArrayRef, BooleanArray, UInt64Array};
use datatypes::arrow::compute::nullif;
use datatypes::data_type::{ConcreteDataType, DataType};
use parquet::file::metadata::RowGroupMetaData;
use store_api::metadata::RegionMetadataRef;
use store_api::storage::ColumnId;

use crate::sst::parquet::flat_format::FlatReadFormat;
use crate::sst::parquet::float_nan::FloatNans;
use crate::sst::parquet::format::StatValues;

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
    /// Row groups of the SST with NaN values, which its float min/max leave out.
    float_nans: Option<&'a FloatNans>,
    /// Index in the SST of the first row group in `row_groups`.
    first_row_group: usize,
}

impl<'a, T> RowGroupPruningStats<'a, T> {
    /// Creates a new statistics to prune specific `row_groups`, which are consecutive in the SST
    /// and start at index `first_row_group`.
    ///
    /// `float_nans` must come from the footer of the SST.
    pub(crate) fn new(
        row_groups: &'a [T],
        read_format: &'a FlatReadFormat,
        expected_metadata: Option<RegionMetadataRef>,
        skip_fields: bool,
        float_nans: Option<&'a FloatNans>,
        first_row_group: usize,
    ) -> Self {
        Self {
            row_groups,
            read_format,
            expected_metadata,
            skip_fields,
            float_nans,
            first_row_group,
        }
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

    /// Clears the min (`is_min`) or max `values` of row groups with NaN values outside of them.
    ///
    /// `values` are the raw stats of the SST, so the column is a float if it is one in the SST,
    /// whatever its expected type is. Returns `None` on failure so the row groups are kept.
    fn clear_unbounded_floats(
        &self,
        column_id: ColumnId,
        values: ArrayRef,
        is_min: bool,
    ) -> Option<ArrayRef> {
        let Some(float_nans) = self.float_nans else {
            return Some(values);
        };
        if !self.file_column_is_float(column_id) {
            return Some(values);
        }

        let num_row_groups = self.row_groups.len();
        let unbounded = if is_min {
            float_nans.unbounded_mins(column_id, self.first_row_group, num_row_groups)
        } else {
            float_nans.unbounded_maxes(column_id, self.first_row_group, num_row_groups)
        };
        match unbounded {
            Some(unbounded) => nullif(&values, &unbounded).ok(),
            None => Some(values),
        }
    }

    /// Returns whether the SST stores the column with `column_id` as a float.
    fn file_column_is_float(&self, column_id: ColumnId) -> bool {
        self.read_format
            .metadata()
            .column_by_id(column_id)
            .is_some_and(|column| column.column_schema.data_type.is_float())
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
        let column_id = self.column_id_to_prune(&column.name)?;
        match self.read_format.min_values(self.row_groups, column_id) {
            StatValues::Values(values) => {
                let values = self.clear_unbounded_floats(column_id, values, true)?;
                self.cast_stats_to_expected(column_id, values)
            }
            StatValues::NoColumn => self.compat_default_value(&column.name),
            StatValues::NoStats => None,
        }
    }

    fn max_values(&self, column: &Column) -> Option<ArrayRef> {
        let column_id = self.column_id_to_prune(&column.name)?;
        match self.read_format.max_values(self.row_groups, column_id) {
            StatValues::Values(values) => {
                let values = self.clear_unbounded_floats(column_id, values, false)?;
                self.cast_stats_to_expected(column_id, values)
            }
            StatValues::NoColumn => self.compat_default_value(&column.name),
            StatValues::NoStats => None,
        }
    }

    fn num_containers(&self) -> usize {
        self.row_groups.len()
    }

    fn null_counts(&self, column: &Column) -> Option<ArrayRef> {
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
    use datatypes::arrow::array::{
        Array, AsArray, BinaryDictionaryBuilder, Float64Array, Int64Array, RecordBatch,
        TimestampMicrosecondArray, TimestampMillisecondArray, UInt8Array, UInt64Array,
    };
    use datatypes::arrow::compute::cast;
    use datatypes::arrow::datatypes::{
        DataType as ArrowDataType, Float64Type, TimeUnit, UInt32Type,
    };
    use datatypes::prelude::{ConcreteDataType, Value};
    use datatypes::schema::{ColumnDefaultConstraint, ColumnSchema};
    use parquet::arrow::ArrowWriter;
    use parquet::basic::Type as PhysicalType;
    use parquet::file::metadata::{ColumnChunkMetaData, ParquetMetaData, RowGroupMetaData};
    use parquet::file::properties::WriterProperties;
    use parquet::file::statistics::Statistics;
    use parquet::schema::types::{SchemaDescriptor, Type};
    use store_api::codec::PrimaryKeyEncoding;
    use store_api::metadata::{
        ColumnMetadata, RegionMetadata, RegionMetadataBuilder, RegionMetadataRef,
    };
    use store_api::storage::RegionId;

    use super::*;
    use crate::read::read_columns::ReadColumns;
    use crate::sst::parquet::float_nan::FloatNanTracker;
    use crate::sst::{FlatSchemaOptions, to_flat_sst_arrow_schema};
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
        let stats = RowGroupPruningStats::new(
            &groups,
            &read_format,
            Some(file_metadata.clone()),
            false,
            None,
            0,
        );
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
        let stats =
            RowGroupPruningStats::new(&groups, &read_format, Some(expected), false, None, 0);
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
        let stats = RowGroupPruningStats::new(&groups, &read_format, None, false, None, 0);
        let min = stats.min_values(&column).unwrap();
        let min = min.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(1_000, min.value(0));

        // Same type: passthrough, no cast needed.
        let groups = [&row_group];
        let stats = RowGroupPruningStats::new(
            &groups,
            &read_format,
            Some(file_metadata.clone()),
            false,
            None,
            0,
        );
        let min = stats.min_values(&column).unwrap();
        let min = min.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(1_000, min.value(0));

        // Widened expected unit: rescaled, not reinterpreted.
        let expected = expected_metadata_us(&file_metadata);
        let groups = [&row_group];
        let stats =
            RowGroupPruningStats::new(&groups, &read_format, Some(expected), false, None, 0);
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

    const TAG_ID: ColumnId = 0;
    const FLOAT_ID: ColumnId = 1;
    const INT_ID: ColumnId = 2;

    /// Metadata of a region with a float tag, a float field and an int field.
    fn float_metadata() -> RegionMetadata {
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1, 1));
        for (column_id, name, data_type, semantic_type) in [
            (
                TAG_ID,
                "tag",
                ConcreteDataType::float64_datatype(),
                SemanticType::Tag,
            ),
            (
                FLOAT_ID,
                "float",
                ConcreteDataType::float64_datatype(),
                SemanticType::Field,
            ),
            (
                INT_ID,
                "int",
                ConcreteDataType::int64_datatype(),
                SemanticType::Field,
            ),
            (
                3,
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                SemanticType::Timestamp,
            ),
        ] {
            builder.push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    name,
                    data_type,
                    semantic_type != SemanticType::Timestamp,
                ),
                semantic_type,
                column_id,
            });
        }
        builder.primary_key(vec![TAG_ID]);
        builder.build().unwrap()
    }

    /// Writes a flat file with 3 row groups of 2 rows. In the float columns, row group 1 has a
    /// positive NaN and row group 2 has a negative NaN.
    fn write_float_file(metadata: &RegionMetadata) -> ParquetMetaData {
        let pos_nan = f64::from_bits(0x7ff8_0000_0000_0000);
        let neg_nan = f64::from_bits(0xfff8_0000_0000_0000);
        let mut primary_keys = BinaryDictionaryBuilder::<UInt32Type>::new();
        for _ in 0..6 {
            primary_keys.append(b"key").unwrap();
        }
        let schema = to_flat_sst_arrow_schema(metadata, &FlatSchemaOptions::default());
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Float64Array::from(vec![
                    1.0, 1.5, 2.0, pos_nan, neg_nan, 3.0,
                ])),
                Arc::new(Float64Array::from(vec![
                    1.0, 2.0, pos_nan, 3.0, 4.0, neg_nan,
                ])),
                Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5, 6])),
                Arc::new(TimestampMillisecondArray::from(vec![1, 2, 3, 4, 5, 6])),
                Arc::new(primary_keys.finish()),
                Arc::new(UInt64Array::from(vec![1; 6])),
                Arc::new(UInt8Array::from(vec![1; 6])),
            ],
        )
        .unwrap();

        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(2))
            .build();
        let mut tracker = FloatNanTracker::new(metadata, &schema, 2);
        let mut writer = ArrowWriter::try_new(Vec::new(), schema, Some(props)).unwrap();
        writer.write(&batch).unwrap();
        tracker.update(&batch);
        writer.append_key_value_metadata(tracker.into_key_value().unwrap());
        writer.close().unwrap()
    }

    /// Returns the min and max of a column as floats.
    fn float_bounds<T: Borrow<RowGroupMetaData>>(
        stats: &RowGroupPruningStats<'_, T>,
        column: &str,
    ) -> (Vec<Option<f64>>, Vec<Option<f64>>) {
        let column = Column::new_unqualified(column);
        let to_floats = |values: Option<ArrayRef>| {
            let values = cast(&values.unwrap(), &ArrowDataType::Float64).unwrap();
            values.as_primitive::<Float64Type>().iter().collect()
        };
        (
            to_floats(stats.min_values(&column)),
            to_floats(stats.max_values(&column)),
        )
    }

    #[test]
    fn test_float_nan_clears_exceeded_bounds() {
        let metadata = Arc::new(float_metadata());
        let parquet_meta = write_float_file(&metadata);
        let row_groups = parquet_meta.row_groups();
        let read_format = read_format_for(&metadata);
        let float_nans = FloatNans::from_metadata(&parquet_meta);
        let int_bounds = (
            vec![Some(1.0), Some(3.0), Some(5.0)],
            vec![Some(2.0), Some(4.0), Some(6.0)],
        );

        // Without the list, the statistics are used as they are and leave NaN out.
        let stats = RowGroupPruningStats::new(row_groups, &read_format, None, false, None, 0);
        assert_eq!(
            (
                vec![Some(1.0), Some(3.0), Some(4.0)],
                vec![Some(2.0), Some(3.0), Some(4.0)]
            ),
            float_bounds(&stats, "float")
        );

        // A positive NaN clears only the max and a negative NaN clears only the min.
        let stats = RowGroupPruningStats::new(
            row_groups,
            &read_format,
            None,
            false,
            float_nans.as_ref(),
            0,
        );
        assert_eq!(
            (
                vec![Some(1.0), Some(3.0), None],
                vec![Some(2.0), None, Some(4.0)]
            ),
            float_bounds(&stats, "float")
        );
        assert_eq!(
            (
                vec![Some(1.0), Some(2.0), None],
                vec![Some(1.5), None, Some(3.0)]
            ),
            float_bounds(&stats, "tag")
        );
        assert_eq!(int_bounds, float_bounds(&stats, "int"));

        // An unusable list clears the bounds of all float columns.
        let unknown = FloatNans::Unknown;
        let stats =
            RowGroupPruningStats::new(row_groups, &read_format, None, false, Some(&unknown), 0);
        for column in ["float", "tag"] {
            assert_eq!((vec![None; 3], vec![None; 3]), float_bounds(&stats, column));
        }
        assert_eq!(int_bounds, float_bounds(&stats, "int"));
    }

    /// The row groups to prune may start in the middle of the file.
    #[test]
    fn test_float_nan_first_row_group() {
        let metadata = Arc::new(float_metadata());
        let parquet_meta = write_float_file(&metadata);
        let read_format = read_format_for(&metadata);
        let float_nans = FloatNans::from_metadata(&parquet_meta);
        for (row_group, expected) in [
            (0, (Some(1.0), Some(2.0))),
            (1, (Some(3.0), None)),
            (2, (None, Some(4.0))),
        ] {
            let stats = RowGroupPruningStats::new(
                std::slice::from_ref(parquet_meta.row_group(row_group)),
                &read_format,
                None,
                false,
                float_nans.as_ref(),
                row_group,
            );
            let (min, max) = float_bounds(&stats, "float");
            assert_eq!(expected, (min[0], max[0]), "row group {row_group}");
        }
    }

    /// The column of the file decides whether its statistics may miss a NaN, no matter how the
    /// region was altered since.
    #[test]
    fn test_float_nan_after_alter() {
        let file_metadata = Arc::new(float_metadata());
        let parquet_meta = write_float_file(&file_metadata);
        let row_groups = parquet_meta.row_groups();
        let read_format = read_format_for(&file_metadata);
        let float_nans = FloatNans::from_metadata(&parquet_meta);
        let unknown = FloatNans::Unknown;
        // Returns the region metadata after replacing the column at `index`.
        let alter = |index: usize, column: ColumnMetadata| -> RegionMetadataRef {
            let mut builder = RegionMetadataBuilder::new(file_metadata.region_id);
            for (i, old) in file_metadata.column_metadatas.iter().enumerate() {
                builder.push_column_metadata(if i == index {
                    column.clone()
                } else {
                    old.clone()
                });
            }
            builder.primary_key(vec![TAG_ID]);
            Arc::new(builder.build().unwrap())
        };
        let field = |column_schema: ColumnSchema, column_id| ColumnMetadata {
            column_schema,
            semantic_type: SemanticType::Field,
            column_id,
        };
        let cleared = (
            vec![Some(1.0), Some(3.0), None],
            vec![Some(2.0), None, Some(4.0)],
        );

        // Renamed, or changed to another numeric type.
        for (name, data_type) in [
            ("renamed", ConcreteDataType::float64_datatype()),
            ("float", ConcreteDataType::float32_datatype()),
            ("float", ConcreteDataType::int64_datatype()),
        ] {
            let expected = alter(1, field(ColumnSchema::new(name, data_type, true), FLOAT_ID));
            let stats = RowGroupPruningStats::new(
                row_groups,
                &read_format,
                Some(expected),
                false,
                float_nans.as_ref(),
                0,
            );
            assert_eq!(cleared, float_bounds(&stats, name));
        }

        // The order changes, so there are no statistics at all.
        let string = ColumnSchema::new("float", ConcreteDataType::string_datatype(), true);
        let expected = alter(1, field(string, FLOAT_ID));
        let stats = RowGroupPruningStats::new(
            row_groups,
            &read_format,
            Some(expected),
            false,
            float_nans.as_ref(),
            0,
        );
        let column = Column::new_unqualified("float");
        assert!(stats.min_values(&column).is_none());
        assert!(stats.max_values(&column).is_none());

        // Dropped and added again with the same name: the file doesn't have the new column, so
        // its values are the default value.
        let added = ColumnSchema::new("float", ConcreteDataType::float64_datatype(), true)
            .with_default_constraint(Some(ColumnDefaultConstraint::Value(Value::from(7.0f64))))
            .unwrap();
        let expected = alter(1, field(added, 10));
        for float_nans in [float_nans.as_ref(), Some(&unknown)] {
            let stats = RowGroupPruningStats::new(
                row_groups,
                &read_format,
                Some(expected.clone()),
                false,
                float_nans,
                0,
            );
            assert_eq!(
                (vec![Some(7.0); 3], vec![Some(7.0); 3]),
                float_bounds(&stats, "float")
            );
        }

        // An int column of the file can't hold NaN even if the region reads it as a float.
        let float = ColumnSchema::new("int", ConcreteDataType::float64_datatype(), true);
        let expected = alter(2, field(float, INT_ID));
        let stats = RowGroupPruningStats::new(
            row_groups,
            &read_format,
            Some(expected),
            false,
            Some(&unknown),
            0,
        );
        assert_eq!(
            (
                vec![Some(1.0), Some(3.0), Some(5.0)],
                vec![Some(2.0), Some(4.0), Some(6.0)]
            ),
            float_bounds(&stats, "int")
        );
    }
}
