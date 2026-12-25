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

//! Records which row groups of a parquet file hold NaN values in float columns.
//!
//! Parquet writers leave NaN out of the min/max statistics of a column chunk, but filters
//! compare floats in total order: a positive NaN is above and a negative NaN is below every
//! other value. The max of a row group with a positive NaN and the min of a row group with a
//! negative NaN are therefore not bounds of its values and must not be used to prune it.
//!
//! Writers find these row groups with a [FloatNanTracker] and list them in the file footer.
//! Readers load the list as [FloatNans].

use std::collections::BTreeMap;
use std::ops::Range;

use common_telemetry::warn;
use datafusion_common::ScalarValue;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_expr::Expr;
use datatypes::arrow::array::{Array, AsArray, BooleanArray, PrimitiveArray};
use datatypes::arrow::datatypes::{ArrowPrimitiveType, DataType, Float32Type, Float64Type, Schema};
use datatypes::arrow::record_batch::RecordBatch;
use parquet::file::metadata::{KeyValue, ParquetMetaData};
use serde::{Deserialize, Serialize};
use serde_with::rust::maps_duplicate_key_is_error;
use store_api::metadata::RegionMetadata;
use store_api::storage::ColumnId;

/// Returns a string that identifies `expr` in a cache key.
///
/// `text` is the expression printed with `Debug` or `Display`. Both print every NaN
/// literal as `NaN`, so filters that differ only in the sign or payload of a NaN
/// literal get the same text. The bits of every float literal are appended to tell
/// them apart, including float values inside dictionary and run-end encoded literals.
pub(crate) fn expr_cache_key(expr: &Expr, text: String) -> String {
    let mut bits = String::new();
    let _ = expr.apply(|expr| {
        if let Expr::Literal(value, _) = expr {
            append_scalar_float_bits(value, &mut bits);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    if bits.is_empty() {
        text
    } else {
        format!("{text} [float bits:{bits}]")
    }
}

/// Appends the bits of the float value in `value` to `bits`, if it holds one.
fn append_scalar_float_bits(value: &ScalarValue, bits: &mut String) {
    use std::fmt::Write;

    match value {
        ScalarValue::Float16(Some(v)) => {
            let _ = write!(bits, " {:04x}", v.to_bits());
        }
        ScalarValue::Float32(Some(v)) => {
            let _ = write!(bits, " {:08x}", v.to_bits());
        }
        ScalarValue::Float64(Some(v)) => {
            let _ = write!(bits, " {:016x}", v.to_bits());
        }
        ScalarValue::Dictionary(_, inner) | ScalarValue::RunEndEncoded(_, _, inner) => {
            append_scalar_float_bits(inner, bits);
        }
        _ => {}
    }
}

/// Footer key listing the row groups that hold NaN values in float columns.
///
/// The value is a JSON object such as
/// `{"v":1,"row_groups":3,"pos":{"4":[[0,1]]},"neg":{"5":[[2,2]]}}`:
///
/// - `v` is the format version. It changes when older readers can't ignore the difference.
/// - `row_groups` is the number of row groups in the file.
/// - `pos` maps the id of a column to the row groups where it has a positive NaN, as
///   `[first, last]` pairs of row group indexes, both inclusive.
/// - `neg` does the same for negative NaN.
///
/// Files without NaN don't have the key. Files written before the key was introduced don't have
/// it either, even if they hold NaN.
pub const PARQUET_FLOAT_NAN_ROW_GROUPS_KEY: &str = "greptime:float_nan_row_groups";

/// Version of the [PARQUET_FLOAT_NAN_ROW_GROUPS_KEY] format.
const FORMAT_VERSION: u32 = 1;

/// Indexes of the first and the last of consecutive row groups, both inclusive.
type RowGroupRun = (usize, usize);

/// Finds the row groups with NaN values while a file is written.
///
/// Row groups are cut every `row_group_rows` rows from the start of the file like the parquet
/// writers do; the last one may be shorter.
#[derive(Debug)]
pub struct FloatNanTracker {
    row_group_rows: usize,
    /// Number of finished row groups, which is also the index of the current one.
    finished_row_groups: usize,
    rows_in_current: usize,
    columns: Vec<FloatColumn>,
}

impl FloatNanTracker {
    /// Creates a tracker for a file of the region with `metadata` whose batches have the
    /// `schema`.
    pub fn new(metadata: &RegionMetadata, schema: &Schema, row_group_rows: usize) -> Self {
        let columns = schema
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, field)| matches!(field.data_type(), DataType::Float32 | DataType::Float64))
            .filter_map(|(index, field)| {
                let column = metadata.column_by_name(field.name())?;
                Some(FloatColumn {
                    index,
                    column_id: column.column_id,
                    pos: Vec::new(),
                    neg: Vec::new(),
                })
            })
            .collect();

        Self {
            row_group_rows: row_group_rows.max(1),
            finished_row_groups: 0,
            rows_in_current: 0,
            columns,
        }
    }

    /// Adds the next batch written to the file.
    pub fn update(&mut self, batch: &RecordBatch) {
        let mut offset = 0;
        while offset < batch.num_rows() {
            let len = (self.row_group_rows - self.rows_in_current).min(batch.num_rows() - offset);
            for column in &mut self.columns {
                let array = batch.column(column.index);
                column.scan(array, offset..offset + len, self.finished_row_groups);
            }
            self.rows_in_current += len;
            offset += len;
            if self.rows_in_current == self.row_group_rows {
                self.finished_row_groups += 1;
                self.rows_in_current = 0;
            }
        }
    }

    /// Returns the number of row groups that hold the rows added so far.
    pub fn row_group_count(&self) -> usize {
        self.finished_row_groups + usize::from(self.rows_in_current > 0)
    }

    /// Returns the footer entry, or `None` when the file has no NaN.
    pub fn into_key_value(self) -> Option<KeyValue> {
        let mut nans = NanRowGroups {
            version: FORMAT_VERSION,
            row_groups: self.row_group_count(),
            pos: BTreeMap::new(),
            neg: BTreeMap::new(),
        };
        for column in self.columns {
            if !column.pos.is_empty() {
                nans.pos.insert(column.column_id, column.pos);
            }
            if !column.neg.is_empty() {
                nans.neg.insert(column.column_id, column.neg);
            }
        }
        if nans.pos.is_empty() && nans.neg.is_empty() {
            return None;
        }

        // Readers treat a key without a value as [FloatNans::Unknown], so a file with NaN stays
        // safe to prune even if its row groups can't be listed.
        let value = serde_json::to_string(&nans).ok();
        Some(KeyValue::new(
            PARQUET_FLOAT_NAN_ROW_GROUPS_KEY.to_string(),
            value,
        ))
    }
}

/// A float column of the written batches and its row groups with NaN values.
#[derive(Debug)]
struct FloatColumn {
    /// Position of the column in the batches.
    index: usize,
    column_id: ColumnId,
    /// Row groups with a positive NaN.
    pos: Vec<RowGroupRun>,
    /// Row groups with a negative NaN.
    neg: Vec<RowGroupRun>,
}

impl FloatColumn {
    /// Scans the `rows` of `array`, which belong to `row_group`.
    fn scan(&mut self, array: &dyn Array, rows: Range<usize>, row_group: usize) {
        // The sign comes from the sign bit because every other comparison with NaN is false.
        if let Some(array) = array.as_primitive_opt::<Float32Type>() {
            self.scan_values(array, rows, row_group, f32::is_nan, |v| {
                v.to_bits() >> 31 == 1
            });
        } else if let Some(array) = array.as_primitive_opt::<Float64Type>() {
            self.scan_values(array, rows, row_group, f64::is_nan, |v| {
                v.to_bits() >> 63 == 1
            });
        } else {
            debug_assert!(false, "unexpected float column type {}", array.data_type());
        }
    }

    fn scan_values<T: ArrowPrimitiveType>(
        &mut self,
        array: &PrimitiveArray<T>,
        rows: Range<usize>,
        row_group: usize,
        is_nan: impl Fn(T::Native) -> bool,
        is_negative: impl Fn(T::Native) -> bool,
    ) {
        let mut has_pos = ends_with(&self.pos, row_group);
        let mut has_neg = ends_with(&self.neg, row_group);
        if has_pos && has_neg {
            return;
        }

        let first_row = rows.start;
        for (i, value) in array.values()[rows].iter().enumerate() {
            // The slot of a null may hold any value, including NaN.
            if !is_nan(*value) || array.is_null(first_row + i) {
                continue;
            }
            if is_negative(*value) {
                if !has_neg {
                    push_row_group(&mut self.neg, row_group);
                    has_neg = true;
                }
            } else if !has_pos {
                push_row_group(&mut self.pos, row_group);
                has_pos = true;
            }
            if has_pos && has_neg {
                return;
            }
        }
    }
}

/// Returns whether `row_group` is the last row group of `runs`.
fn ends_with(runs: &[RowGroupRun], row_group: usize) -> bool {
    runs.last().is_some_and(|(_, last)| *last == row_group)
}

/// Appends `row_group`, which must be above all row groups in `runs`.
fn push_row_group(runs: &mut Vec<RowGroupRun>, row_group: usize) {
    match runs.last_mut() {
        Some((_, last)) if *last + 1 == row_group => *last = row_group,
        _ => runs.push((row_group, row_group)),
    }
}

/// Content of [PARQUET_FLOAT_NAN_ROW_GROUPS_KEY].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct NanRowGroups {
    #[serde(rename = "v")]
    version: u32,
    row_groups: usize,
    #[serde(deserialize_with = "maps_duplicate_key_is_error::deserialize")]
    pos: BTreeMap<ColumnId, Vec<RowGroupRun>>,
    #[serde(deserialize_with = "maps_duplicate_key_is_error::deserialize")]
    neg: BTreeMap<ColumnId, Vec<RowGroupRun>>,
}

impl NanRowGroups {
    /// Parses the value of the footer key of a file with `num_row_groups` row groups.
    fn parse(value: Option<&str>, num_row_groups: usize) -> std::result::Result<Self, String> {
        let value = value.ok_or("missing value")?;
        let nans: Self = serde_json::from_str(value).map_err(|e| e.to_string())?;
        if nans.version != FORMAT_VERSION {
            return Err(format!("unsupported version {}", nans.version));
        }
        if nans.row_groups != num_row_groups {
            return Err(format!(
                "expected {num_row_groups} row groups, got {}",
                nans.row_groups
            ));
        }
        for runs in nans.pos.values().chain(nans.neg.values()) {
            let mut prev_last: Option<usize> = None;
            for (first, last) in runs {
                if first > last || *last >= num_row_groups {
                    return Err(format!("invalid row group range [{first},{last}]"));
                }
                // Writers merge neighboring row groups into one run, so runs are sorted
                // and separated by at least one row group.
                if prev_last.is_some_and(|prev| *first <= prev + 1) {
                    return Err(format!(
                        "unsorted or overlapping row group range [{first},{last}]"
                    ));
                }
                prev_last = Some(*last);
            }
        }
        Ok(nans)
    }
}

/// Row groups of a file whose float min/max statistics are not bounds of their values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum FloatNans {
    /// The footer lists the row groups with NaN.
    Known(NanRowGroups),
    /// The footer has a list that can't be used, so every row group may hold NaN.
    Unknown,
}

impl FloatNans {
    /// Loads the row groups with NaN from the footer of a file.
    ///
    /// Returns `None` if the footer doesn't have the [PARQUET_FLOAT_NAN_ROW_GROUPS_KEY]. The
    /// statistics of such a file are used as they are.
    pub(crate) fn from_metadata(parquet_meta: &ParquetMetaData) -> Option<Self> {
        let mut entries = parquet_meta
            .file_metadata()
            .key_value_metadata()?
            .iter()
            .filter(|kv| kv.key == PARQUET_FLOAT_NAN_ROW_GROUPS_KEY);
        let entry = entries.next()?;
        let nans = if entries.next().is_some() {
            Err("duplicate key".to_string())
        } else {
            NanRowGroups::parse(entry.value.as_deref(), parquet_meta.num_row_groups())
        };

        match nans {
            Ok(nans) => Some(Self::Known(nans)),
            Err(reason) => {
                warn!(
                    "Can't use {} of a parquet file, not pruning its float columns: {}",
                    PARQUET_FLOAT_NAN_ROW_GROUPS_KEY, reason
                );
                Some(Self::Unknown)
            }
        }
    }

    /// Returns which of the `len` row groups from `first_row_group` on may hold values below the
    /// min of the float column `column_id`, or `None` if all of their mins are bounds.
    pub(crate) fn unbounded_mins(
        &self,
        column_id: ColumnId,
        first_row_group: usize,
        len: usize,
    ) -> Option<BooleanArray> {
        match self {
            Self::Known(nans) => mask_row_groups(nans.neg.get(&column_id)?, first_row_group, len),
            Self::Unknown => Some(BooleanArray::from(vec![true; len])),
        }
    }

    /// Returns which of the `len` row groups from `first_row_group` on may hold values above the
    /// max of the float column `column_id`, or `None` if all of their maxes are bounds.
    pub(crate) fn unbounded_maxes(
        &self,
        column_id: ColumnId,
        first_row_group: usize,
        len: usize,
    ) -> Option<BooleanArray> {
        match self {
            Self::Known(nans) => mask_row_groups(nans.pos.get(&column_id)?, first_row_group, len),
            Self::Unknown => Some(BooleanArray::from(vec![true; len])),
        }
    }
}

/// Returns which of the `len` row groups from `first_row_group` on are in `runs`, or `None` if
/// none of them is.
fn mask_row_groups(
    runs: &[RowGroupRun],
    first_row_group: usize,
    len: usize,
) -> Option<BooleanArray> {
    let mut mask = vec![false; len];
    let mut has_match = false;
    // Runs are sorted and don't overlap, so skip the runs that end before the range.
    let first_run = runs.partition_point(|(_, last)| *last < first_row_group);
    for (first, last) in &runs[first_run..] {
        if *first >= first_row_group + len {
            break;
        }
        let start = (*first).max(first_row_group);
        let end = (*last + 1).min(first_row_group + len);
        if start < end {
            mask[start - first_row_group..end - first_row_group].fill(true);
            has_match = true;
        }
    }
    has_match.then(|| BooleanArray::from(mask))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use api::v1::SemanticType;
    use datatypes::arrow::array::{
        ArrayRef, Float32Array, Float64Array, Int64Array, StringArray, TimestampMillisecondArray,
    };
    use datatypes::arrow::buffer::{NullBuffer, ScalarBuffer};
    use datatypes::arrow::datatypes::Field;
    use datatypes::prelude::ConcreteDataType;
    use parquet::arrow::ArrowWriter;
    use parquet::file::properties::WriterProperties;
    use store_api::metadata::{ColumnMetadata, RegionMetadataBuilder};
    use store_api::storage::{ColumnSchema, RegionId};

    use super::*;

    const POS_F64: f64 = f64::from_bits(0x7ff8_0000_0000_0000);
    const NEG_F64: f64 = f64::from_bits(0xfff8_0000_0000_0000);
    /// Marks a stale series in Prometheus. It is a signaling NaN with a payload.
    const STALE_F64: f64 = f64::from_bits(0x7ff0_0000_0000_0002);
    const NEG_STALE_F64: f64 = f64::from_bits(0xfff0_0000_0000_0002);
    const POS_F32: f32 = f32::from_bits(0x7fc0_0000);
    const NEG_F32: f32 = f32::from_bits(0xffc0_0000);
    const POS_PAYLOAD_F32: f32 = f32::from_bits(0x7f80_0001);
    const NEG_PAYLOAD_F32: f32 = f32::from_bits(0xff80_0001);

    const TAG_ID: ColumnId = 1;
    const F32_ID: ColumnId = 7;
    const F64_ID: ColumnId = 12;

    /// Metadata of a region with a float tag, a float32, a float64 and an int64 field.
    fn region_metadata() -> RegionMetadata {
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1, 1));
        for (name, data_type, semantic_type, column_id) in [
            (
                "tag",
                ConcreteDataType::float64_datatype(),
                SemanticType::Tag,
                TAG_ID,
            ),
            (
                "f32",
                ConcreteDataType::float32_datatype(),
                SemanticType::Field,
                F32_ID,
            ),
            (
                "i64",
                ConcreteDataType::int64_datatype(),
                SemanticType::Field,
                9,
            ),
            (
                "f64",
                ConcreteDataType::float64_datatype(),
                SemanticType::Field,
                F64_ID,
            ),
            (
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                SemanticType::Timestamp,
                20,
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

    fn batch_of(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
        RecordBatch::try_from_iter_with_nullable(
            columns
                .into_iter()
                .map(|(name, array)| (name, array, true))
                .collect::<Vec<_>>(),
        )
        .unwrap()
    }

    fn f64_batch(values: &[f64]) -> RecordBatch {
        batch_of(vec![("f64", Arc::new(Float64Array::from(values.to_vec())))])
    }

    fn f32_batch(values: &[f32]) -> RecordBatch {
        batch_of(vec![("f32", Arc::new(Float32Array::from(values.to_vec())))])
    }

    /// Returns the footer value and the number of row groups for a file with `batches`.
    fn track(batches: &[RecordBatch], row_group_rows: usize) -> (Option<String>, usize) {
        let mut tracker =
            FloatNanTracker::new(&region_metadata(), batches[0].schema_ref(), row_group_rows);
        for batch in batches {
            tracker.update(batch);
        }
        let row_groups = tracker.row_group_count();
        let value = tracker.into_key_value().map(|kv| {
            assert_eq!(PARQUET_FLOAT_NAN_ROW_GROUPS_KEY, kv.key);
            kv.value.unwrap()
        });
        (value, row_groups)
    }

    /// Returns the metadata of a file with `num_row_groups` row groups and the given values of
    /// the footer key.
    fn parquet_meta(num_row_groups: usize, values: &[Option<&str>]) -> ParquetMetaData {
        let schema = Arc::new(Schema::new(vec![Field::new("i64", DataType::Int64, false)]));
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(1))
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), schema.clone(), Some(props)).unwrap();
        let array = Int64Array::from_iter_values(0..num_row_groups as i64);
        writer
            .write(&RecordBatch::try_new(schema, vec![Arc::new(array)]).unwrap())
            .unwrap();
        for value in values {
            writer.append_key_value_metadata(KeyValue::new(
                PARQUET_FLOAT_NAN_ROW_GROUPS_KEY.to_string(),
                value.map(ToString::to_string),
            ));
        }
        let metadata = writer.close().unwrap();
        assert_eq!(num_row_groups, metadata.num_row_groups());
        metadata
    }

    fn load(num_row_groups: usize, value: &str) -> Option<FloatNans> {
        FloatNans::from_metadata(&parquet_meta(num_row_groups, &[Some(value)]))
    }

    fn mask(array: Option<BooleanArray>) -> Option<Vec<bool>> {
        array.map(|array| array.iter().map(|v| v.unwrap()).collect())
    }

    #[test]
    fn test_float_nan_tracker_without_nan() {
        let batch = batch_of(vec![
            (
                "f32",
                Arc::new(Float32Array::from(vec![-0.0, f32::NEG_INFINITY, f32::MAX])),
            ),
            (
                "f64",
                Arc::new(Float64Array::from(vec![f64::INFINITY, -0.0, f64::MIN])),
            ),
        ]);
        assert_eq!((None, 2), track(&[batch], 2));
    }

    #[test]
    fn test_float_nan_tracker_does_not_allocate_without_nan() {
        let batch = f64_batch(&[1.0, -0.0, 3.0]);
        let mut tracker = FloatNanTracker::new(&region_metadata(), batch.schema_ref(), 2);
        for _ in 0..10 {
            tracker.update(&batch);
        }
        assert_eq!(15, tracker.row_group_count());
        assert_eq!(1, tracker.columns.len());
        assert_eq!(0, tracker.columns[0].pos.capacity());
        assert_eq!(0, tracker.columns[0].neg.capacity());
    }

    #[test]
    fn test_float_nan_tracker_separates_signs() {
        for pos in [POS_F64, STALE_F64] {
            let expected = r#"{"v":1,"row_groups":1,"pos":{"12":[[0,0]]},"neg":{}}"#;
            assert_eq!(
                (Some(expected.to_string()), 1),
                track(&[f64_batch(&[1.0, pos, 2.0])], 10)
            );
        }
        for neg in [NEG_F64, NEG_STALE_F64] {
            let expected = r#"{"v":1,"row_groups":1,"pos":{},"neg":{"12":[[0,0]]}}"#;
            assert_eq!(
                (Some(expected.to_string()), 1),
                track(&[f64_batch(&[1.0, neg, 2.0])], 10)
            );
        }
        for pos in [POS_F32, POS_PAYLOAD_F32] {
            let expected = r#"{"v":1,"row_groups":1,"pos":{"7":[[0,0]]},"neg":{}}"#;
            assert_eq!(
                (Some(expected.to_string()), 1),
                track(&[f32_batch(&[1.0, pos, 2.0])], 10)
            );
        }
        for neg in [NEG_F32, NEG_PAYLOAD_F32] {
            let expected = r#"{"v":1,"row_groups":1,"pos":{},"neg":{"7":[[0,0]]}}"#;
            assert_eq!(
                (Some(expected.to_string()), 1),
                track(&[f32_batch(&[1.0, neg, 2.0])], 10)
            );
        }
    }

    #[test]
    fn test_float_nan_tracker_both_signs_in_one_row_group() {
        let expected = r#"{"v":1,"row_groups":2,"pos":{"12":[[0,0]]},"neg":{"12":[[0,1]]}}"#;
        // Values after both signs were seen don't matter, and the next row group starts over.
        let values = [NEG_F64, NEG_F64, POS_F64, 1.0, POS_F64, NEG_F64];
        assert_eq!(
            (Some(expected.to_string()), 2),
            track(&[f64_batch(&values)], 5)
        );
    }

    /// Row groups are cut at the same rows no matter how the rows are split into batches.
    #[test]
    fn test_float_nan_tracker_row_group_boundaries() {
        // Row groups of 3 rows: NaN in groups 0, 1, 2, 4 and 6 (positive) and 3 (negative).
        let mut values = vec![1.0; 20];
        for row in [2, 3, 8, 12, 14, 19] {
            values[row] = POS_F64;
        }
        values[9] = NEG_F64;
        let expected =
            r#"{"v":1,"row_groups":7,"pos":{"12":[[0,2],[4,4],[6,6]]},"neg":{"12":[[3,3]]}}"#;

        for batch_rows in [1, 2, 3, 4, 7, 20] {
            let batches: Vec<_> = values.chunks(batch_rows).map(f64_batch).collect();
            assert_eq!(
                (Some(expected.to_string()), 7),
                track(&batches, 3),
                "batch_rows: {batch_rows}"
            );
        }

        // Sliced arrays start at a nonzero offset of their buffers.
        let batch = f64_batch(&values);
        let batches = [batch.slice(0, 5), batch.slice(5, 11), batch.slice(16, 4)];
        assert_eq!((Some(expected.to_string()), 7), track(&batches, 3));
    }

    #[test]
    fn test_float_nan_tracker_clamps_row_group_rows() {
        let expected = r#"{"v":1,"row_groups":3,"pos":{"12":[[1,1]]},"neg":{}}"#;
        assert_eq!(
            (Some(expected.to_string()), 3),
            track(&[f64_batch(&[1.0, POS_F64, 2.0])], 0)
        );
    }

    /// The buffer of a null slot may hold a NaN, which is not a value of the column.
    #[test]
    fn test_float_nan_tracker_ignores_null_slots() {
        let array = |valid: Vec<bool>| -> ArrayRef {
            Arc::new(Float64Array::new(
                ScalarBuffer::from(vec![1.0, POS_F64, NEG_F64, 2.0]),
                Some(NullBuffer::from(valid)),
            ))
        };

        let batch = batch_of(vec![("f64", array(vec![true, false, false, true]))]);
        assert_eq!((None, 2), track(&[batch], 2));

        let batch = batch_of(vec![("f64", array(vec![false, true, false, true]))]);
        let expected = r#"{"v":1,"row_groups":2,"pos":{"12":[[0,0]]},"neg":{}}"#;
        assert_eq!(
            (Some(expected.to_string()), 2),
            track(std::slice::from_ref(&batch), 2)
        );

        // The validity of a slice is relative to the slice.
        let expected = r#"{"v":1,"row_groups":1,"pos":{"12":[[0,0]]},"neg":{}}"#;
        assert_eq!(
            (Some(expected.to_string()), 1),
            track(&[batch.slice(1, 3)], 10)
        );
    }

    /// Fields and raw tags are tracked by column id. Columns that are not in the region or not
    /// floats are skipped.
    #[test]
    fn test_float_nan_tracker_resolves_columns() {
        let batch = batch_of(vec![
            ("tag", Arc::new(Float64Array::from(vec![1.0, NEG_F64]))),
            (
                "unknown",
                Arc::new(Float64Array::from(vec![POS_F64, POS_F64])),
            ),
            ("i64", Arc::new(Int64Array::from(vec![1, 2]))),
            ("f64", Arc::new(Float64Array::from(vec![1.0, 2.0]))),
            ("f32", Arc::new(Float32Array::from(vec![POS_F32, 2.0]))),
            (
                "ts",
                Arc::new(TimestampMillisecondArray::from(vec![1000, 2000])),
            ),
            ("__primary_key", Arc::new(StringArray::from(vec!["a", "b"]))),
        ]);
        let expected = r#"{"v":1,"row_groups":2,"pos":{"7":[[0,0]]},"neg":{"1":[[1,1]]}}"#;
        assert_eq!((Some(expected.to_string()), 2), track(&[batch], 1));
    }

    /// The tracker must agree with the row groups that the parquet writer cuts.
    #[test]
    fn test_float_nan_tracker_matches_parquet_writer() {
        for (batch_rows, row_group_rows) in [(1, 4), (4, 4), (5, 4), (11, 4), (3, 1), (7, 100)] {
            let batch = f64_batch(&vec![STALE_F64; batch_rows]);
            let props = WriterProperties::builder()
                .set_max_row_group_row_count(Some(row_group_rows))
                .build();
            let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
            let mut tracker =
                FloatNanTracker::new(&region_metadata(), batch.schema_ref(), row_group_rows);
            for _ in 0..3 {
                writer.write(&batch).unwrap();
                tracker.update(&batch);
            }
            let row_groups = tracker.row_group_count();
            writer.append_key_value_metadata(tracker.into_key_value().unwrap());
            let metadata = writer.close().unwrap();

            assert_eq!(metadata.num_row_groups(), row_groups);
            let nans = FloatNans::from_metadata(&metadata).unwrap();
            assert_eq!(
                Some(vec![true; row_groups]),
                mask(nans.unbounded_maxes(F64_ID, 0, row_groups))
            );
            assert_eq!(None, mask(nans.unbounded_mins(F64_ID, 0, row_groups)));
        }
    }

    #[test]
    fn test_float_nans_masks() {
        let value =
            r#"{"v":1,"row_groups":6,"pos":{"12":[[0,1],[4,4]]},"neg":{"12":[[5,5]],"7":[[2,3]]}}"#;
        let nans = load(6, value).unwrap();
        assert!(matches!(nans, FloatNans::Known(_)));

        assert_eq!(
            Some(vec![true, true, false, false, true, false]),
            mask(nans.unbounded_maxes(F64_ID, 0, 6))
        );
        assert_eq!(
            Some(vec![false, false, false, false, false, true]),
            mask(nans.unbounded_mins(F64_ID, 0, 6))
        );
        assert_eq!(None, mask(nans.unbounded_maxes(F32_ID, 0, 6)));
        assert_eq!(
            Some(vec![false, false, true, true, false, false]),
            mask(nans.unbounded_mins(F32_ID, 0, 6))
        );
        assert_eq!(None, mask(nans.unbounded_maxes(TAG_ID, 0, 6)));
        assert_eq!(None, mask(nans.unbounded_mins(TAG_ID, 0, 6)));

        // A part of the row groups.
        for row_group in 0..6 {
            let expected = [0, 1, 4].contains(&row_group).then(|| vec![true]);
            assert_eq!(expected, mask(nans.unbounded_maxes(F64_ID, row_group, 1)));
        }
        assert_eq!(
            Some(vec![true, false, false, true]),
            mask(nans.unbounded_maxes(F64_ID, 1, 4))
        );
        assert_eq!(None, mask(nans.unbounded_maxes(F64_ID, 2, 2)));
    }

    #[test]
    fn test_float_nans_missing_key() {
        assert_eq!(None, FloatNans::from_metadata(&parquet_meta(3, &[])));
    }

    #[test]
    fn test_float_nans_ignores_unknown_fields() {
        let value = r#"{"v":1,"row_groups":1,"pos":{},"neg":{},"extra":true}"#;
        assert!(matches!(load(1, value), Some(FloatNans::Known(_))));
    }

    /// A list that can't be used masks the statistics of all float columns.
    #[test]
    fn test_float_nans_unusable_value() {
        for value in [
            // Malformed.
            "",
            "not json",
            "[]",
            r#"{"v":1,"row_groups":3,"pos":{"12":[[0,0]]}"#,
            r#"{"v":1,"row_groups":3,"pos":{"12":[[0]]},"neg":{}}"#,
            r#"{"v":1,"row_groups":3,"pos":{"x":[[0,0]]},"neg":{}}"#,
            r#"{"v":1,"row_groups":3,"pos":{"12":[[-1,0]]},"neg":{}}"#,
            // Missing fields.
            r#"{"row_groups":3,"pos":{},"neg":{}}"#,
            r#"{"v":1,"pos":{},"neg":{}}"#,
            r#"{"v":1,"row_groups":3,"pos":{}}"#,
            // Unsupported version.
            r#"{"v":2,"row_groups":3,"pos":{"12":[[0,0]]},"neg":{}}"#,
            // Another number of row groups.
            r#"{"v":1,"row_groups":2,"pos":{"12":[[0,0]]},"neg":{}}"#,
            r#"{"v":1,"row_groups":4,"pos":{"12":[[0,0]]},"neg":{}}"#,
            // Invalid row group ranges.
            r#"{"v":1,"row_groups":3,"pos":{"12":[[0,3]]},"neg":{}}"#,
            r#"{"v":1,"row_groups":3,"pos":{},"neg":{"12":[[3,3]]}}"#,
            r#"{"v":1,"row_groups":3,"pos":{"12":[[2,1]]},"neg":{}}"#,
            // Unsorted, overlapping or neighboring runs.
            r#"{"v":1,"row_groups":3,"pos":{"12":[[2,2],[0,0]]},"neg":{}}"#,
            r#"{"v":1,"row_groups":3,"pos":{"12":[[0,1],[1,2]]},"neg":{}}"#,
            r#"{"v":1,"row_groups":3,"pos":{},"neg":{"12":[[0,0],[1,1]]}}"#,
            // Duplicate columns.
            r#"{"v":1,"row_groups":3,"pos":{"12":[[0,0]],"12":[[1,1]]},"neg":{}}"#,
        ] {
            let nans = load(3, value).unwrap();
            assert_eq!(FloatNans::Unknown, nans, "{value}");
            for column_id in [TAG_ID, F32_ID, F64_ID] {
                assert_eq!(
                    Some(vec![true; 3]),
                    mask(nans.unbounded_mins(column_id, 0, 3))
                );
                assert_eq!(
                    Some(vec![true; 3]),
                    mask(nans.unbounded_maxes(column_id, 0, 3))
                );
            }
        }
    }

    #[test]
    fn test_float_nans_key_without_value() {
        assert_eq!(
            Some(FloatNans::Unknown),
            FloatNans::from_metadata(&parquet_meta(3, &[None]))
        );
    }

    #[test]
    fn test_float_nans_duplicate_key() {
        let value = Some(r#"{"v":1,"row_groups":3,"pos":{"12":[[0,0]]},"neg":{}}"#);
        assert_eq!(
            Some(FloatNans::Unknown),
            FloatNans::from_metadata(&parquet_meta(3, &[value, value]))
        );
    }

    #[test]
    fn test_expr_cache_key_keeps_nan_sign_in_dictionary_literals() {
        use datafusion_expr::lit;

        let neg_nan = f64::from_bits(0xfff8_0000_0000_0000);
        let dict = |v: f64| {
            lit(ScalarValue::Dictionary(
                Box::new(DataType::Int32),
                Box::new(ScalarValue::Float64(Some(v))),
            ))
        };
        let pos = dict(f64::NAN);
        let neg = dict(neg_nan);
        assert_eq!(format!("{pos:?}"), format!("{neg:?}"));
        assert_ne!(
            expr_cache_key(&pos, format!("{pos:?}")),
            expr_cache_key(&neg, format!("{neg:?}"))
        );

        // Literals without floats keep their text.
        let plain = lit(1_i64);
        assert_eq!(
            format!("{plain:?}"),
            expr_cache_key(&plain, format!("{plain:?}"))
        );
    }
}
