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

//! Static estimate of how many join-key buckets one build side needs.
//!
//! [`bucket_count`] turns a physical row-count upper bound, the build side
//! schema, the final aggregation, the number of time segments that will actually
//! run, and the frontend memory budget into a bucket count. `1` means the
//! plan stays whole.
//!
//! This is a static heuristic, not an upper bound: it models neither the
//! DataFusion memory accounting nor any datanode budget, it assumes a bucket
//! still scans the whole range of the time segments it runs in, and it ignores
//! key skew and many-to-many fanout.

use arrow::datatypes::{DataType, Schema};
use datafusion::physical_plan::aggregates::AggregateExec;

use crate::optimizer::time_range_chunk::MAX_SEGMENTS;

/// Fixed per-row overhead of a build side: the hash chain link, the entry index,
/// and the pointer keeping the row alive.
const PER_ROW_BYTES: u64 = 24;

/// Width charged for a column whose values are sized by the data.
const VARIABLE_WIDTH_BYTES: u64 = 16;

/// Bytes one retained sample state charges per retained row.
const SAMPLE_BYTES_PER_ROW: u64 = 8;

/// Number of buckets to run the aggregation in, `1` meaning no bucketing.
///
/// The build side is charged its arrow column widths plus [`PER_ROW_BYTES`] a
/// row and split over `segments`; the aggregate states that keep their input rows
/// use the larger input as a proxy for one-to-many output, without splitting
/// samples across time segments. Selective joins may retain fewer rows.
/// If the required buckets exceed the plan expansion limit, return `1`
/// instead of proposing fewer buckets than the estimate requires.
///
/// Returns `1` when either side has no row estimate, when the budget cannot be
/// halved, or when an aggregate expression cannot describe its state fields.
pub(super) fn bucket_count(
    build_rows: u64,
    probe_rows: u64,
    build_schema: &Schema,
    final_agg: &AggregateExec,
    segments: usize,
    budget_bytes: usize,
) -> usize {
    if build_rows == 0 || probe_rows == 0 || budget_bytes < 2 {
        return 1;
    }
    let Some(samples) = retained_samples(final_agg) else {
        return 1;
    };
    buckets(
        build_bytes(build_schema, build_rows),
        sample_bytes(samples, build_rows, probe_rows),
        segments,
        budget_bytes,
    )
}

/// Counts the aggregate state fields that keep one entry per aggregated row.
///
/// The group count a scalar state would need is not guessed here. A bounded list
/// state, such as the `approx_percentile_cont` centroids or a `sum(DISTINCT ..)`
/// set, is charged as retained rows too, which overestimates. `None` when an
/// aggregate expression cannot describe its state fields.
fn retained_samples(agg: &AggregateExec) -> Option<usize> {
    let mut samples = 0;
    for expr in agg.aggr_expr() {
        let fields = expr.state_fields().ok()?;
        samples += fields
            .iter()
            .filter(|field| keeps_rows(field.data_type()))
            .count();
    }
    Some(samples)
}

/// Whether a state keeps its input rows: the list states of `array_agg`,
/// `median`, and the exact `percentile_cont` do, the scalar states of `sum` and
/// `count` do not.
fn keeps_rows(data_type: &DataType) -> bool {
    data_type.is_list()
}

/// Estimated bytes the build side holds for `rows` rows: every column's arrow
/// width plus the per-row overhead, with [`VARIABLE_WIDTH_BYTES`] for the columns
/// whose values are sized by the data.
fn build_bytes(schema: &Schema, rows: u64) -> u64 {
    let row = schema
        .fields()
        .iter()
        .map(|field| {
            field
                .data_type()
                .primitive_width()
                .map_or(VARIABLE_WIDTH_BYTES, |width| width as u64)
        })
        .fold(PER_ROW_BYTES, u64::saturating_add);
    row.saturating_mul(rows)
}

/// A key unique on either side can match every row on the other side.
fn sample_bytes(samples: usize, build_rows: u64, probe_rows: u64) -> u64 {
    build_rows
        .max(probe_rows)
        .saturating_mul(SAMPLE_BYTES_PER_ROW)
        .saturating_mul(samples as u64)
}

/// Buckets that bring the per-bucket estimate under half of `budget_bytes`.
///
/// `build` is the whole build side, so it is split over `segments` first, while
/// `samples` is charged whole to every bucket.
fn buckets(build: u64, samples: u64, segments: usize, budget_bytes: usize) -> usize {
    let segments = segments.max(1);
    let target = (budget_bytes / 2) as u64;
    let per_bucket = build.div_ceil(segments as u64).saturating_add(samples);
    if target == 0 || per_bucket == 0 {
        return 1;
    }
    let required = per_bucket.div_ceil(target);
    if required > (MAX_SEGMENTS / segments) as u64 {
        return 1;
    }
    required as usize
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::datatypes::{Field, TimeUnit};

    use super::*;

    fn schema_of(columns: &[DataType]) -> Schema {
        Schema::new(
            columns
                .iter()
                .enumerate()
                .map(|(i, data_type)| Field::new(format!("c{i}"), data_type.clone(), true))
                .collect::<Vec<_>>(),
        )
    }

    /// Two `Int64` columns and one `Int32`: 20 arrow bytes a row.
    fn twenty_byte_schema() -> Schema {
        schema_of(&[DataType::Int64, DataType::Int64, DataType::Int32])
    }

    #[test]
    fn test_build_bytes_charge_arrow_width_and_a_hash_entry() {
        assert_eq!(build_bytes(&twenty_byte_schema(), 1_000_000), 44_000_000);
        let timestamp = schema_of(&[DataType::Timestamp(TimeUnit::Nanosecond, None)]);
        assert_eq!(build_bytes(&timestamp, 10), 320);
        let text = schema_of(&[DataType::Utf8]);
        assert_eq!(build_bytes(&text, 10), 400);
    }

    #[test]
    fn test_a_million_rows_fit_a_quarter_gibibyte() {
        let build = build_bytes(&twenty_byte_schema(), 1_000_000);
        for segments in [1, 2, 4] {
            assert_eq!(buckets(build, 0, segments, 256 << 20), 1, "{segments}");
        }
    }

    #[test]
    fn test_a_hundred_million_rows_over_four_segments_are_bucketed() {
        let build = build_bytes(&twenty_byte_schema(), 100_000_000);
        assert_eq!(build, 4_400_000_000);
        assert_eq!(buckets(build, 0, 4, 1 << 30), 3);
        assert_eq!(buckets(build, 0, 1, 1 << 30), 9);
    }

    #[test]
    fn one_to_many_samples_can_trigger_bucketing() {
        let build = build_bytes(&twenty_byte_schema(), 1_000_000);
        let samples = sample_bytes(1, 1_000_000, 20_000_000);
        assert_eq!(samples, 160_000_000);
        assert_eq!(sample_bytes(1, 20_000_000, 1_000_000), samples);
        assert_eq!(buckets(build, samples, 1, 256 << 20), 2);
        assert_eq!(buckets(build, 0, 1, 256 << 20), 1);
    }

    #[test]
    fn test_retained_samples_are_not_split_over_the_segments() {
        let build = build_bytes(&twenty_byte_schema(), 100_000_000);
        // 800 MB of one state's samples is already over the 512 MiB target.
        let samples = sample_bytes(1, 100_000_000, 100_000_000);
        assert_eq!(samples, 800_000_000);
        let counts = [1, 4, 64, 128].map(|segments| buckets(build, samples, segments, 1 << 30));
        assert_eq!(counts, [10, 4, 2, 2]);
    }

    #[test]
    fn test_oversized_plans_are_rejected_without_underbucketing() {
        assert_eq!(build_bytes(&twenty_byte_schema(), u64::MAX), u64::MAX);
        assert_eq!(sample_bytes(usize::MAX, u64::MAX, u64::MAX), u64::MAX);
        // Nothing to aim at, nothing to estimate, or every segment slot taken.
        assert_eq!(buckets(u64::MAX, u64::MAX, 1, 1), 1);
        assert_eq!(buckets(0, 0, 4, 1 << 30), 1);
        assert_eq!(buckets(0, 0, 0, 1 << 30), 1);
        assert_eq!(buckets(u64::MAX, 0, MAX_SEGMENTS, 1 << 30), 1);
        assert_eq!(buckets(u64::MAX, u64::MAX, 1, 1 << 30), 1);
        assert_eq!(buckets(u64::MAX, 0, 7, 1 << 30), 1);
        // With room for two buckets, never round a three-bucket estimate down.
        assert_eq!(buckets(0, 200, MAX_SEGMENTS / 2, 200), 2);
        assert_eq!(buckets(0, 201, MAX_SEGMENTS / 2, 200), 1);
    }

    #[test]
    fn test_only_list_states_keep_their_rows() {
        let item = Arc::new(Field::new("item", DataType::Float64, true));
        assert!(keeps_rows(&DataType::List(Arc::clone(&item))));
        assert!(keeps_rows(&DataType::LargeList(Arc::clone(&item))));
        assert!(keeps_rows(&DataType::FixedSizeList(Arc::clone(&item), 2)));
        assert!(!keeps_rows(&DataType::Int64));
        assert!(!keeps_rows(&DataType::Utf8));
        assert!(!keeps_rows(&DataType::Decimal128(38, 9)));
    }
}
