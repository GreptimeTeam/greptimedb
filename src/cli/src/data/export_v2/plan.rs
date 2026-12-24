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

//! Plans the chunks that a run of an incremental snapshot exports.

use std::collections::HashMap;
use std::time::Duration;

use crate::data::export_v2::chunker::generate_chunks;
use crate::data::export_v2::detect::DirtyRegion;
use crate::data::export_v2::incremental::{PendingChunk, TablesBySchema};
use crate::data::export_v2::manifest::{ChunkMeta, ChunkStatus, TimeRange};

/// The chunks that a run exports.
#[derive(Debug, PartialEq, Eq)]
pub struct RunPlan {
    /// Planned chunks in time order.
    pub chunks: Vec<PendingChunk>,
    /// Next unused chunk id after the planned chunks.
    pub next_chunk_id: u32,
}

/// Plans a run that extends the snapshot to the end of `time_range`.
///
/// `published` holds the chunks of the previous run, which cover the chunk grid
/// from the same start. The run exports
/// - all tables for the chunks that are new, or that the previous run cut short
///   at its end;
/// - the dirty tables for the other chunks that a dirty range touches.
pub fn plan_run(
    time_range: &TimeRange,
    window: Duration,
    published: &[ChunkMeta],
    next_chunk_id: u32,
    dirty: &[DirtyRegion],
) -> RunPlan {
    let published: HashMap<_, _> = published
        .iter()
        .map(|chunk| (chunk.time_range.start, chunk))
        .collect();
    let mut plan = RunPlan {
        chunks: Vec::new(),
        next_chunk_id,
    };
    for cell in generate_chunks(time_range, window) {
        let replaced = published.get(&cell.time_range.start);
        let tables = if replaced.is_some_and(|chunk| chunk.time_range == cell.time_range) {
            let tables = dirty_tables(dirty, &cell.time_range);
            if tables.is_empty() {
                continue;
            }
            Some(tables)
        } else {
            None
        };
        plan.chunks.push(PendingChunk {
            id: plan.next_chunk_id,
            time_range: cell.time_range,
            replaces: replaced.map(|chunk| chunk.id).into_iter().collect(),
            carry_over_from: replaced
                .filter(|chunk| chunk.status == ChunkStatus::Completed)
                .map(|chunk| chunk.id),
            tables,
            status: None,
            files: None,
        });
        plan.next_chunk_id += 1;
    }
    plan
}

/// Returns the tables with a dirty range that touches the chunk.
fn dirty_tables(dirty: &[DirtyRegion], chunk: &TimeRange) -> TablesBySchema {
    let mut tables = TablesBySchema::new();
    for region in dirty {
        if region.ranges.iter().any(|range| range.intersects(chunk)) {
            tables
                .entry(region.schema.clone())
                .or_default()
                .insert(region.table.clone());
        }
    }
    tables
}

#[cfg(test)]
mod tests {
    use chrono::{DateTime, TimeZone, Utc};

    use super::*;
    use crate::data::export_v2::detect::{DirtyRange, DirtyReason};
    use crate::data::export_v2::incremental::PendingRun;
    use crate::data::export_v2::incremental::tests::{decode, sample_manifest};

    const HOUR: Duration = Duration::from_secs(3600);

    fn at(hour: u32, minute: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 11, 1, hour, minute, 0).unwrap()
    }

    fn range(start: (u32, u32), end: (u32, u32)) -> TimeRange {
        TimeRange::new(Some(at(start.0, start.1)), Some(at(end.0, end.1)))
    }

    /// Chunks 1 to 3 cover 00:00 to 02:30. Chunk 1 holds no data.
    fn published() -> Vec<ChunkMeta> {
        decode(&sample_manifest()).unwrap().chunks
    }

    fn dirty(table: &str, min: DateTime<Utc>, max: DateTime<Utc>) -> DirtyRegion {
        DirtyRegion {
            schema: "public".to_string(),
            table: table.to_string(),
            reason: DirtyReason::Written,
            ranges: vec![DirtyRange {
                min: Some(min),
                max: Some(max),
            }],
        }
    }

    fn planned(
        id: u32,
        time_range: TimeRange,
        replaces: Option<u32>,
        carry_over_from: Option<u32>,
        tables: &[&str],
    ) -> PendingChunk {
        PendingChunk {
            id,
            time_range,
            replaces: replaces.into_iter().collect(),
            carry_over_from,
            tables: (!tables.is_empty()).then(|| {
                TablesBySchema::from([(
                    "public".to_string(),
                    tables.iter().map(ToString::to_string).collect(),
                )])
            }),
            status: None,
            files: None,
        }
    }

    #[test]
    fn first_run_exports_the_whole_range() {
        let files = [dirty("cpu", at(0, 10), at(0, 20))];
        let plan = plan_run(&range((0, 0), (2, 30)), HOUR, &[], 1, &files);
        assert_eq!(
            plan.chunks,
            [
                planned(1, range((0, 0), (1, 0)), None, None, &[]),
                planned(2, range((1, 0), (2, 0)), None, None, &[]),
                planned(3, range((2, 0), (2, 30)), None, None, &[]),
            ]
        );
        assert_eq!(plan.next_chunk_id, 4);
    }

    #[test]
    fn later_run_replaces_the_open_chunk_and_dirty_chunks() {
        let files = [
            dirty("cpu", at(0, 59), at(1, 0)),
            dirty("memory", at(1, 30), at(1, 40)),
            // Only touches chunks that are exported for all tables anyway.
            dirty("disk", at(2, 0), at(3, 30)),
        ];
        let plan = plan_run(&range((0, 0), (3, 15)), HOUR, &published(), 7, &files);
        assert_eq!(
            plan.chunks,
            [
                // Chunk 1 holds no data to carry over.
                planned(7, range((0, 0), (1, 0)), Some(1), None, &["cpu"]),
                planned(
                    8,
                    range((1, 0), (2, 0)),
                    Some(2),
                    Some(2),
                    &["cpu", "memory"]
                ),
                planned(9, range((2, 0), (3, 0)), Some(3), Some(3), &[]),
                planned(10, range((3, 0), (3, 15)), None, None, &[]),
            ]
        );
        assert_eq!(plan.next_chunk_id, 11);
    }

    #[test]
    fn run_without_new_data_only_extends_the_range() {
        // The previous end is on the grid, so there is no open chunk.
        let published = &published()[..2];
        let plan = plan_run(&range((0, 0), (2, 5)), HOUR, published, 7, &[]);
        assert_eq!(
            plan.chunks,
            [planned(7, range((2, 0), (2, 5)), None, None, &[])]
        );
    }

    #[test]
    fn run_with_the_same_end_exports_only_dirty_tables() {
        let end = range((0, 0), (2, 30));
        assert!(plan_run(&end, HOUR, &published(), 7, &[]).chunks.is_empty());

        // The open chunk is treated like the others, and the part of the dirty
        // range after the end is left to a later run.
        let files = [
            dirty("cpu", at(2, 10), at(5, 0)),
            dirty("memory", at(2, 30), at(5, 0)),
        ];
        assert_eq!(
            plan_run(&end, HOUR, &published(), 7, &files).chunks,
            [planned(
                7,
                range((2, 0), (2, 30)),
                Some(3),
                Some(3),
                &["cpu"]
            )]
        );
    }

    #[test]
    fn planned_run_is_a_valid_pending_run() {
        let mut manifest = decode(&sample_manifest()).unwrap();
        let state = manifest.incremental.as_mut().unwrap();
        let plan = plan_run(
            &range((0, 0), (3, 15)),
            HOUR,
            &manifest.chunks,
            state.next_chunk_id,
            &[dirty("cpu", at(0, 10), at(1, 10))],
        );
        state.next_chunk_id = plan.next_chunk_id;
        state.pending = Some(PendingRun {
            range_end: at(3, 15),
            schema_id: 42,
            regions: Default::default(),
            dropped_columns: Default::default(),
            chunks: plan.chunks,
        });
        manifest.validate_layout().unwrap();
    }
}
