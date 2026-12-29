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

use std::collections::{BTreeSet, HashMap, HashSet};
use std::time::Duration;

use crate::data::export_v2::chunker::generate_chunks;
use crate::data::export_v2::detect::DirtyRegion;
use crate::data::export_v2::error::Result;
use crate::data::export_v2::incremental::{PendingChunk, PendingRun, TablesBySchema};
use crate::data::export_v2::manifest::{ChunkMeta, ChunkStatus, DataFormat, TimeRange};
use crate::data::export_v2::source_tables::{MergedTables, SourceTables, file_names};
use crate::data::path::data_dir_for_schema_chunk;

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

/// Extends the plan of a run when tables changed since their data was exported.
pub(crate) struct TableChanges<'a> {
    published: &'a [ChunkMeta],
    schemas: Vec<SchemaChanges<'a>>,
}

struct SchemaChanges<'a> {
    schema: &'a str,
    /// Tables that can have a data file, by the name of the file.
    files: HashMap<String, &'a str>,
    /// Tables whose exported data does not fit the DDL of the run.
    outdated: BTreeSet<&'a str>,
    /// Tables that the source has.
    source: BTreeSet<&'a str>,
    /// Tables that the source lacks and the DDL of the run keeps, with the name of
    /// their data file.
    dropped: Vec<(String, &'a str)>,
}

/// What table changes added to a plan.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Replanned {
    pub(crate) chunks: BTreeSet<u32>,
    /// The changed tables, or the data file if the DDL lacks its table.
    pub(crate) tables: BTreeSet<String>,
}

impl<'a> TableChanges<'a> {
    /// `merged` is the DDL of the run and `source` holds the current definitions.
    pub(crate) fn new(
        published: &'a [ChunkMeta],
        schemas: &'a [String],
        merged: &'a MergedTables,
        source: &'a SourceTables,
        snapshot_uri: &str,
        format: DataFormat,
    ) -> Result<Self> {
        let schemas = schemas
            .iter()
            .map(|schema| {
                let outdated = merged.outdated.get(schema).into_iter().flatten();
                let outdated: BTreeSet<_> = outdated.map(String::as_str).collect();
                let tables = merged.tables.exported(schema);
                let source = source.exported(schema);
                let dropped = tables.difference(&source).copied();
                let dropped = file_names(dropped, snapshot_uri, format)?;
                Ok(SchemaChanges {
                    schema,
                    dropped: dropped.into_iter().collect(),
                    files: file_names(tables.union(&outdated).copied(), snapshot_uri, format)?,
                    outdated,
                    source,
                })
            })
            .collect::<Result<_>>()?;
        Ok(Self { published, schemas })
    }

    /// Plans the outdated tables for each chunk that holds their data, whether the
    /// chunk is published or was exported by the pending run.
    pub(crate) fn replan(&self, run: &mut PendingRun, next_chunk_id: &mut u32) -> Replanned {
        let mut replanned = Replanned::default();
        for chunk in &mut run.chunks {
            if let Some(files) = &chunk.files {
                let lost = self.lost_tables(chunk, files);
                if lost.is_empty() {
                    let (tables, names) = self.outdated_data(chunk.id, files);
                    if !names.is_empty() {
                        chunk.carry_over_from = Some(chunk.id);
                        chunk.tables = Some(tables);
                        chunk.restart(next_chunk_id);
                        replanned.add(chunk.id, names);
                    }
                    continue;
                }
                chunk.restart(next_chunk_id);
                replanned.add(chunk.id, lost);
            }
            let (Some(source), Some(planned)) = (chunk.carry_over_from, &mut chunk.tables) else {
                continue;
            };
            let (tables, names) = match self.published(source) {
                Some(source) => self.outdated_data(source.id, &source.files),
                // The manifest does not list the files of an earlier export by this run.
                None => self.outdated_tables(),
            };
            for (schema, tables) in tables {
                planned.entry(schema).or_default().extend(tables);
            }
            if !names.is_empty() {
                replanned.add(chunk.id, names);
            }
        }

        let replaced: HashSet<_> = run.chunks.iter().flat_map(|c| c.replaces.clone()).collect();
        for chunk in self.published.iter().filter(|c| !replaced.contains(&c.id)) {
            let (tables, names) = self.outdated_data(chunk.id, &chunk.files);
            if names.is_empty() {
                continue;
            }
            replanned.add(*next_chunk_id, names);
            run.chunks.push(PendingChunk {
                id: *next_chunk_id,
                time_range: chunk.time_range.clone(),
                replaces: vec![chunk.id],
                carry_over_from: Some(chunk.id),
                tables: Some(tables),
                status: None,
                files: None,
            });
            *next_chunk_id += 1;
        }
        replanned
    }

    /// Returns the tables that were dropped before their outdated data was exported
    /// again. The run cannot be finished then, because its chunks would carry that
    /// data over.
    ///
    /// `published_outdated` holds the tables whose published data does not fit the
    /// DDL of the run.
    pub(crate) fn dropped_too_early(
        &self,
        run: &PendingRun,
        published_outdated: &TablesBySchema,
    ) -> BTreeSet<String> {
        let mut tables = BTreeSet::new();
        for chunk in run.chunks.iter().filter(|chunk| chunk.status.is_none()) {
            let from_this_run = chunk
                .carry_over_from
                .is_some_and(|source| self.published(source).is_none());
            tables.extend(
                self.dropped_in_source(chunk)
                    .filter_map(|(schema, _, table)| {
                        let outdated = published_outdated.get(schema);
                        (from_this_run || outdated.is_some_and(|tables| tables.contains(table)))
                            .then(|| format!("{schema}.{table}"))
                    }),
            );
        }
        tables
    }

    /// Returns the dropped tables that an exported chunk lacks although it should
    /// have carried them over. `COPY DATABASE` skips a table without an error if it
    /// was dropped after the run had read the definitions.
    fn lost_tables(&self, chunk: &PendingChunk, files: &[String]) -> BTreeSet<String> {
        self.dropped_in_source(chunk)
            .filter(|(schema, file, _)| {
                let path = data_dir_for_schema_chunk(schema, chunk.id) + file;
                files.binary_search(&path).is_err()
            })
            .map(|(schema, _, table)| format!("{schema}.{table}"))
            .collect()
    }

    /// Returns the schema, data file and name of the dropped tables whose data is in
    /// the chunk that `chunk` carries data over from.
    fn dropped_in_source<'b>(
        &'b self,
        chunk: &'b PendingChunk,
    ) -> impl Iterator<Item = (&'b str, &'b str, &'b str)> {
        let source = chunk.carry_over_from.map(|id| (id, self.published(id)));
        self.schemas
            .iter()
            .flat_map(|changes| {
                changes
                    .dropped
                    .iter()
                    .map(|(file, table)| (changes.schema, file.as_str(), *table))
            })
            .filter(move |(schema, file, table)| match source {
                Some((id, Some(published))) => {
                    let path = data_dir_for_schema_chunk(schema, id) + file;
                    published.files.binary_search(&path).is_ok()
                }
                // A chunk is only exported a second time for tables that it holds.
                Some((_, None)) => {
                    let tables = chunk.tables.as_ref().and_then(|tables| tables.get(*schema));
                    tables.is_some_and(|tables| tables.contains(*table))
                }
                None => false,
            })
    }

    /// Returns the outdated tables in the files of a chunk that can be exported
    /// again, and the names of all data that does not fit the DDL.
    fn outdated_data(&self, chunk_id: u32, files: &[String]) -> (TablesBySchema, BTreeSet<String>) {
        let mut tables = TablesBySchema::new();
        let mut names = BTreeSet::new();
        for changes in &self.schemas {
            let dir = data_dir_for_schema_chunk(changes.schema, chunk_id);
            for path in files {
                let Some(file) = path.strip_prefix(&dir) else {
                    continue;
                };
                match changes.files.get(file) {
                    Some(table) if changes.outdated.contains(table) => {
                        names.insert(format!("{}.{table}", changes.schema));
                        if changes.source.contains(table) {
                            let tables = tables.entry(changes.schema.to_string()).or_default();
                            tables.insert(table.to_string());
                        }
                    }
                    Some(_) => {}
                    // The table was created and dropped while the run exported it.
                    None => {
                        names.insert(path.clone());
                    }
                }
            }
        }
        (tables, names)
    }

    /// Returns all outdated tables that can be exported again.
    fn outdated_tables(&self) -> (TablesBySchema, BTreeSet<String>) {
        let tables = self.schemas.iter().filter_map(|changes| {
            let tables: BTreeSet<_> = changes
                .outdated
                .intersection(&changes.source)
                .map(ToString::to_string)
                .collect();
            (!tables.is_empty()).then(|| (changes.schema.to_string(), tables))
        });
        (tables.collect(), BTreeSet::new())
    }

    fn published(&self, id: u32) -> Option<&'a ChunkMeta> {
        self.published.iter().find(|chunk| chunk.id == id)
    }
}

impl Replanned {
    fn add(&mut self, chunk_id: u32, tables: BTreeSet<String>) {
        self.chunks.insert(chunk_id);
        self.tables.extend(tables);
    }
}

#[cfg(test)]
mod tests {
    use chrono::{DateTime, TimeZone, Utc};

    use super::*;
    use crate::data::export_v2::detect::{DirtyRange, DirtyReason};
    use crate::data::export_v2::incremental::DroppedColumns;
    use crate::data::export_v2::incremental::tests::{decode, sample_manifest};
    use crate::data::export_v2::source_tables::tests::tables;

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

    const CPU: &str = "CREATE TABLE cpu (ts TIMESTAMP TIME INDEX, val DOUBLE);";
    const CPU_CHANGED: &str = "CREATE TABLE cpu (ts TIMESTAMP TIME INDEX, val INT);";
    const LOG: &str = "CREATE TABLE log (ts TIMESTAMP TIME INDEX);";
    const LOG_CHANGED: &str = "CREATE TABLE log (ts2 TIMESTAMP TIME INDEX);";

    /// Chunks 1 to 3 hold tables cpu and log, except that chunk 2 lacks cpu.
    fn published_files() -> Vec<ChunkMeta> {
        [&["cpu", "log"][..], &["log"], &["cpu", "log"]]
            .into_iter()
            .zip(1..)
            .map(|(tables, id)| ChunkMeta {
                status: ChunkStatus::Completed,
                files: files(id, tables),
                ..ChunkMeta::new(id, range((id - 1, 0), (id, 0)))
            })
            .collect()
    }

    fn files(id: u32, tables: &[&str]) -> Vec<String> {
        tables
            .iter()
            .map(|table| format!("data/public/{id}/{table}.parquet"))
            .collect()
    }

    fn exported(mut chunk: PendingChunk, tables: &[&str]) -> PendingChunk {
        chunk.status = Some(ChunkStatus::Completed);
        chunk.files = Some(files(chunk.id, tables));
        chunk
    }

    fn run(chunks: Vec<PendingChunk>) -> PendingRun {
        PendingRun {
            range_end: at(4, 0),
            schema_id: 2,
            regions: Default::default(),
            dropped_columns: Default::default(),
            chunks,
        }
    }

    /// Adapts a run from the DDL `before` to that of the source. Returns what was
    /// planned and the tables that were dropped too early.
    fn update(
        run: &mut PendingRun,
        published: (&[ChunkMeta], &str),
        before: &str,
        source: &str,
    ) -> (Vec<u32>, Vec<String>, Vec<String>) {
        let schemas = ["public".to_string()];
        let none = DroppedColumns::new();
        let source = tables(source);
        let merged = tables(before).merge(&none, &source);
        let uri = "file:///tmp/snapshot";
        let changes = TableChanges::new(
            published.0,
            &schemas,
            &merged,
            &source,
            uri,
            DataFormat::Parquet,
        )
        .unwrap();
        let replanned = changes.replan(run, &mut 10);
        let outdated = tables(published.1).merge(&none, &merged.tables).outdated;
        let dropped = changes.dropped_too_early(run, &outdated);
        (
            replanned.chunks.into_iter().collect(),
            replanned.tables.into_iter().collect(),
            dropped.into_iter().collect(),
        )
    }

    fn sql(statements: &[&str]) -> String {
        statements.concat()
    }

    #[test]
    fn outdated_tables_are_planned_for_every_chunk_with_their_data() {
        let published = published_files();
        let before = sql(&[CPU, LOG]);
        let changed = sql(&[CPU_CHANGED, LOG]);
        let new = planned(5, range((3, 0), (4, 0)), None, None, &[]);
        let dirty = planned(4, range((0, 0), (1, 0)), Some(1), Some(1), &["log"]);

        // Before anything is exported.
        let mut plan = run(vec![dirty.clone(), new.clone()]);
        let (chunks, names, dropped) = update(&mut plan, (&published, &before), &before, &changed);
        assert_eq!((chunks, names), (vec![4, 10], vec!["public.cpu".into()]));
        assert!(dropped.is_empty());
        let replanned = planned(10, range((2, 0), (3, 0)), Some(3), Some(3), &["cpu"]);
        assert_eq!(
            plan.chunks,
            [
                planned(4, range((0, 0), (1, 0)), Some(1), Some(1), &["cpu", "log"]),
                new.clone(),
                replanned.clone(),
            ]
        );

        // After the chunks are exported, other data is taken from that export.
        let mut plan = run(vec![
            exported(dirty.clone(), &["cpu", "log"]),
            exported(new.clone(), &["log"]),
        ]);
        update(&mut plan, (&published, &before), &before, &changed);
        assert_eq!(
            plan.chunks,
            [
                planned(10, range((0, 0), (1, 0)), Some(1), Some(4), &["cpu"]),
                exported(new.clone(), &["log"]),
                PendingChunk {
                    id: 11,
                    ..replanned
                },
            ]
        );

        // The next change finds a chunk whose earlier export is not listed.
        plan.chunks.truncate(1);
        let published = &published[..1];
        let both = sql(&[CPU_CHANGED, LOG_CHANGED]);
        update(&mut plan, (published, &before), &changed, &both);
        assert_eq!(
            plan.chunks,
            [planned(
                10,
                range((0, 0), (1, 0)),
                Some(1),
                Some(4),
                &["cpu", "log"]
            )]
        );
    }

    #[test]
    fn data_without_a_table_is_left_out() {
        let published = published_files();
        let before = sql(&[CPU, LOG]);

        // A view took the name of the dropped table.
        let mut plan = run(Vec::new());
        let view = sql(&[LOG, "CREATE VIEW cpu AS SELECT 1;"]);
        let (_, names, dropped) = update(&mut plan, (&published, &before), &before, &view);
        assert_eq!(names, ["public.cpu"]);
        assert!(dropped.is_empty());
        let copy = |id, start, source| PendingChunk {
            tables: Some(TablesBySchema::new()),
            ..planned(
                id,
                range((start, 0), (start + 1, 0)),
                Some(source),
                Some(source),
                &[],
            )
        };
        assert_eq!(plan.chunks, [copy(10, 0, 1), copy(11, 2, 3)]);

        // A table was created and dropped during the run.
        let new = planned(5, range((3, 0), (4, 0)), None, None, &[]);
        let mut plan = run(vec![exported(new, &["cpu", "log", "tmp"])]);
        let (_, names, _) = update(&mut plan, (&published, &before), &before, &before);
        assert_eq!(names, ["data/public/5/tmp.parquet"]);
        assert_eq!(
            plan.chunks,
            [PendingChunk {
                replaces: Vec::new(),
                carry_over_from: Some(5),
                ..copy(10, 3, 0)
            }]
        );
    }

    #[test]
    fn dropped_tables_are_carried_over_if_their_data_fits() {
        let published = published_files();
        let before = sql(&[CPU, LOG]);
        let open = planned(4, range((2, 0), (4, 0)), Some(3), Some(3), &[]);

        // COPY DATABASE skipped the table, so the chunk is exported again.
        let mut plan = run(vec![exported(open.clone(), &["log"])]);
        let (_, names, dropped) = update(&mut plan, (&published, &before), &before, LOG);
        assert_eq!(names, ["public.cpu"]);
        assert!(dropped.is_empty());
        let again = PendingChunk {
            id: 10,
            ..open.clone()
        };
        assert_eq!(plan.chunks, [again]);

        // The data of the published chunk only fits the DDL before the change.
        let changed = sql(&[CPU_CHANGED, LOG]);
        let mut plan = run(vec![open.clone()]);
        let (_, _, dropped) = update(&mut plan, (&published, &before), &changed, LOG);
        assert_eq!(dropped, ["public.cpu"]);

        // So does the data of an earlier export by the run.
        let mut plan = run(vec![PendingChunk {
            carry_over_from: Some(4),
            ..planned(5, range((3, 0), (4, 0)), None, None, &["cpu"])
        }]);
        let (_, _, dropped) = update(&mut plan, (&[], ""), &changed, LOG);
        assert_eq!(dropped, ["public.cpu"]);

        // Exported chunks have the data already.
        let mut plan = run(vec![exported(open, &["cpu", "log"])]);
        let (chunks, _, dropped) = update(&mut plan, (&published, &before), &changed, LOG);
        assert!(chunks.is_empty() && dropped.is_empty());
    }
}
