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

//! Finds the data that was written since the last run of an incremental snapshot.
//!
//! Detection only reads system tables of the source over SQL.

use std::collections::{BTreeMap, HashMap};

use chrono::{DateTime, Utc};
use common_catalog::consts::{METRIC_ENGINE, MITO_ENGINE};
use common_telemetry::warn;
use futures::{StreamExt, TryStreamExt};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use snafu::{OptionExt, ResultExt, ensure};
use store_api::storage::RegionId;

use crate::data::export_v2::command::get_metric_physical_tables;
use crate::data::export_v2::error::{
    DetectionSnafu, EmptyResultSnafu, QuerySystemTableSnafu, Result, UnexpectedValueTypeSnafu,
};
use crate::data::export_v2::incremental::RegionState;
use crate::data::export_v2::manifest::TimeRange;
use crate::data::sql::escape_sql_literal;
use crate::database::DatabaseClient;

/// Number of tables whose files are listed at the same time.
const LIST_CONCURRENCY: usize = 8;

/// State of a region that its leader can write to.
const WRITABLE_LEADER: &str = "Leader(Writable)";

/// What detection found out about the regions in scope.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Detection {
    /// State to publish with the run, by region id. A region is absent when
    /// there is nothing to compare its files with in the next run.
    pub regions: BTreeMap<u64, RegionState>,
    /// Regions that hold files with data that may not be exported yet.
    pub dirty: Vec<DirtyRegion>,
}

/// A region with files whose data may not be exported yet.
#[derive(Debug, PartialEq, Eq)]
pub struct DirtyRegion {
    pub schema: String,
    /// Table of the region. A Metric physical table stands for all logical
    /// tables on it.
    pub table: String,
    pub reason: DirtyReason,
    pub ranges: Vec<DirtyRange>,
}

/// Why the files of a region have to be exported.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum DirtyReason {
    /// The files were written since the last run.
    Written,
    /// The table was renamed, so its data is exported under the new name.
    Renamed,
    /// `append_mode` changed, so rows that were hidden before are readable.
    AppendModeChanged,
}

/// A closed time range. `None` is unbounded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirtyRange {
    pub min: Option<DateTime<Utc>>,
    pub max: Option<DateTime<Utc>>,
}

impl DirtyRange {
    /// Returns whether the range shares a point with a half-open chunk range.
    pub fn intersects(&self, chunk: &TimeRange) -> bool {
        let starts_before_end = match (self.min, chunk.end) {
            (Some(min), Some(end)) => min < end,
            _ => true,
        };
        let ends_after_start = match (self.max, chunk.start) {
            (Some(max), Some(start)) => max >= start,
            _ => true,
        };
        starts_before_end && ends_after_start
    }
}

/// Finds the files of the given schemas that hold data written since the run
/// that recorded `previous`.
///
/// Fails when a region has no stable writable leader or uses the object store
/// WAL. A failed detection has no effect and can be repeated.
pub async fn detect(
    client: &DatabaseClient,
    schemas: &[String],
    previous: &BTreeMap<u64, RegionState>,
) -> Result<Detection> {
    let tables = tables_in_scope(client, schemas).await?;
    if tables.is_empty() {
        return Ok(Detection::default());
    }

    // The order matters. A file flushed after the first read has a sequence above
    // the flushed sequence recorded here, so the next run cannot miss it. The
    // second read shows whether the files were listed by the leader.
    let before = read_leaders(client, &tables).await?;
    let files = list_files(client, &tables).await?;
    let after = read_leaders(client, &tables).await?;
    let regions = read_regions(client, schemas, &tables).await?;

    evaluate(&tables, &regions, &before, &after, &files, previous)
}

/// A table with Mito regions of its own.
#[derive(Debug)]
struct Table {
    schema: String,
    name: String,
    is_metric_physical: bool,
}

type TableId = u32;

/// A leader row of `region_info`. Fields are in the order of the query.
#[derive(Debug, Clone, Deserialize)]
struct Leader {
    region_id: u64,
    state: String,
    node_id: Option<u64>,
    flushed_sequence: Option<u64>,
    region_options: String,
}

impl Leader {
    fn append_mode(&self) -> Result<bool> {
        serde_json::from_str::<Value>(&self.region_options)
            .ok()
            .and_then(|options| options["append_mode"].as_bool())
            .context(UnexpectedValueTypeSnafu)
    }

    fn uses_object_store_wal(&self) -> bool {
        serde_json::from_str::<Value>(&self.region_options)
            .is_ok_and(|options| options["wal_options"]["wal.provider"] == "object_store")
    }
}

type Leaders = HashMap<u64, Vec<Leader>>;

/// A row of `ssts_manifest`. Fields are in the order of the query.
#[derive(Debug, Clone, Deserialize)]
struct SstFile {
    region_id: u64,
    file_id: String,
    /// Bounds in nanoseconds, or `None` if they do not fit.
    min_ts: Option<i64>,
    max_ts: Option<i64>,
    sequence: Option<u64>,
    visible: bool,
    node_id: Option<u64>,
}

impl SstFile {
    fn is_above(&self, watermark: u64) -> bool {
        self.sequence.is_none_or(|sequence| sequence > watermark)
    }

    fn range(&self) -> DirtyRange {
        DirtyRange {
            min: self.min_ts.map(DateTime::from_timestamp_nanos),
            max: self.max_ts.map(DateTime::from_timestamp_nanos),
        }
    }
}

type Files = HashMap<u64, Vec<SstFile>>;

/// Returns the tables whose regions can be checked for new files.
async fn tables_in_scope(
    client: &DatabaseClient,
    schemas: &[String],
) -> Result<BTreeMap<TableId, Table>> {
    let mut tables = BTreeMap::new();
    for schema in schemas {
        let physical_tables = get_metric_physical_tables(client, client.catalog(), schema).await?;
        let rows: Vec<(String, TableId, String)> = query(
            client,
            "tables",
            &format!(
                "SELECT table_name, table_id, engine FROM information_schema.tables \
                 WHERE table_catalog = '{}' AND table_schema = '{}' \
                 AND table_type = 'BASE TABLE'",
                escape_sql_literal(client.catalog()),
                escape_sql_literal(schema)
            ),
        )
        .await?;
        for (name, id, engine) in rows {
            let is_metric_physical = engine == METRIC_ENGINE;
            if is_metric_physical && !physical_tables.contains(&name) {
                // A logical table is covered by the regions of its physical table.
                continue;
            }
            if !is_metric_physical && engine != MITO_ENGINE {
                warn!(
                    "Later runs do not detect changes to table {schema}.{name}, because it uses the {engine} engine"
                );
                continue;
            }
            tables.insert(
                id,
                Table {
                    schema: schema.clone(),
                    name,
                    is_metric_physical,
                },
            );
        }
    }
    Ok(tables)
}

async fn read_leaders(
    client: &DatabaseClient,
    tables: &BTreeMap<TableId, Table>,
) -> Result<Leaders> {
    let table_ids = tables
        .keys()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    let rows: Vec<Leader> = query(
        client,
        "region_info",
        &format!(
            "SELECT region_id, state, node_id, flushed_sequence, region_options \
             FROM information_schema.region_info \
             WHERE table_id IN ({table_ids}) AND role LIKE 'Leader%'"
        ),
    )
    .await?;

    let mut leaders = Leaders::new();
    for leader in rows {
        leaders.entry(leader.region_id).or_default().push(leader);
    }
    Ok(leaders)
}

async fn list_files(client: &DatabaseClient, tables: &BTreeMap<TableId, Table>) -> Result<Files> {
    let rows: Vec<Vec<SstFile>> = futures::stream::iter(tables.keys().copied())
        .map(|table_id| async move {
            query(
                client,
                "ssts_manifest",
                &format!(
                    "SELECT region_id, file_id, min_ts, max_ts, sequence, visible, node_id \
                     FROM information_schema.ssts_manifest WHERE table_id = {table_id}"
                ),
            )
            .await
        })
        .buffer_unordered(LIST_CONCURRENCY)
        .try_collect()
        .await?;

    let mut files = Files::new();
    for file in rows.into_iter().flatten() {
        files.entry(file.region_id).or_default().push(file);
    }
    Ok(files)
}

/// Returns the regions of the tables according to their routes.
async fn read_regions(
    client: &DatabaseClient,
    schemas: &[String],
    tables: &BTreeMap<TableId, Table>,
) -> Result<Vec<RegionId>> {
    let schemas = schemas
        .iter()
        .map(|schema| format!("'{}'", escape_sql_literal(schema)))
        .collect::<Vec<_>>()
        .join(", ");
    let rows: Vec<(u64,)> = query(
        client,
        "region_peers",
        &format!(
            "SELECT DISTINCT region_id FROM information_schema.region_peers \
             WHERE table_catalog = '{}' AND table_schema IN ({schemas})",
            escape_sql_literal(client.catalog())
        ),
    )
    .await?;
    Ok(rows
        .into_iter()
        .map(|(id,)| RegionId::from_u64(id))
        .filter(|id| tables.contains_key(&id.table_id()))
        .collect())
}

async fn query<T: DeserializeOwned>(
    client: &DatabaseClient,
    table: &'static str,
    sql: &str,
) -> Result<Vec<T>> {
    client
        .sql_in_public(sql)
        .await
        .context(QuerySystemTableSnafu { table })?
        .context(EmptyResultSnafu)?
        .into_iter()
        .map(|row| {
            serde_json::from_value(Value::Array(row))
                .ok()
                .context(UnexpectedValueTypeSnafu)
        })
        .collect()
}

/// Compares the listed files with the state of the previous run.
fn evaluate(
    tables: &BTreeMap<TableId, Table>,
    regions: &[RegionId],
    before: &Leaders,
    after: &Leaders,
    files: &Files,
    previous: &BTreeMap<u64, RegionState>,
) -> Result<Detection> {
    // Without its regions, later writes to a table would go unnoticed.
    for (id, table) in tables {
        ensure!(
            regions.iter().any(|region| region.table_id() == *id),
            DetectionSnafu {
                reason: format!("table {}.{} has no regions", table.schema, table.name),
            }
        );
    }

    let mut detection = Detection::default();
    for region in regions {
        let table = &tables[&region.table_id()];
        let leader = writable_leader(before, *region, table)?;
        let leader_after = writable_leader(after, *region, table)?;
        ensure!(
            leader.node_id == leader_after.node_id,
            DetectionSnafu {
                reason: format!(
                    "the leader of region {region} of table {}.{} moved",
                    table.schema, table.name
                ),
            }
        );

        let region_id = region.as_u64();
        let files: Vec<_> = files
            .get(&region_id)
            .into_iter()
            .flatten()
            .filter(|file| file.node_id == leader.node_id)
            .collect();
        let owner = (!table.is_metric_physical).then(|| (table.schema.clone(), table.name.clone()));
        let (schema, name) = owner.unzip();
        let append_mode = leader.append_mode()?;

        let mut stored = previous.get(&region_id);
        let mut reason = DirtyReason::Written;
        if let Some(state) = stored {
            if (&state.schema, &state.table) != (&schema, &name) {
                reason = DirtyReason::Renamed;
                stored = None;
            } else if state.append_mode != append_mode {
                reason = DirtyReason::AppendModeChanged;
                stored = None;
            }
        }

        // A region that is closed or reopening lists no files either, so an empty
        // listing must not advance the state.
        if files.is_empty() {
            if let Some(state) = stored {
                detection.regions.insert(region_id, state.clone());
            }
            continue;
        }

        let ranges: Vec<_> = files
            .iter()
            .filter(|file| {
                stored.is_none_or(|state| {
                    file.is_above(state.flushed_sequence)
                        && !state.known_files.contains(&file.file_id)
                })
            })
            .map(|file| file.range())
            .collect();
        if !ranges.is_empty() {
            detection.dirty.push(DirtyRegion {
                schema: table.schema.clone(),
                table: table.name.clone(),
                reason,
                ranges,
            });
        }

        let flushed_sequence = leader.flushed_sequence.unwrap_or(0);
        // A file that scans cannot see yet stays dirty for the next run.
        let known_files = files
            .iter()
            .filter(|file| file.visible && file.is_above(flushed_sequence))
            .map(|file| file.file_id.clone())
            .collect();
        detection.regions.insert(
            region_id,
            RegionState {
                schema,
                table: name,
                flushed_sequence,
                append_mode,
                known_files,
            },
        );
    }
    Ok(detection)
}

fn writable_leader<'a>(
    leaders: &'a Leaders,
    region: RegionId,
    table: &Table,
) -> Result<&'a Leader> {
    let problem = match leaders
        .get(&region.as_u64())
        .map(Vec::as_slice)
        .unwrap_or_default()
    {
        // After such a region moves to another node, replay can still add files at or
        // below the watermark, and `region_info` does not show whether it has finished.
        [leader] if leader.uses_object_store_wal() => {
            "uses the object store WAL, which incremental exports do not support".to_string()
        }
        [leader] if leader.state == WRITABLE_LEADER => return Ok(leader),
        [leader] => format!("is in state {}", leader.state),
        [] => "has no leader".to_string(),
        rows => format!("has {} leaders", rows.len()),
    };
    DetectionSnafu {
        reason: format!(
            "region {region} of table {}.{} {problem}",
            table.schema, table.name
        ),
    }
    .fail()
}

#[cfg(test)]
mod tests {
    use super::*;

    const REGION: RegionId = RegionId::new(1024, 0);

    /// One region of table `public.cpu` that is led by node 1.
    struct Source {
        tables: BTreeMap<TableId, Table>,
        before: Leaders,
        after: Leaders,
        files: Vec<SstFile>,
    }

    impl Source {
        fn new(flushed_sequence: Option<u64>, files: Vec<SstFile>) -> Self {
            let leaders = Leaders::from([(REGION.as_u64(), vec![leader(1, flushed_sequence)])]);
            Self {
                tables: BTreeMap::from([(
                    REGION.table_id(),
                    Table {
                        schema: "public".to_string(),
                        name: "cpu".to_string(),
                        is_metric_physical: false,
                    },
                )]),
                before: leaders.clone(),
                after: leaders,
                files,
            }
        }

        fn detect(&self, previous: Option<RegionState>) -> Result<Detection> {
            evaluate(
                &self.tables,
                &[REGION],
                &self.before,
                &self.after,
                &Files::from([(REGION.as_u64(), self.files.clone())]),
                &previous
                    .map(|state| (REGION.as_u64(), state))
                    .into_iter()
                    .collect(),
            )
        }
    }

    fn leader(node_id: u64, flushed_sequence: Option<u64>) -> Leader {
        Leader {
            region_id: REGION.as_u64(),
            state: WRITABLE_LEADER.to_string(),
            node_id: Some(node_id),
            flushed_sequence,
            region_options: r#"{"append_mode":false}"#.to_string(),
        }
    }

    /// A visible file whose name and time range are derived from `ts`.
    fn file(ts: i64, sequence: Option<u64>) -> SstFile {
        SstFile {
            region_id: REGION.as_u64(),
            file_id: ts.to_string(),
            min_ts: Some(ts),
            max_ts: Some(ts),
            sequence,
            visible: true,
            node_id: Some(1),
        }
    }

    fn state(flushed_sequence: u64, known_files: &[&str]) -> RegionState {
        RegionState {
            schema: Some("public".to_string()),
            table: Some("cpu".to_string()),
            flushed_sequence,
            append_mode: false,
            known_files: known_files.iter().map(ToString::to_string).collect(),
        }
    }

    /// Returns the reason and the timestamps of the only dirty region, if any.
    fn dirty(detection: &Detection) -> Option<(DirtyReason, Vec<i64>)> {
        assert!(detection.dirty.len() <= 1);
        detection.dirty.first().map(|region| {
            assert_eq!((&*region.schema, &*region.table), ("public", "cpu"));
            let timestamps = region
                .ranges
                .iter()
                .map(|range| range.min.unwrap().timestamp_nanos_opt().unwrap())
                .collect();
            (region.reason, timestamps)
        })
    }

    #[test]
    fn files_above_the_watermark_are_dirty_unless_known() {
        let source = Source::new(
            Some(20),
            vec![
                file(1, Some(9)),
                file(2, Some(10)),
                file(3, Some(11)),
                file(4, Some(12)),
                file(5, None),
                file(6, None),
            ],
        );

        let detection = source.detect(Some(state(10, &["4", "6", "gone"]))).unwrap();

        assert_eq!(dirty(&detection), Some((DirtyReason::Written, vec![3, 5])));
        // Files that no watermark covers are known in the next run.
        assert_eq!(detection.regions[&REGION.as_u64()], state(20, &["5", "6"]));
        let next = source
            .detect(Some(detection.regions[&REGION.as_u64()].clone()))
            .unwrap();
        assert_eq!(dirty(&next), None);
    }

    #[test]
    fn file_flushed_after_the_watermark_was_read_is_known_once_visible() {
        let mut source = Source::new(Some(10), vec![file(1, Some(11))]);
        source.files[0].visible = false;

        let detection = source.detect(Some(state(10, &[]))).unwrap();
        assert_eq!(dirty(&detection), Some((DirtyReason::Written, vec![1])));
        assert_eq!(detection.regions[&REGION.as_u64()], state(10, &[]));

        source.files[0].visible = true;
        let detection = source.detect(Some(state(10, &[]))).unwrap();
        assert_eq!(dirty(&detection), Some((DirtyReason::Written, vec![1])));
        assert_eq!(detection.regions[&REGION.as_u64()], state(10, &["1"]));
    }

    #[test]
    fn every_file_is_dirty_without_state() {
        let source = Source::new(None, vec![file(1, Some(9)), file(2, None)]);
        let detection = source.detect(None).unwrap();
        assert_eq!(dirty(&detection), Some((DirtyReason::Written, vec![1, 2])));
        assert_eq!(detection.regions[&REGION.as_u64()], state(0, &["1", "2"]));
    }

    #[test]
    fn empty_listing_keeps_the_stored_state() {
        // The file on another node does not count: only the leader is asked.
        let mut stale = file(1, Some(11));
        stale.node_id = Some(2);
        let source = Source::new(Some(20), vec![stale]);

        let detection = source.detect(Some(state(10, &["7"]))).unwrap();
        assert_eq!(dirty(&detection), None);
        assert_eq!(detection.regions[&REGION.as_u64()], state(10, &["7"]));

        assert_eq!(source.detect(None).unwrap(), Detection::default());
    }

    #[test]
    fn rename_and_append_mode_change_discard_the_stored_state() {
        let mut renamed = state(10, &["2"]);
        renamed.table = Some("old_cpu".to_string());
        let mut append_mode = state(10, &["2"]);
        append_mode.append_mode = true;

        for (previous, reason) in [
            (renamed, DirtyReason::Renamed),
            (append_mode, DirtyReason::AppendModeChanged),
        ] {
            let source = Source::new(Some(10), vec![file(1, Some(9)), file(2, Some(11))]);
            let detection = source.detect(Some(previous.clone())).unwrap();
            assert_eq!(dirty(&detection), Some((reason, vec![1, 2])));
            assert_eq!(detection.regions[&REGION.as_u64()], state(10, &["2"]));

            let empty = Source::new(Some(10), vec![]);
            assert_eq!(
                empty.detect(Some(previous)).unwrap(),
                Detection::default(),
                "{reason:?}"
            );
        }
    }

    #[test]
    fn metric_physical_table_is_recorded_without_its_name() {
        let mut source = Source::new(Some(10), vec![file(1, Some(9))]);
        source
            .tables
            .get_mut(&REGION.table_id())
            .unwrap()
            .is_metric_physical = true;

        let detection = source.detect(None).unwrap();
        let recorded = detection.regions[&REGION.as_u64()].clone();
        assert_eq!((&recorded.schema, &recorded.table), (&None, &None));
        assert_eq!(dirty(&detection), Some((DirtyReason::Written, vec![1])));

        // Its name is not compared, so a rename exports nothing again.
        source.tables.get_mut(&REGION.table_id()).unwrap().name = "renamed".to_string();
        assert_eq!(dirty(&source.detect(Some(recorded)).unwrap()), None);
    }

    #[test]
    fn missing_bounds_are_unbounded() {
        let mut unbounded = file(1, None);
        unbounded.min_ts = None;
        unbounded.max_ts = None;
        let detection = Source::new(None, vec![unbounded]).detect(None).unwrap();
        assert_eq!(
            detection.dirty[0].ranges,
            [DirtyRange {
                min: None,
                max: None
            }]
        );
    }

    #[test]
    fn detection_requires_one_writable_leader_on_the_same_node() {
        let staging = Leader {
            state: "Leader(Staging)".to_string(),
            ..leader(1, None)
        };
        let object_store_wal = Leader {
            region_options: r#"{"append_mode":false,"wal_options":{"wal.provider":"object_store","wal.object_store.prefix":"wal"}}"#.to_string(),
            ..leader(1, None)
        };
        for (rows, expected) in [
            (vec![], "has no leader"),
            (vec![leader(1, None), leader(2, None)], "has 2 leaders"),
            (vec![staging], "is in state Leader(Staging)"),
            (vec![object_store_wal], "uses the object store WAL"),
        ] {
            let leaders = Leaders::from([(REGION.as_u64(), rows)]);
            let mut first = Source::new(None, vec![]);
            first.before = leaders.clone();
            let mut second = Source::new(None, vec![]);
            second.after = leaders;
            for source in [first, second] {
                let error = source.detect(None).unwrap_err().to_string();
                assert!(error.contains(expected), "{error}");
                assert!(error.contains("table public.cpu"), "{error}");
            }
        }

        let mut moved = Source::new(None, vec![]);
        moved.after = Leaders::from([(REGION.as_u64(), vec![leader(2, None)])]);
        let error = moved.detect(None).unwrap_err().to_string();
        assert!(error.contains("moved"), "{error}");
    }

    #[test]
    fn detection_requires_the_regions_of_every_table() {
        let source = Source::new(None, vec![]);
        let error = evaluate(
            &source.tables,
            &[],
            &source.before,
            &source.after,
            &Files::new(),
            &BTreeMap::new(),
        )
        .unwrap_err()
        .to_string();
        assert!(error.contains("table public.cpu has no regions"), "{error}");
    }

    #[test]
    fn dirty_range_is_closed_and_chunk_range_is_half_open() {
        let time = |ns| Some(DateTime::from_timestamp_nanos(ns));
        let chunk = TimeRange::new(time(10), time(20));
        for (min, max, expected) in [
            (time(0), time(9), false),
            (time(0), time(10), true),
            (time(19), time(30), true),
            (time(20), time(30), false),
            (None, time(9), false),
            (None, time(10), true),
            (time(20), None, false),
            (time(19), None, true),
            (None, None, true),
        ] {
            let range = DirtyRange { min, max };
            assert_eq!(range.intersects(&chunk), expected, "{range:?}");
        }
    }

    #[test]
    fn rows_are_decoded_in_column_order() {
        let row = serde_json::json!([
            4398046511104u64,
            "7d9b5a6e-8c1f-4b0e-9d59-6a2f6e1b0c3d",
            -1,
            null,
            null,
            true,
            0
        ]);
        let file: SstFile = serde_json::from_value(row).unwrap();
        assert_eq!(file.region_id, REGION.as_u64());
        assert_eq!((file.min_ts, file.max_ts), (Some(-1), None));
        assert_eq!((file.sequence, file.node_id), (None, Some(0)));
        assert!(file.visible);
    }
}
