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

//! State that incremental snapshots keep in a version-3 manifest.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::data::export_v2::chunker::generate_chunks;
use crate::data::export_v2::manifest::{ChunkMeta, ChunkStatus, Manifest, TimeRange};

/// Table names by schema.
pub type TablesBySchema = BTreeMap<String, BTreeSet<String>>;

/// Names of dropped columns by schema and table.
pub type DroppedColumns = BTreeMap<String, BTreeMap<String, BTreeSet<String>>>;

/// State of an incremental snapshot besides its published chunks and DDL.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct IncrementalState {
    /// Width of the chunk grid, fixed when the snapshot is created.
    pub chunk_time_window_secs: u64,
    /// Next unused chunk id. Chunk ids are never reused.
    pub next_chunk_id: u32,
    /// State of the last published run by region id.
    pub regions: BTreeMap<u64, RegionState>,
    /// Columns dropped since the chunks that still hold them were exported.
    pub dropped_columns: DroppedColumns,
    /// The run in progress, or `None` between runs.
    pub pending: Option<PendingRun>,
}

impl IncrementalState {
    /// Gives new ids to the planned chunks that are not exported. The source can
    /// still write into the directories of an interrupted attempt.
    pub(crate) fn renew_pending_ids(&mut self) {
        let Some(run) = &mut self.pending else {
            return;
        };
        for chunk in run.chunks.iter_mut().filter(|c| c.status.is_none()) {
            chunk.restart(&mut self.next_chunk_id);
        }
    }
}

/// What a run recorded about a region when it listed the region's files.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RegionState {
    /// Schema the region was exported under. Absent for Metric physical tables.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema: Option<String>,
    /// Table the region was exported under. Absent for Metric physical tables.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub table: Option<String>,
    /// Watermark: files with a sequence above it are dirty.
    pub flushed_sequence: u64,
    /// `append_mode` of the table when the region was exported.
    pub append_mode: bool,
    /// Files above the watermark that are already exported.
    pub known_files: BTreeSet<String>,
}

/// A run whose plan is recorded but not published.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PendingRun {
    /// End of the snapshot's time range once the run is published.
    pub range_end: DateTime<Utc>,
    /// Id of the staged schema files in `schema/<schema_id>/`.
    pub schema_id: u32,
    /// Region state to publish with the run.
    pub regions: BTreeMap<u64, RegionState>,
    /// Dropped columns to publish with the run.
    pub dropped_columns: DroppedColumns,
    /// Chunks that the run exports.
    pub chunks: Vec<PendingChunk>,
}

impl PendingRun {
    /// Returns the number of planned chunks that are already exported.
    pub fn exported_count(&self) -> usize {
        self.chunks.iter().filter(|c| c.status.is_some()).count()
    }

    /// Returns whether planned chunks are left to export.
    pub(crate) fn is_unfinished(&self) -> bool {
        self.exported_count() < self.chunks.len()
    }

    /// Returns the ids of the chunks whose directories the run uses.
    pub(crate) fn chunk_ids(&self) -> impl Iterator<Item = u32> + '_ {
        self.chunks
            .iter()
            .flat_map(|chunk| std::iter::once(chunk.id).chain(chunk.carry_over_from))
    }
}

/// A chunk that a pending run exports.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PendingChunk {
    /// Id of the latest export attempt.
    pub id: u32,
    /// Time range that the chunk covers.
    pub time_range: TimeRange,
    /// Published chunks that this chunk replaces.
    pub replaces: Vec<u32>,
    /// Chunk that provides the data of the tables that are not exported again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub carry_over_from: Option<u32>,
    /// Tables to export, or `None` to export all of them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tables: Option<TablesBySchema>,
    /// `Completed` or `Skipped` once the chunk is exported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<ChunkStatus>,
    /// Present once the chunk is exported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub files: Option<Vec<String>>,
}

impl PendingChunk {
    /// Plans a new export of the chunk into a directory of its own.
    pub(crate) fn restart(&mut self, next_chunk_id: &mut u32) {
        self.id = *next_chunk_id;
        self.status = None;
        self.files = None;
        *next_chunk_id += 1;
    }
}

/// Switches the snapshot to the state of the pending run, whose chunks must all
/// be exported.
pub(crate) fn publish(manifest: &mut Manifest) {
    let Some(state) = &mut manifest.incremental else {
        return;
    };
    let Some(run) = state.pending.take() else {
        return;
    };
    state.regions = run.regions;
    state.dropped_columns = run.dropped_columns;
    manifest.schema_id = Some(run.schema_id);
    manifest.time_range.end = Some(run.range_end);

    let replaced: HashSet<_> = run.chunks.iter().flat_map(|c| &c.replaces).collect();
    manifest
        .chunks
        .retain(|chunk| !replaced.contains(&chunk.id));
    manifest
        .chunks
        .extend(run.chunks.iter().map(|chunk| ChunkMeta {
            status: chunk.status.unwrap_or_default(),
            files: chunk.files.clone().unwrap_or_default(),
            ..ChunkMeta::new(chunk.id, chunk.time_range.clone())
        }));
    manifest.chunks.sort_by_key(|chunk| chunk.time_range.start);
    manifest.touch();
}

/// Validates the rules that apply to version-3 manifests only.
pub(crate) fn validate(manifest: &Manifest) -> Result<(), String> {
    let Some(state) = &manifest.incremental else {
        return Err("version-3 manifest requires the incremental state".into());
    };
    if manifest.schema_only {
        return Err("version-3 manifest cannot be schema-only".into());
    }
    let Some(start) = manifest.time_range.start else {
        return Err("version-3 manifest requires a start time".into());
    };
    if state.chunk_time_window_secs == 0 {
        return Err("version-3 chunk time window must be positive".into());
    }

    match (
        manifest.schema_id,
        manifest.time_range.end,
        manifest.chunks.is_empty(),
    ) {
        (Some(_), Some(_), false) => {}
        (None, None, true) if state.pending.is_some() => {}
        _ => {
            return Err(
                "version-3 manifest requires chunks, schema_id and an end time, or only a pending first run"
                    .into(),
            );
        }
    }

    let mut published = HashSet::new();
    for chunk in &manifest.chunks {
        if !matches!(chunk.status, ChunkStatus::Completed | ChunkStatus::Skipped) {
            return Err(format!("version-3 chunk {} is not exported", chunk.id));
        }
        if chunk.id >= state.next_chunk_id {
            return Err(format!(
                "version-3 chunk {} is not below next_chunk_id {}",
                chunk.id, state.next_chunk_id
            ));
        }
        published.insert(chunk.id);
    }
    // A later run plans from this grid, so a gap would never be exported.
    let mut ranges: Vec<_> = manifest.chunks.iter().map(|c| &c.time_range).collect();
    ranges.sort_by_key(|range| range.start);
    let window = Duration::from_secs(state.chunk_time_window_secs);
    let grid = generate_chunks(&manifest.time_range, window);
    if manifest.schema_id.is_some() && !ranges.into_iter().eq(grid.iter().map(|c| &c.time_range)) {
        return Err("version-3 chunks must cover the time range on the chunk grid".into());
    }
    validate_regions(&state.regions)?;

    let Some(pending) = &state.pending else {
        return Ok(());
    };
    if pending.schema_id <= manifest.schema_id.unwrap_or(0) {
        return Err("pending schema_id must be greater than the published one".into());
    }
    if pending.range_end < manifest.time_range.end.unwrap_or(start) {
        return Err("pending range_end must not be earlier than the published range".into());
    }
    validate_regions(&pending.regions)?;
    validate_pending_chunks(manifest, pending, &published, state.next_chunk_id)
}

fn validate_regions(regions: &BTreeMap<u64, RegionState>) -> Result<(), String> {
    match regions
        .iter()
        .find(|(_, region)| region.schema.is_some() != region.table.is_some())
    {
        Some((id, _)) => Err(format!(
            "region {id} must record both its schema and its table, or neither"
        )),
        None => Ok(()),
    }
}

fn validate_pending_chunks(
    manifest: &Manifest,
    pending: &PendingRun,
    published: &HashSet<u32>,
    next_chunk_id: u32,
) -> Result<(), String> {
    let mut ids = HashSet::new();
    let mut replaced = HashSet::new();
    for chunk in &pending.chunks {
        let id = chunk.id;
        if id == 0 || id >= next_chunk_id || published.contains(&id) || !ids.insert(id) {
            return Err(format!(
                "pending chunk id {id} must be new, unique and below next_chunk_id"
            ));
        }
        for replaces in &chunk.replaces {
            if !published.contains(replaces) || !replaced.insert(*replaces) {
                return Err(format!(
                    "pending chunk {id} must replace published chunks that no other chunk replaces"
                ));
            }
        }
        // Besides a replaced chunk, the source can be an earlier export of the
        // same chunk by this run, which no list refers to anymore.
        if let Some(source) = chunk.carry_over_from
            && !chunk.replaces.contains(&source)
            && (source == 0 || source >= id || published.contains(&source))
        {
            return Err(format!(
                "pending chunk {id} cannot carry over data from chunk {source}"
            ));
        }
        match (chunk.status, &chunk.files) {
            (None, None) => {}
            (Some(status @ (ChunkStatus::Completed | ChunkStatus::Skipped)), Some(files)) => {
                manifest.validate_chunk_files(id, status, files)?;
            }
            _ => {
                return Err(format!(
                    "pending chunk {id} must have a final status and files, or neither"
                ));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests {
    use serde_json::{Value, json};

    use super::*;

    macro_rules! fixture {
        ($name:literal) => {
            include_str!(concat!(
                "../../../../../tests/compatibility/manifest/export_v2/",
                $name
            ))
        };
    }

    /// A published snapshot with an interrupted run on top. Chunk 2 is exported
    /// again as chunk 4 for `cpu`; chunk 5 is not exported yet.
    pub(crate) fn sample_manifest() -> Value {
        serde_json::from_str(fixture!("v3-pending.json")).unwrap()
    }

    /// A snapshot whose first run is not published.
    pub(crate) fn unpublished_manifest() -> Value {
        serde_json::from_str(fixture!("v3-first-run.json")).unwrap()
    }

    pub(crate) fn decode(value: &Value) -> serde_json::Result<Manifest> {
        Manifest::from_json(value.to_string().as_bytes())
    }

    fn check(value: &Value) -> Result<(), String> {
        decode(value).map_err(|e| e.to_string())?.validate_layout()
    }

    #[test]
    fn manifest_fixtures_round_trip() {
        for fixture in [
            fixture!("v2-packed.json"),
            fixture!("v3-first-run.json"),
            fixture!("v3-published.json"),
            fixture!("v3-pending.json"),
        ] {
            let manifest = Manifest::from_json(fixture.as_bytes()).unwrap();
            manifest.validate_layout().unwrap();
            assert_eq!(
                serde_json::to_value(&manifest).unwrap(),
                serde_json::from_str::<Value>(fixture).unwrap()
            );
        }
    }

    #[test]
    fn publish_switches_to_the_state_of_the_run() {
        let mut manifest = decode(&sample_manifest()).unwrap();
        let state = manifest.incremental.as_mut().unwrap();
        state.renew_pending_ids();
        assert_eq!(state.next_chunk_id, 7);
        let run = state.pending.as_mut().unwrap();
        // Chunk 4 is exported and keeps its id.
        assert_eq!(run.chunks.iter().map(|c| c.id).collect::<Vec<_>>(), [4, 6]);
        run.chunks[1].status = Some(ChunkStatus::Skipped);
        run.chunks[1].files = Some(Vec::new());
        let run = run.clone();

        publish(&mut manifest);
        manifest.validate_layout().unwrap();
        assert_eq!(manifest.schema_id, Some(run.schema_id));
        assert_eq!(manifest.time_range.end, Some(run.range_end));
        assert_eq!(
            manifest
                .chunks
                .iter()
                .map(|c| (c.id, c.status))
                .collect::<Vec<_>>(),
            [
                (1, ChunkStatus::Skipped),
                (4, ChunkStatus::Completed),
                (6, ChunkStatus::Skipped),
            ]
        );
        assert_eq!(
            manifest.chunks[1].files,
            *run.chunks[0].files.as_ref().unwrap()
        );
        let state = manifest.incremental.unwrap();
        assert_eq!(state.regions, run.regions);
        assert_eq!(state.dropped_columns, run.dropped_columns);
        assert_eq!(state.pending, None);
    }

    #[test]
    fn version_3_supports_both_layouts() {
        let mut value = sample_manifest();
        assert!(!decode(&value).unwrap().is_packed());
        value["format"] = "csv".into();
        check(&value).unwrap();

        value["data_layout"] = "metric-parquet-packs".into();
        value["chunks"][0]["status"] = "completed".into();
        assert!(check(&value).is_err());
        value["format"] = "parquet".into();
        check(&value).unwrap();
        assert!(decode(&value).unwrap().is_packed());
    }

    #[test]
    fn version_3_packed_chunks_cannot_be_skipped() {
        let mut value = sample_manifest();
        value["data_layout"] = "metric-parquet-packs".into();
        let error = check(&value).unwrap_err();
        assert_eq!(error, "version-3 packed chunk 1 cannot be skipped");

        value["chunks"][0]["status"] = "completed".into();
        check(&value).unwrap();

        let chunk = &mut value["incremental"]["pending"]["chunks"][1];
        chunk["status"] = "skipped".into();
        chunk["files"] = json!([]);
        let error = check(&value).unwrap_err();
        assert_eq!(error, "version-3 packed chunk 5 cannot be skipped");
    }

    #[test]
    fn version_3_is_complete_once_a_run_is_published() {
        let published = decode(&sample_manifest()).unwrap();
        assert!(published.is_complete());
        assert_eq!(published.schema_dir().unwrap(), "schema/41");

        let unpublished = decode(&unpublished_manifest()).unwrap();
        assert!(!unpublished.is_complete());
        assert_eq!(unpublished.schema_dir(), None);
    }

    #[test]
    fn version_3_requires_its_state() {
        for path in [
            "/chunks",
            "/chunks/0/files",
            "/incremental",
            "/incremental/next_chunk_id",
            "/incremental/regions",
            "/incremental/dropped_columns",
            "/incremental/regions/4398046511104/known_files",
            "/incremental/pending/dropped_columns",
            "/time_range/start",
            "/time_range/end",
            "/schema_id",
        ] {
            let (parent, field) = path.rsplit_once('/').unwrap();
            let mut value = sample_manifest();
            value
                .pointer_mut(parent)
                .unwrap()
                .as_object_mut()
                .unwrap()
                .remove(field)
                .unwrap();
            assert!(check(&value).is_err(), "{path}");
        }
    }

    #[test]
    fn version_3_rejects_inconsistent_state() {
        for (path, invalid) in [
            ("/schema_only", json!(true)),
            ("/chunks", json!([])),
            ("/chunks/1/status", json!("in_progress")),
            ("/chunks/1/id", json!(1)),
            ("/chunks/1/files", json!(["data/public/3/cpu.parquet"])),
            ("/chunks/1/checksum", json!("sha256:abc")),
            ("/chunks/1/time_range/start", json!("2026-11-01T01:30:00Z")),
            ("/time_range/end", json!("2026-11-01T02:45:00Z")),
            ("/incremental/chunk_time_window_secs", json!(0)),
            ("/incremental/next_chunk_id", json!(3)),
            ("/incremental/next_chunk_id", json!(5)),
            ("/incremental/regions/4398046511104/table", Value::Null),
            ("/incremental/pending/schema_id", json!(41)),
            (
                "/incremental/pending/range_end",
                json!("2026-11-01T02:00:00Z"),
            ),
            ("/incremental/pending/chunks/0/id", json!(2)),
            ("/incremental/pending/chunks/1/id", json!(4)),
            ("/incremental/pending/chunks/1/replaces", json!([2])),
            ("/incremental/pending/chunks/1/replaces", json!([9])),
            ("/incremental/pending/chunks/0/carry_over_from", json!(1)),
            ("/incremental/pending/chunks/0/carry_over_from", json!(4)),
            ("/incremental/pending/chunks/0/status", json!("failed")),
            ("/incremental/pending/chunks/0/status", Value::Null),
            ("/incremental/pending/chunks/0/files", Value::Null),
            (
                "/incremental/pending/chunks/0/files",
                json!(["data/public/2/cpu.parquet"]),
            ),
        ] {
            let (parent, field) = path.rsplit_once('/').unwrap();
            let mut value = sample_manifest();
            let parent = value.pointer_mut(parent).unwrap();
            match parent.as_array_mut() {
                Some(items) => items[field.parse::<usize>().unwrap()] = invalid.clone(),
                None => parent[field] = invalid.clone(),
            }
            assert!(check(&value).is_err(), "{path} = {invalid}");
        }
    }

    #[test]
    fn pending_chunk_can_carry_over_from_its_earlier_export() {
        let mut value = sample_manifest();
        let chunk = &mut value["incremental"]["pending"]["chunks"][1];
        chunk["id"] = 6.into();
        chunk["carry_over_from"] = 5.into();
        value["incremental"]["next_chunk_id"] = 7.into();
        check(&value).unwrap();
    }
}
