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
use crate::data::export_v2::manifest::{ChunkStatus, Manifest, TimeRange};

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
    pub append_mode: bool,
    /// Files above the watermark that are already exported.
    pub known_files: BTreeSet<String>,
}

/// A run whose plan is recorded but not published.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PendingRun {
    /// End of the snapshot's time range once the run is published.
    pub range_end: DateTime<Utc>,
    /// Directory of the staged schema files, `schema/<schema_id>/`.
    pub schema_id: u32,
    pub regions: BTreeMap<u64, RegionState>,
    pub dropped_columns: DroppedColumns,
    pub chunks: Vec<PendingChunk>,
}

impl PendingRun {
    /// Returns the number of planned chunks that are already exported.
    pub fn exported_count(&self) -> usize {
        self.chunks.iter().filter(|c| c.status.is_some()).count()
    }
}

/// A chunk that a pending run exports.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PendingChunk {
    /// Id of the latest export attempt.
    pub id: u32,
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

/// Validates the rules that apply to version-3 manifests only.
pub(super) fn validate(manifest: &Manifest) -> Result<(), String> {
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

    /// A published snapshot with an interrupted run on top. Chunk 2 is exported
    /// again as chunk 4 for `cpu`; chunk 5 is not exported yet.
    pub(crate) fn sample_manifest() -> Value {
        json!({
            "version": 3,
            "snapshot_id": "01234567-89ab-cdef-0123-456789abcdef",
            "catalog": "greptime",
            "schemas": ["public"],
            "time_range": { "start": "2026-11-01T00:00:00Z", "end": "2026-11-01T02:30:00Z" },
            "schema_only": false,
            "format": "parquet",
            "chunks": [
                {
                    "id": 1,
                    "time_range": { "start": "2026-11-01T00:00:00Z", "end": "2026-11-01T01:00:00Z" },
                    "status": "skipped",
                    "files": []
                },
                {
                    "id": 2,
                    "time_range": { "start": "2026-11-01T01:00:00Z", "end": "2026-11-01T02:00:00Z" },
                    "status": "completed",
                    "files": ["data/public/2/cpu.parquet", "data/public/2/memory.parquet"]
                },
                {
                    "id": 3,
                    "time_range": { "start": "2026-11-01T02:00:00Z", "end": "2026-11-01T02:30:00Z" },
                    "status": "completed",
                    "files": ["data/public/3/cpu.parquet"]
                }
            ],
            "schema_id": 41,
            "incremental": {
                "chunk_time_window_secs": 3600,
                "next_chunk_id": 6,
                "regions": {
                    "4398046511104": {
                        "schema": "public",
                        "table": "cpu",
                        "flushed_sequence": 18234,
                        "append_mode": true,
                        "known_files": ["7d9b5a6e-8c1f-4b0e-9d59-6a2f6e1b0c3d"]
                    },
                    "4402341478400": {
                        "flushed_sequence": 7,
                        "append_mode": false,
                        "known_files": []
                    }
                },
                "dropped_columns": { "public": { "cpu": ["usage_steal"] } },
                "pending": {
                    "range_end": "2026-11-01T03:00:00Z",
                    "schema_id": 42,
                    "regions": {},
                    "dropped_columns": {},
                    "chunks": [
                        {
                            "id": 4,
                            "time_range": { "start": "2026-11-01T01:00:00Z", "end": "2026-11-01T02:00:00Z" },
                            "replaces": [2],
                            "carry_over_from": 2,
                            "tables": { "public": ["cpu"] },
                            "status": "completed",
                            "files": ["data/public/4/cpu.parquet", "data/public/4/memory.parquet"]
                        },
                        {
                            "id": 5,
                            "time_range": { "start": "2026-11-01T02:00:00Z", "end": "2026-11-01T03:00:00Z" },
                            "replaces": [3]
                        }
                    ]
                }
            },
            "created_at": "2026-11-01T02:31:00Z",
            "updated_at": "2026-11-01T03:01:00Z"
        })
    }

    /// The same snapshot before its first run is published.
    pub(crate) fn unpublished_manifest() -> Value {
        let mut value = sample_manifest();
        value.as_object_mut().unwrap().remove("schema_id");
        value["time_range"].as_object_mut().unwrap().remove("end");
        value["chunks"] = json!([]);
        value["incremental"]["regions"] = json!({});
        value["incremental"]["dropped_columns"] = json!({});
        for chunk in value["incremental"]["pending"]["chunks"]
            .as_array_mut()
            .unwrap()
        {
            chunk["replaces"] = json!([]);
            chunk.as_object_mut().unwrap().remove("carry_over_from");
        }
        value
    }

    pub(crate) fn decode(value: &Value) -> serde_json::Result<Manifest> {
        Manifest::from_json(value.to_string().as_bytes())
    }

    fn check(value: &Value) -> Result<(), String> {
        decode(value).map_err(|e| e.to_string())?.validate_layout()
    }

    #[test]
    fn version_3_manifest_round_trips() {
        for value in [sample_manifest(), unpublished_manifest()] {
            let manifest = decode(&value).unwrap();
            manifest.validate_layout().unwrap();
            assert_eq!(serde_json::to_value(&manifest).unwrap(), value);
        }

        let mut between_runs = sample_manifest();
        between_runs["incremental"]["pending"] = Value::Null;
        let manifest = decode(&between_runs).unwrap();
        manifest.validate_layout().unwrap();
        assert_eq!(serde_json::to_value(&manifest).unwrap(), between_runs);
    }

    #[test]
    fn version_3_supports_both_layouts() {
        let mut value = sample_manifest();
        assert!(!decode(&value).unwrap().is_packed());
        value["format"] = "csv".into();
        check(&value).unwrap();

        value["data_layout"] = "metric-parquet-packs".into();
        assert!(check(&value).is_err());
        value["format"] = "parquet".into();
        check(&value).unwrap();
        assert!(decode(&value).unwrap().is_packed());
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
