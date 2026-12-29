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

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::fmt::Debug;
use std::str::FromStr;

use serde::{Deserialize, Serialize};
use snafu::{ResultExt, Snafu};
use uuid::Uuid;

use crate::ManifestVersion;
use crate::storage::RegionId;

/// Index version
pub type IndexVersion = u64;

#[derive(Debug, Snafu, PartialEq)]
pub struct ParseIdError {
    source: uuid::Error,
}

/// Unique id for [SST File].
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, Default,
)]
pub struct FileId(Uuid);

impl FileId {
    /// Returns a new unique [FileId] randomly.
    pub fn random() -> FileId {
        FileId(Uuid::new_v4())
    }

    /// Parses id from string.
    pub fn parse_str(input: &str) -> std::result::Result<FileId, ParseIdError> {
        Uuid::parse_str(input).map(FileId).context(ParseIdSnafu)
    }

    /// Converts [FileId] as byte slice.
    pub fn as_bytes(&self) -> &[u8] {
        self.0.as_bytes()
    }

    /// Constructs a file id from its packed 16-byte UUID representation.
    pub fn from_bytes(bytes: [u8; 16]) -> FileId {
        FileId(Uuid::from_bytes(bytes))
    }
}

impl From<FileId> for Uuid {
    fn from(value: FileId) -> Self {
        value.0
    }
}

impl fmt::Display for FileId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl FromStr for FileId {
    type Err = ParseIdError;

    fn from_str(s: &str) -> std::result::Result<FileId, ParseIdError> {
        FileId::parse_str(s)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct FileRef {
    pub region_id: RegionId,
    pub file_id: FileId,
    pub index_version: Option<IndexVersion>,
}

impl FileRef {
    pub fn new(region_id: RegionId, file_id: FileId, index_version: Option<IndexVersion>) -> Self {
        Self {
            region_id,
            file_id,
            index_version,
        }
    }
}

/// The tmp file manifest which record a table's file references.
/// Also record the manifest version when these tmp files are read.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileRefsManifest {
    pub file_refs: HashMap<RegionId, HashSet<FileRef>>,
    /// Manifest version when this manifest is read for its files
    pub manifest_version: HashMap<RegionId, ManifestVersion>,
    /// Cross-region file ownership mapping.
    ///
    /// Key is the source/original region id (before repartition); value is the set of
    /// target/destination region ids (after repartition) that currently hold files
    /// originally coming from that source region.
    ///
    pub cross_region_refs: HashMap<RegionId, HashSet<RegionId>>,
}

#[derive(Clone, Default, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GcReport {
    /// Deleted SST/parquet file ids per region. Index-only deletions are reported via
    /// `deleted_indexes` because a naked `FileId` cannot distinguish index versions.
    /// TODO(discord9): change to `RemovedFile`?
    pub deleted_files: HashMap<RegionId, Vec<FileId>>,
    pub deleted_indexes: HashMap<RegionId, Vec<(FileId, IndexVersion)>>,
    /// Regions that need retry in next gc round, usually because their tmp ref files are outdated
    pub need_retry_regions: HashSet<RegionId>,
    /// Regions successfully processed in this GC run
    pub processed_regions: HashSet<RegionId>,
}

impl GcReport {
    pub fn new(
        deleted_files: HashMap<RegionId, Vec<FileId>>,
        deleted_indexes: HashMap<RegionId, Vec<(FileId, IndexVersion)>>,
        need_retry_regions: HashSet<RegionId>,
    ) -> Self {
        Self {
            deleted_files,
            deleted_indexes,
            need_retry_regions,
            processed_regions: HashSet::new(),
        }
    }

    pub fn merge(&mut self, other: GcReport) {
        for (region, files) in other.deleted_files {
            let self_files = self.deleted_files.entry(region).or_default();
            let dedup: HashSet<FileId> = HashSet::from_iter(
                std::mem::take(self_files)
                    .into_iter()
                    .chain(files.iter().cloned()),
            );
            *self_files = dedup.into_iter().collect();
        }
        for (region, files) in other.deleted_indexes {
            let self_files = self.deleted_indexes.entry(region).or_default();
            let dedup: HashSet<(FileId, IndexVersion)> = HashSet::from_iter(
                std::mem::take(self_files)
                    .into_iter()
                    .chain(files.iter().cloned()),
            );
            *self_files = dedup.into_iter().collect();
        }
        // Deletion IDs record per-round progress and may accompany retry, so
        // they do not imply success; retry and processed outcomes are unioned
        // independently regardless of merge order.
        self.need_retry_regions.extend(other.need_retry_regions);
        self.processed_regions.extend(other.processed_regions);
    }
}

#[cfg(test)]
mod tests {

    use super::*;

    #[test]
    fn test_file_id() {
        let id = FileId::random();
        let uuid_str = id.to_string();
        assert_eq!(id.0.to_string(), uuid_str);

        let parsed = FileId::parse_str(&uuid_str).unwrap();
        assert_eq!(id, parsed);
        let parsed = uuid_str.parse().unwrap();
        assert_eq!(id, parsed);
    }

    #[test]
    fn test_file_id_serialization() {
        let id = FileId::random();
        let json = serde_json::to_string(&id).unwrap();
        assert_eq!(format!("\"{id}\""), json);

        let parsed = serde_json::from_str(&json).unwrap();
        assert_eq!(id, parsed);
    }

    #[test]
    fn test_file_refs_manifest_serialization() {
        let mut manifest = FileRefsManifest::default();
        let r0 = RegionId::new(1024, 1);
        let r1 = RegionId::new(1024, 2);
        manifest
            .file_refs
            .insert(r0, [FileRef::new(r0, FileId::random(), None)].into());
        manifest
            .file_refs
            .insert(r1, [FileRef::new(r1, FileId::random(), None)].into());
        manifest.manifest_version.insert(r0, 10);
        manifest.manifest_version.insert(r1, 20);
        manifest.cross_region_refs.insert(r0, [r1].into());
        manifest.cross_region_refs.insert(r1, [r0].into());

        let json = serde_json::to_string(&manifest).unwrap();
        let parsed: FileRefsManifest = serde_json::from_str(&json).unwrap();
        assert_eq!(manifest, parsed);
    }

    #[test]
    fn test_file_ref_new() {
        let region_id = RegionId::new(1024, 1);
        let file_id = FileId::random();

        // Test with Some(index_version)
        let index_version: IndexVersion = 42;
        let file_ref = FileRef::new(region_id, file_id, Some(index_version));
        assert_eq!(file_ref.region_id, region_id);
        assert_eq!(file_ref.file_id, file_id);
        assert_eq!(file_ref.index_version, Some(index_version));

        // Test with None
        let file_ref_none = FileRef::new(region_id, file_id, None);
        assert_eq!(file_ref_none.region_id, region_id);
        assert_eq!(file_ref_none.file_id, file_id);
        assert_eq!(file_ref_none.index_version, None);
    }

    #[test]
    fn test_file_ref_equality() {
        let region_id = RegionId::new(1024, 1);
        let file_id = FileId::random();

        let file_ref1 = FileRef::new(region_id, file_id, Some(10));
        let file_ref2 = FileRef::new(region_id, file_id, Some(10));
        let file_ref3 = FileRef::new(region_id, file_id, Some(20));
        let file_ref4 = FileRef::new(region_id, file_id, None);

        assert_eq!(file_ref1, file_ref2);
        assert_ne!(file_ref1, file_ref3);
        assert_ne!(file_ref1, file_ref4);
        assert_ne!(file_ref3, file_ref4);

        // Test equality with Some(0) vs None
        let file_ref_zero = FileRef::new(region_id, file_id, Some(0));
        assert_ne!(file_ref_zero, file_ref4);
    }

    #[test]
    fn test_file_ref_serialization() {
        let region_id = RegionId::new(1024, 1);
        let file_id = FileId::random();

        // Test with Some(index_version)
        let index_version: IndexVersion = 12345;
        let file_ref = FileRef::new(region_id, file_id, Some(index_version));

        let json = serde_json::to_string(&file_ref).unwrap();
        let parsed: FileRef = serde_json::from_str(&json).unwrap();

        assert_eq!(file_ref, parsed);
        assert_eq!(parsed.index_version, Some(index_version));

        // Test with None
        let file_ref_none = FileRef::new(region_id, file_id, None);
        let json_none = serde_json::to_string(&file_ref_none).unwrap();
        let parsed_none: FileRef = serde_json::from_str(&json_none).unwrap();

        assert_eq!(file_ref_none, parsed_none);
        assert_eq!(parsed_none.index_version, None);
    }

    #[test]
    fn test_gc_report_merge_retry_progress_is_order_independent() {
        let region = RegionId::new(1024, 1);
        let progress_file = FileId::random();
        let index_file = FileId::random();
        let retry_progress = GcReport {
            deleted_files: HashMap::from([(region, vec![progress_file])]),
            deleted_indexes: HashMap::from([(region, vec![(index_file, 1)])]),
            need_retry_regions: HashSet::from([region]),
            ..Default::default()
        };
        let completed_empty = GcReport {
            deleted_files: HashMap::from([(region, vec![])]),
            processed_regions: HashSet::from([region]),
            ..Default::default()
        };
        let empty_skip = GcReport {
            deleted_files: HashMap::from([(region, vec![])]),
            ..Default::default()
        };

        for (other, expect_processed) in [(completed_empty, true), (empty_skip, false)] {
            for (first, second) in [
                (retry_progress.clone(), other.clone()),
                (other, retry_progress.clone()),
            ] {
                let mut merged = GcReport::default();
                merged.merge(first);
                merged.merge(second);

                assert_eq!(merged.deleted_files[&region], vec![progress_file]);
                assert_eq!(merged.deleted_indexes[&region], vec![(index_file, 1)]);
                assert_eq!(merged.need_retry_regions, HashSet::from([region]));
                assert_eq!(
                    merged.processed_regions,
                    if expect_processed {
                        HashSet::from([region])
                    } else {
                        HashSet::new()
                    }
                );
            }
        }

        let mut deduped = retry_progress.clone();
        deduped.merge(retry_progress);
        assert_eq!(deduped.deleted_files[&region], vec![progress_file]);
        assert_eq!(deduped.deleted_indexes[&region], vec![(index_file, 1)]);
        assert_eq!(deduped.need_retry_regions, HashSet::from([region]));
        assert!(deduped.processed_regions.is_empty());
    }
}
