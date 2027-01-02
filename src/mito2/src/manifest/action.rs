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

//! Defines [RegionMetaAction] related structs and [RegionCheckpoint].

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::Write;
use std::time::Duration;

use bytes::Bytes;
use chrono::Utc;
use common_telemetry::warn;
use object_store::Buffer;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use snafu::{OptionExt, ResultExt};
use store_api::ManifestVersion;
use store_api::metadata::RegionMetadataRef;
use store_api::storage::{FileId, IndexVersion, RegionId, SequenceNumber};
use strum::Display;

use crate::error::{
    MissingPartitionExprSnafu, RegionMetadataNotFoundSnafu, Result, SerdeJsonSnafu,
    SerializeManifestSnafu, StagingPartitionExprMismatchSnafu, Utf8Snafu,
};
use crate::manifest::codec;
use crate::manifest::manager::RemoveFileOptions;
use crate::region::ManifestStats;
use crate::sst::FormatType;
use crate::sst::file::{self, FileMeta, FileMetaRef};
use crate::sst::file_map::FileMap;
use crate::sst::file_metadata::FileMetadataInternerRef;
use crate::wal::EntryId;

/// Actions that can be applied to region manifest.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, Display)]
pub enum RegionMetaAction {
    /// Change region's metadata for request like ALTER
    Change(RegionChange),
    /// Change only region partition expression metadata.
    PartitionExprChange(RegionPartitionExprChange),
    /// Edit region's state for changing options or file list.
    Edit(RegionEdit),
    /// Remove the region.
    Remove(RegionRemove),
    /// Truncate the region.
    Truncate(RegionTruncate),
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct RegionPartitionExprChange {
    /// Partition expression serialized as JSON.
    pub partition_expr: Option<String>,
}

impl RegionMetaAction {
    /// Returns true if the action is a change action.
    pub fn is_change(&self) -> bool {
        matches!(self, RegionMetaAction::Change(_))
    }

    /// Returns true if the action is an edit action.
    pub fn is_edit(&self) -> bool {
        matches!(self, RegionMetaAction::Edit(_))
    }

    /// Returns true if the action is a partition expr change action.
    pub fn is_partition_expr_change(&self) -> bool {
        matches!(self, RegionMetaAction::PartitionExprChange(_))
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct RegionChange {
    /// The metadata after changed.
    pub metadata: RegionMetadataRef,
    /// Format of the SST.
    #[serde(default)]
    pub sst_format: FormatType,
    /// Whether the region is in append mode.
    #[serde(default)]
    pub append_mode: Option<bool>,
}

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq, Eq)]
pub struct RegionEdit {
    #[serde(with = "codec::file_list")]
    pub files_to_add: Vec<FileMetaRef>,
    #[serde(with = "codec::file_list")]
    pub files_to_remove: Vec<FileMeta>,
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        with = "codec::file_list"
    )]
    pub series_indexes_to_add: Vec<FileMetaRef>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub series_indexes_to_remove: Vec<file::RegionFileId>,
    /// event unix timestamp in milliseconds, help to determine file deletion time.
    #[serde(default)]
    pub timestamp_ms: Option<i64>,
    #[serde(with = "humantime_serde")]
    pub compaction_time_window: Option<Duration>,
    pub flushed_entry_id: Option<EntryId>,
    pub flushed_sequence: Option<SequenceNumber>,
    pub committed_sequence: Option<SequenceNumber>,
    #[serde(flatten)]
    pub wal_recovery: WalRecoveryEdit,
    /// Replaces [RegionManifest::owner]. `None` keeps it unchanged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<RegionOwner>,
}

/// The ownership term a leader of the region wrote, and the datanode process that wrote it.
///
/// It belongs to one region: a manifest or edit built for another region must leave it out.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub struct RegionOwner {
    /// The term the writer supplied. Edits apply in order, so a stored term is replaced by the
    /// next one written even if that is smaller.
    pub owner_term: u64,
    /// Id of the datanode that wrote the term.
    pub node_id: u64,
    /// Epoch that identifies the datanode process that wrote the term.
    pub node_epoch: u64,
}

/// Changes an edit makes to the WAL ranges the region still has to recover.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq, Eq)]
pub struct WalRecoveryEdit {
    /// The new [RegionManifest::pending_tails], whose segments of each node keep the
    /// order and bounds described there. `None` keeps them unchanged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_tails: Option<Vec<PendingTail>>,
    /// Replaces the handoff floor of one node.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handoff_floor: Option<HandoffFloor>,
}

/// WAL entries of one node in `(after, upto]` that the region still has to recover.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct PendingTail {
    /// Id of the datanode whose WAL holds the entries.
    pub node_id: u64,
    pub after: EntryId,
    pub upto: EntryId,
    pub upto_kind: UptoKind,
}

/// Where the upper bound of a [PendingTail] comes from.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum UptoKind {
    /// The last entry id the node reported, which names an entry that can be replayed.
    Reported,
    /// An upper bound found by listing the WAL objects of the node, which may name no entry.
    Listed,
}

/// Entries of a node at or below `entry_id` are never recovered from its WAL, except
/// those in a pending tail of the node.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub struct HandoffFloor {
    pub node_id: u64,
    pub entry_id: EntryId,
}

impl RegionEdit {
    /// Whether this edit adds or removes data files or series indexes.
    pub(crate) fn has_file_changes(&self) -> bool {
        !self.files_to_add.is_empty()
            || !self.files_to_remove.is_empty()
            || !self.series_indexes_to_add.is_empty()
            || !self.series_indexes_to_remove.is_empty()
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct RegionRemove {
    pub region_id: RegionId,
}

/// Last data truncated in the region.
///
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct RegionTruncate {
    pub region_id: RegionId,
    #[serde(flatten)]
    pub kind: TruncateKind,
    /// event unix timestamp in milliseconds, help to determine file deletion time.
    #[serde(default)]
    pub timestamp_ms: Option<i64>,
}

/// The kind of truncate operation.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(untagged)]
pub enum TruncateKind {
    /// Truncate all data in the region, marked by all data before the given entry id&sequence.
    All {
        /// Last WAL entry id of truncated data.
        truncated_entry_id: EntryId,
        // Last sequence number of truncated data.
        truncated_sequence: SequenceNumber,
    },
    /// Only remove certain files in the region.
    Partial { files_to_remove: Vec<FileMeta> },
}

/// The region manifest data.
#[derive(Serialize, Deserialize, Clone, Debug)]
#[cfg_attr(test, derive(Eq))]
pub struct RegionManifest {
    /// Metadata of the region.
    pub metadata: RegionMetadataRef,
    /// SST files.
    #[serde(with = "codec::file_map")]
    pub files: FileMap<FileMetaRef>,
    #[serde(
        default,
        skip_serializing_if = "FileMap::is_empty",
        with = "codec::file_map"
    )]
    pub series_indexes: FileMap<FileMetaRef>,
    /// Removed files, which are not in the current manifest but may still be kept for a while.
    /// This is a list of (set of files, timestamp) pairs, where the timestamp is the time when
    /// the files are removed from manifest. The timestamp is in milliseconds since unix epoch.
    ///
    /// Using same checkpoint files and action files, the recovered manifest may differ in this
    /// `removed_files` field, because the checkpointer may evict some removed files using
    /// current machine time. This is acceptable because the removed files are not used in normal
    /// read/write path.
    ///
    #[serde(default)]
    pub removed_files: RemovedFilesRecord,
    /// Last WAL entry id of flushed data.
    pub flushed_entry_id: EntryId,
    /// Last sequence of flushed data.
    pub flushed_sequence: SequenceNumber,
    pub committed_sequence: Option<SequenceNumber>,
    /// Current manifest version.
    pub manifest_version: ManifestVersion,
    /// Last WAL entry id of truncated data.
    pub truncated_entry_id: Option<EntryId>,
    /// Inferred compaction time window.
    #[serde(with = "humantime_serde")]
    pub compaction_time_window: Option<Duration>,
    /// Format of the SST file.
    #[serde(default)]
    pub sst_format: FormatType,
    /// Whether the region is in append mode.
    #[serde(default)]
    pub append_mode: Option<bool>,
    /// WAL ranges the region still has to recover, in the order they were added.
    ///
    /// The segments of one node are increasing and do not overlap, and each has
    /// `after < upto`: a new segment of a node takes as `after` the largest of the
    /// flushed entry id, the `upto`s of the node's existing segments and its handoff
    /// floor, and is added only if that is below its `upto`. So the entries of a node
    /// between two of its segments are flushed, discarded or at or below a handoff floor
    /// of the node, and need no replay.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pending_tails: Vec<PendingTail>,
    /// The [HandoffFloor] of each node, removed once the flushed entry id reaches it.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub handoff_floors: BTreeMap<u64, EntryId>,
    /// The last [RegionOwner] written to the manifest.
    ///
    /// `None` means the owner is unknown, not that its term is 0: no leader wrote one, or a
    /// version that does not know this field wrote a checkpoint without it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<RegionOwner>,
}

impl RegionManifest {
    pub(crate) fn all_files(&self) -> impl Iterator<Item = &FileMetaRef> {
        self.files.values().chain(self.series_indexes.values())
    }

    /// Returns the indexes touched by a partial truncate that no surviving sample overlaps.
    pub(crate) fn series_indexes_to_retire(
        &self,
        files_to_remove: &[FileMeta],
        ranges: &[file::FileTimeRange],
    ) -> Vec<file::RegionFileId> {
        let removed: HashSet<_> = files_to_remove.iter().map(|file| file.file_id).collect();
        let surviving_ranges: Vec<_> = self
            .files
            .values()
            .filter(|sample| !removed.contains(&sample.file_id))
            .map(|sample| sample.time_range)
            .collect();
        self.series_indexes
            .values()
            .filter(|index| {
                ranges
                    .iter()
                    .any(|range| file::overlaps(&index.time_range, range))
                    && !surviving_ranges
                        .iter()
                        .any(|range| file::overlaps(&index.time_range, range))
            })
            .map(|index| index.file_id())
            .collect()
    }

    /// Returns the entry id after which node `node_id` replays its WAL when it opens
    /// the region. Entries up to it are flushed, discarded, left to the pending tails,
    /// or below the handoff floor of the node.
    ///
    /// Entries of the node in `(after, upto]` of one of its tails belong to that tail.
    /// Whoever adds a tail ensures that every entry id the node allocates afterwards is
    /// above the tail's `upto`, so no later write of the node falls in a skipped range.
    /// It also ensures that the node's WAL durably holds history through `upto`: a tail
    /// commit or a discard can raise the flushed entry id to it, and an open of the region
    /// checks that the WAL holds history through the flushed entry id where the log store
    /// checks history (see [LogStore::check_region_history]). A discard raises the flushed
    /// entry id on whichever node leads the region, so whoever adds a tail ensures both for
    /// every node that may lead the region afterwards, not only for the tail's own node.
    ///
    /// [LogStore::check_region_history]: store_api::logstore::LogStore::check_region_history
    pub(crate) fn wal_replay_start(&self, node_id: Option<u64>) -> EntryId {
        let floor = node_id.and_then(|node_id| self.handoff_floors.get(&node_id).copied());
        self.pending_tails
            .iter()
            .filter(|tail| Some(tail.node_id) == node_id)
            .map(|tail| tail.upto)
            .chain(floor)
            .fold(self.flushed_entry_id, EntryId::max)
    }
}

#[cfg(test)]
impl PartialEq for RegionManifest {
    fn eq(&self, other: &Self) -> bool {
        self.metadata == other.metadata
            && self.files == other.files
            && self.series_indexes == other.series_indexes
            && self.flushed_entry_id == other.flushed_entry_id
            && self.flushed_sequence == other.flushed_sequence
            && self.manifest_version == other.manifest_version
            && self.truncated_entry_id == other.truncated_entry_id
            && self.compaction_time_window == other.compaction_time_window
            && self.committed_sequence == other.committed_sequence
            && self.pending_tails == other.pending_tails
            && self.handoff_floors == other.handoff_floors
            && self.owner == other.owner
    }
}

impl RegionManifest {
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self> {
        codec::decode(bytes.len(), || serde_json::from_slice(bytes)).context(SerdeJsonSnafu)
    }
}

/// Temporary remap output. Only targets inheriting the same inventory share a blob.
/// File expressions retain their original ranges, independently of the target ranges.
#[derive(Serialize, Deserialize)]
pub(crate) struct RemapStagingBlob {
    pub(crate) partition_exprs: HashMap<RegionId, String>,
    #[serde(with = "codec::file_list")]
    pub(crate) files: Vec<FileMetaRef>,
    #[serde(with = "codec::file_list")]
    pub(crate) series_indexes: Vec<FileMetaRef>,
}

impl RemapStagingBlob {
    const BLOB_KEY_PREFIX: &'static str = "remap_staging_v1_";

    pub(crate) fn blob_key(region_id: RegionId) -> String {
        format!("{}{}", Self::BLOB_KEY_PREFIX, region_id.as_u64())
    }

    fn target_partition_expr(manifest: &RegionManifest) -> Result<(RegionId, String)> {
        let region_id = manifest.metadata.region_id;
        let expr = manifest
            .metadata
            .partition_expr
            .clone()
            .context(MissingPartitionExprSnafu { region_id })?;
        Ok((region_id, expr))
    }

    pub(crate) fn from_target(target: RegionManifest) -> Result<Self> {
        Ok(Self {
            partition_exprs: HashMap::from([Self::target_partition_expr(&target)?]),
            files: target.files.into_values().collect(),
            series_indexes: target.series_indexes.into_values().collect(),
        })
    }

    pub(crate) fn from_split(
        source: &RegionManifest,
        targets: &HashMap<RegionId, RegionManifest>,
    ) -> Result<Self> {
        Ok(Self {
            partition_exprs: targets
                .values()
                .map(Self::target_partition_expr)
                .collect::<Result<_>>()?,
            files: source.files.values().cloned().collect(),
            series_indexes: source.series_indexes.values().cloned().collect(),
        })
    }

    pub(crate) fn decode_staged(path: &str, bytes: &[u8]) -> Result<Self> {
        if !path.starts_with(Self::BLOB_KEY_PREFIX) {
            // Older remap workers stage a full manifest for each target.
            return Self::from_target(RegionManifest::decode(bytes)?);
        }
        codec::decode(bytes.len(), || serde_json::from_slice(bytes)).context(SerdeJsonSnafu)
    }

    pub(crate) fn into_region_edit(
        mut self,
        region_id: RegionId,
        partition_expr: &str,
    ) -> Result<RegionEdit> {
        let manifest_expr = self.partition_exprs.remove(&region_id);
        if manifest_expr.as_deref() != Some(partition_expr) {
            return StagingPartitionExprMismatchSnafu {
                manifest_expr,
                request_expr: partition_expr.to_string(),
            }
            .fail();
        }
        Ok(RegionEdit {
            files_to_add: self.files,
            series_indexes_to_add: self.series_indexes,
            timestamp_ms: Some(Utc::now().timestamp_millis()),
            ..Default::default()
        })
    }
}

#[derive(Serialize)]
struct SharedManifestFiles<'a> {
    #[serde(serialize_with = "codec::file_map::serialize")]
    files: &'a FileMap<FileMetaRef>,
    #[serde(
        skip_serializing_if = "FileMap::is_empty",
        serialize_with = "codec::file_map::serialize"
    )]
    series_indexes: &'a FileMap<FileMetaRef>,
}

impl RegionManifest {
    /// Encodes each target as standalone JSON. The buffers share the serialized
    /// files and series indexes in memory.
    pub(crate) fn encode_shared_files(
        &self,
        targets: HashMap<RegionId, Self>,
    ) -> Result<Vec<(RegionId, Buffer)>> {
        let files = SharedManifestFiles {
            files: &self.files,
            series_indexes: &self.series_indexes,
        };
        let mut bytes = codec::encode(&files).context(SerializeManifestSnafu {
            region_id: self.metadata.region_id,
        })?;
        // Join the shared files and target metadata at their outer braces.
        bytes.pop();
        bytes.push(b',');
        let prefix = Bytes::from(bytes);
        targets
            .into_iter()
            .map(|(region_id, target)| {
                debug_assert!(target.files.is_empty() && target.series_indexes.is_empty());
                let bytes =
                    serde_json::to_vec(&target).context(SerializeManifestSnafu { region_id })?;
                let blob = Self::encode_with_shared_files(&prefix, &bytes)
                    .context(SerializeManifestSnafu { region_id })?;
                Ok((region_id, blob))
            })
            .collect()
    }

    fn encode_with_shared_files(prefix: &Bytes, target: &[u8]) -> serde_json::Result<Buffer> {
        // Parse only the target metadata. Raw values preserve every metadata field,
        // including decimal defaults outside the integer range of serde_json::Value.
        let mut fields: BTreeMap<&str, &RawValue> = serde_json::from_slice(target)?;
        fields.remove("files");
        fields.remove("series_indexes");
        let suffix = Bytes::from(serde_json::to_vec(&fields)?);
        Ok(Buffer::from_iter([prefix.clone(), suffix.slice(1..)]))
    }
}

#[derive(Debug, Default)]
pub struct RegionManifestBuilder {
    file_metadata_interner: FileMetadataInternerRef,
    metadata: Option<RegionMetadataRef>,
    files: FileMap<FileMetaRef>,
    series_indexes: FileMap<FileMetaRef>,
    pub removed_files: RemovedFilesRecord,
    flushed_entry_id: EntryId,
    flushed_sequence: SequenceNumber,
    manifest_version: ManifestVersion,
    truncated_entry_id: Option<EntryId>,
    compaction_time_window: Option<Duration>,
    committed_sequence: Option<SequenceNumber>,
    sst_format: FormatType,
    append_mode: Option<bool>,
    pending_tails: Vec<PendingTail>,
    handoff_floors: BTreeMap<u64, EntryId>,
    owner: Option<RegionOwner>,
}

impl RegionManifestBuilder {
    /// Creates an empty builder with the owner's metadata interner.
    pub(crate) fn new(file_metadata_interner: FileMetadataInternerRef) -> Self {
        Self {
            file_metadata_interner,
            ..Default::default()
        }
    }

    /// Canonicalizes independently decoded checkpoint entries before publication.
    pub(crate) fn with_checkpoint(
        checkpoint: Option<RegionManifest>,
        file_metadata_interner: FileMetadataInternerRef,
    ) -> Self {
        let mut builder = Self::from_shared_manifest(checkpoint, file_metadata_interner);
        for meta in builder
            .files
            .values_mut()
            .chain(builder.series_indexes.values_mut())
        {
            builder.file_metadata_interner.intern_in_place(meta);
        }
        builder
    }

    fn removed_files(&self, file: &FileMeta) -> impl Iterator<Item = RemovedFile> + use<> {
        let existing = self
            .files
            .get(&file.file_id)
            .map(|m| m.as_ref())
            .unwrap_or(file);
        let version = existing.index_version().or_else(|| file.index_version());
        let (data, sidecar) = if matches!(existing.format, file::FileFormat::Parquet) {
            (RemovedFile::File(file.file_id, version), None)
        } else {
            (
                RemovedFile::Narthex(file.file_id),
                version.map(|v| RemovedFile::Index(file.file_id, v)),
            )
        };
        std::iter::once(data).chain(sidecar)
    }

    /// Reuses entries from a snapshot already canonicalized by the same owner.
    pub(crate) fn from_shared_manifest(
        checkpoint: Option<RegionManifest>,
        file_metadata_interner: FileMetadataInternerRef,
    ) -> Self {
        if let Some(s) = checkpoint {
            Self {
                file_metadata_interner,
                metadata: Some(s.metadata),
                files: s.files,
                series_indexes: s.series_indexes,
                removed_files: s.removed_files,
                flushed_entry_id: s.flushed_entry_id,
                manifest_version: s.manifest_version,
                flushed_sequence: s.flushed_sequence,
                truncated_entry_id: s.truncated_entry_id,
                compaction_time_window: s.compaction_time_window,
                committed_sequence: s.committed_sequence,
                sst_format: s.sst_format,
                append_mode: s.append_mode,
                pending_tails: s.pending_tails,
                handoff_floors: s.handoff_floors,
                owner: s.owner,
            }
        } else {
            Self::new(file_metadata_interner)
        }
    }

    pub fn apply_change(&mut self, manifest_version: ManifestVersion, change: RegionChange) {
        self.metadata = Some(change.metadata);
        self.manifest_version = manifest_version;
        self.sst_format = change.sst_format;
        // Only update append_mode if the change specifies a value.
        self.append_mode = change.append_mode.or(self.append_mode);
    }

    /// Applies a partition-expression-only metadata change.
    ///
    /// This path updates only `partition_expr` (and its derived
    /// `partition_rule_version`) on current metadata and does not touch
    /// `sst_format`.
    pub fn apply_partition_expr_change(
        &mut self,
        manifest_version: ManifestVersion,
        change: RegionPartitionExprChange,
    ) {
        if let Some(metadata) = &self.metadata {
            let mut metadata = metadata.as_ref().clone();
            metadata.set_partition_expr(change.partition_expr);
            self.metadata = Some(metadata.into());
            self.manifest_version = manifest_version;
        } else {
            warn!(
                "metadata is not set in region manifest builder, ignore partition expr change: {:?}",
                change
            );
        }
    }

    pub fn apply_edit(&mut self, manifest_version: ManifestVersion, edit: RegionEdit) {
        self.manifest_version = manifest_version;

        let mut removed_files = vec![];
        for file in edit.files_to_add {
            let file = self.file_metadata_interner.intern(file);
            if let Some(old_file) = self.files.insert(file.file_id, file.clone())
                && let Some(old_index) = old_file.index_version()
                && !old_file.is_index_up_to_date(&file)
            {
                // The old file has an index that is now outdated.
                removed_files.push(RemovedFile::Index(old_file.file_id, old_index));
            }
        }
        for file in edit.series_indexes_to_add {
            let file = self.file_metadata_interner.intern(file);
            self.series_indexes.insert(file.file_id, file);
        }
        for id in edit.series_indexes_to_remove {
            if let Some(file) = self.series_indexes.get(&id.file_id())
                && file.file_id() == id
            {
                removed_files.extend(self.removed_files(file));
                self.series_indexes.remove(&id.file_id());
            }
        }
        removed_files.extend(
            edit.files_to_remove
                .iter()
                .flat_map(|file| self.removed_files(file)),
        );
        let at = edit
            .timestamp_ms
            .unwrap_or_else(|| Utc::now().timestamp_millis());
        self.removed_files.add_removed_files(removed_files, at);

        for file in edit.files_to_remove {
            self.files.remove(&file.file_id);
        }
        if let Some(flushed_entry_id) = edit.flushed_entry_id {
            self.flushed_entry_id = self.flushed_entry_id.max(flushed_entry_id);
        }
        if let Some(flushed_sequence) = edit.flushed_sequence {
            self.flushed_sequence = self.flushed_sequence.max(flushed_sequence);
        }

        if let Some(committed_sequence) = edit.committed_sequence {
            self.committed_sequence = Some(
                self.committed_sequence
                    .map_or(committed_sequence, |exist| exist.max(committed_sequence)),
            );
        }
        if let Some(window) = edit.compaction_time_window {
            self.compaction_time_window = Some(window);
        }
        if let Some(pending_tails) = edit.wal_recovery.pending_tails {
            self.pending_tails = pending_tails;
        }
        if let Some(floor) = edit.wal_recovery.handoff_floor {
            self.handoff_floors.insert(floor.node_id, floor.entry_id);
        }
        if let Some(owner) = edit.owner {
            self.owner = Some(owner);
        }
    }

    pub fn apply_truncate(&mut self, manifest_version: ManifestVersion, truncate: RegionTruncate) {
        self.manifest_version = manifest_version;
        match truncate.kind {
            TruncateKind::All {
                truncated_entry_id,
                truncated_sequence,
            } => {
                self.flushed_entry_id = truncated_entry_id;
                self.flushed_sequence = truncated_sequence;
                self.truncated_entry_id = Some(truncated_entry_id);
                self.removed_files.add_removed_files(
                    self.files
                        .values()
                        .chain(self.series_indexes.values())
                        .flat_map(|file| self.removed_files(file))
                        .collect(),
                    truncate
                        .timestamp_ms
                        .unwrap_or_else(|| Utc::now().timestamp_millis()),
                );
                self.files.clear();
                self.series_indexes.clear();
            }
            TruncateKind::Partial { files_to_remove } => {
                // With GC disabled, VersionControl may still hold an older
                // FileMeta and LocalFilePurger can miss a just-committed newer
                // index generation. We accept this narrow local-mode orphan
                // window; object-store deployments enable GC and collect the
                // generation recorded here.
                self.removed_files.add_removed_files(
                    files_to_remove
                        .iter()
                        .flat_map(|file| self.removed_files(file))
                        .collect(),
                    truncate
                        .timestamp_ms
                        .unwrap_or_else(|| Utc::now().timestamp_millis()),
                );
                for file in files_to_remove {
                    self.files.remove(&file.file_id);
                }
            }
        }
    }

    pub fn files(&self) -> &FileMap<FileMetaRef> {
        &self.files
    }

    /// Check if the builder keeps a [RegionMetadata](store_api::metadata::RegionMetadata).
    pub fn contains_metadata(&self) -> bool {
        self.metadata.is_some()
    }

    pub fn try_build(mut self) -> Result<RegionManifest> {
        let metadata = self.metadata.context(RegionMetadataNotFoundSnafu)?;
        // A floor at or below the flushed entry id no longer raises the replay start.
        self.handoff_floors
            .retain(|_, floor| *floor > self.flushed_entry_id);
        Ok(RegionManifest {
            metadata,
            files: self.files,
            series_indexes: self.series_indexes,
            removed_files: self.removed_files,
            flushed_entry_id: self.flushed_entry_id,
            flushed_sequence: self.flushed_sequence,
            committed_sequence: self.committed_sequence,
            manifest_version: self.manifest_version,
            truncated_entry_id: self.truncated_entry_id,
            compaction_time_window: self.compaction_time_window,
            sst_format: self.sst_format,
            append_mode: self.append_mode,
            pending_tails: self.pending_tails,
            handoff_floors: self.handoff_floors,
            owner: self.owner,
        })
    }
}

/// A record of removed files in the region manifest.
/// This is used to keep track of files that have been removed from the manifest but may still
/// be kept for a while
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq, Eq)]
pub struct RemovedFilesRecord {
    /// a list of `(FileIds, timestamp)` pairs, where the timestamp is the time when
    /// the files are removed from manifest. The timestamp is in milliseconds since unix epoch.
    pub removed_files: Vec<RemovedFiles>,
}

impl RemovedFilesRecord {
    /// Clear the actually deleted files from the list of removed files
    pub fn clear_deleted_files(&mut self, deleted_files: Vec<RemovedFile>) {
        let deleted_file_set: HashSet<_> = HashSet::from_iter(deleted_files);
        for files in self.removed_files.iter_mut() {
            files
                .files
                .retain(|removed| !deleted_file_set.contains(removed));
        }

        self.removed_files.retain(|fs| !fs.files.is_empty());
    }

    pub fn update_file_removed_cnt_to_stats(&self, stats: &ManifestStats) {
        let cnt = self
            .removed_files
            .iter()
            .map(|r| r.files.len() as u64)
            .sum();
        stats
            .file_removed_cnt
            .store(cnt, std::sync::atomic::Ordering::Relaxed);
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq, Eq)]
pub struct RemovedFiles {
    /// The timestamp is the time when
    /// the files are removed from manifest. The timestamp is in milliseconds since unix epoch.
    pub removed_at: i64,
    /// The set of file ids that are removed.
    #[serde(default)]
    pub files: HashSet<RemovedFile>,
}

/// A removed file, which can be a data file(optional paired with a index file) or an outdated index file.
#[derive(Serialize, Hash, Clone, Debug, PartialEq, Eq)]
pub enum RemovedFile {
    Narthex(FileId),
    File(FileId, Option<IndexVersion>),
    Index(FileId, IndexVersion),
}

/// Support deserialize from old format(just FileId as string) for backward compatibility
/// into current format(RemovedFile enum).
/// This is needed just in case there are old manifests with removed files recorded.
impl<'de> Deserialize<'de> for RemovedFile {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum CompatRemovedFile {
            Enum(RemovedFileEnum),
            FileId(FileId),
        }

        #[derive(Deserialize)]
        enum RemovedFileEnum {
            Narthex(FileId),
            File(FileId, Option<IndexVersion>),
            Index(FileId, IndexVersion),
        }

        let compat = CompatRemovedFile::deserialize(deserializer)?;
        match compat {
            CompatRemovedFile::FileId(file_id) => Ok(RemovedFile::File(file_id, None)),
            CompatRemovedFile::Enum(e) => match e {
                RemovedFileEnum::Narthex(id) => Ok(RemovedFile::Narthex(id)),
                RemovedFileEnum::File(file_id, version) => Ok(RemovedFile::File(file_id, version)),
                RemovedFileEnum::Index(file_id, version) => {
                    Ok(RemovedFile::Index(file_id, version))
                }
            },
        }
    }
}

impl RemovedFile {
    pub fn file_id(&self) -> FileId {
        match self {
            RemovedFile::Narthex(file_id) | RemovedFile::File(file_id, _) => *file_id,
            RemovedFile::Index(file_id, _) => *file_id,
        }
    }

    pub fn index_version(&self) -> Option<IndexVersion> {
        match self {
            RemovedFile::Narthex(_) => None,
            RemovedFile::File(_, index_version) => *index_version,
            RemovedFile::Index(_, index_version) => Some(*index_version),
        }
    }
}

impl RemovedFilesRecord {
    /// Add a record of removed files with the current timestamp.
    pub fn add_removed_files(&mut self, removed: Vec<RemovedFile>, at: i64) {
        if removed.is_empty() {
            return;
        }
        let files = removed.into_iter().collect();
        self.removed_files.push(RemovedFiles {
            removed_at: at,
            files,
        });
    }

    pub fn evict_old_removed_files(&mut self, opt: &RemoveFileOptions) -> Result<()> {
        if !opt.enable_gc {
            // If GC is not enabled, always keep removed files empty.
            self.removed_files.clear();
            return Ok(());
        }

        // if GC is enabled, rely on gc worker to delete files, and evict removed files based on options.

        Ok(())
    }
}

// The checkpoint of region manifest, generated by checkpointer.
#[derive(Serialize, Deserialize, Debug, Clone)]
#[cfg_attr(test, derive(PartialEq, Eq))]
pub struct RegionCheckpoint {
    /// The last manifest version that this checkpoint compacts(inclusive).
    pub last_version: ManifestVersion,
    // The number of manifest actions that this checkpoint compacts.
    pub compacted_actions: usize,
    // The checkpoint data
    pub checkpoint: Option<RegionManifest>,
}

impl RegionCheckpoint {
    pub fn last_version(&self) -> ManifestVersion {
        self.last_version
    }

    /// Encodes this checkpoint as JSON.
    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        self.encode_to(&mut bytes)?;
        Ok(bytes)
    }

    /// Writes the checkpoint to a sink that can stop a long encode.
    pub(crate) fn encode_to(&self, writer: impl Write) -> Result<()> {
        codec::encode_to(writer, self).context(SerdeJsonSnafu)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let data = std::str::from_utf8(bytes).context(Utf8Snafu)?;
        codec::decode(data.len(), || serde_json::from_str(data)).context(SerdeJsonSnafu)
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq, Eq)]
pub struct RegionMetaActionList {
    pub actions: Vec<RegionMetaAction>,
}

impl RegionMetaActionList {
    pub fn with_action(action: RegionMetaAction) -> Self {
        Self {
            actions: vec![action],
        }
    }

    pub fn new(actions: Vec<RegionMetaAction>) -> Self {
        Self { actions }
    }

    /// Split the actions into a partition expr change, a region change and an edit.
    pub fn split_region_change_and_edit(
        self,
    ) -> (
        Option<RegionPartitionExprChange>,
        Option<RegionChange>,
        RegionEdit,
    ) {
        let mut edit = RegionEdit {
            files_to_add: Vec::new(),
            files_to_remove: Vec::new(),
            timestamp_ms: None,
            compaction_time_window: None,
            flushed_entry_id: None,
            flushed_sequence: None,
            committed_sequence: None,
            ..Default::default()
        };
        let mut partition_expr_change = None;
        let mut region_change = None;
        for action in self.actions {
            match action {
                RegionMetaAction::PartitionExprChange(change) => {
                    partition_expr_change = Some(change);
                }
                RegionMetaAction::Change(change) => {
                    region_change = Some(change);
                }
                RegionMetaAction::Edit(region_edit) => {
                    // Merge file adds/removes
                    edit.files_to_add.extend(region_edit.files_to_add);
                    edit.files_to_remove.extend(region_edit.files_to_remove);
                    edit.series_indexes_to_add
                        .extend(region_edit.series_indexes_to_add);
                    edit.series_indexes_to_remove
                        .extend(region_edit.series_indexes_to_remove);
                    // Max of flushed entry id / sequence
                    if let Some(eid) = region_edit.flushed_entry_id {
                        edit.flushed_entry_id =
                            Some(edit.flushed_entry_id.map_or(eid, |v| v.max(eid)));
                    }
                    if let Some(seq) = region_edit.flushed_sequence {
                        edit.flushed_sequence =
                            Some(edit.flushed_sequence.map_or(seq, |v| v.max(seq)));
                    }
                    if let Some(seq) = region_edit.committed_sequence {
                        edit.committed_sequence =
                            Some(edit.committed_sequence.map_or(seq, |v| v.max(seq)));
                    }
                    // Prefer the latest non-none time window
                    if region_edit.compaction_time_window.is_some() {
                        edit.compaction_time_window = region_edit.compaction_time_window;
                    }
                    edit.owner = region_edit.owner.or(edit.owner);
                }
                _ => {}
            }
        }

        (partition_expr_change, region_change, edit)
    }
}

impl RegionMetaActionList {
    /// Encode self into json in the form of string lines.
    pub fn encode(&self) -> Result<Vec<u8>> {
        codec::encode(self).context(SerdeJsonSnafu)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let data = std::str::from_utf8(bytes).context(Utf8Snafu)?;
        codec::decode(data.len(), || serde_json::from_str(data)).context(SerdeJsonSnafu)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use common_time::Timestamp;

    use crate::sst::file_metadata::MetadataRef;
    use crate::test_util::{owner_edit, tail};

    use super::*;

    // These tests are used to ensure backward compatibility of manifest files.
    // DO NOT modify the serialized string when they fail, check if your
    // modification to manifest-related structs is compatible with older manifests.
    #[test]
    fn test_sketch_index_manifest_fixture() {
        use crate::sst::file::IndexType;

        // Frozen persisted names. Keep this fixture unchanged when extending the format.
        let fixture = r#"{"actions":[{"Edit":{"files_to_add":[{
                "region_id":0,"file_id":"bc5896ec-e4d8-4017-a80d-f2de73188d55",
                "time_range":[{"value":0,"unit":"Millisecond"},{"value":1,"unit":"Millisecond"}],
                "level":0,"index_version":7,"index_file_size":128,
                "available_indexes":["InvertedIndex","HllIndex","KllIndex","MgIndex"],
                "indexes":[{"column_id":3,"created_indexes":["InvertedIndex","HllIndex","KllIndex","MgIndex"]}]
            }],"files_to_remove":[],"compaction_time_window":null}}]}"#;
        let actions = RegionMetaActionList::decode(fixture.as_bytes()).unwrap();
        let RegionMetaAction::Edit(edit) = &actions.actions[0] else {
            panic!("expected a file edit");
        };
        assert_eq!(actions.actions.len(), 1);
        assert_eq!(edit.files_to_add.len(), 1);
        let file = &edit.files_to_add[0];
        let expected = [
            IndexType::InvertedIndex,
            IndexType::HllIndex,
            IndexType::KllIndex,
            IndexType::MgIndex,
        ];
        assert_eq!(file.available_indexes.as_slice(), expected);
        assert_eq!(file.indexes.len(), 1);
        assert_eq!(file.indexes[0].column_id, 3);
        assert_eq!(file.indexes[0].created_indexes.as_slice(), expected);
        assert_eq!(file.index_version(), Some(7));
        assert_eq!(file.index_file_size, 128);
        let encoded = actions.encode().unwrap();
        assert_eq!(RegionMetaActionList::decode(&encoded).unwrap(), actions);
        let encoded: serde_json::Value = serde_json::from_slice(&encoded).unwrap();
        let names = serde_json::json!(["InvertedIndex", "HllIndex", "KllIndex", "MgIndex"]);
        assert_eq!(
            encoded["actions"][0]["Edit"]["files_to_add"][0]["available_indexes"],
            names
        );
        assert_eq!(
            encoded["actions"][0]["Edit"]["files_to_add"][0]["indexes"][0]["created_indexes"],
            names
        );
    }

    #[test]
    fn test_checkpoint_file_map_compatibility() {
        // Frozen before FileMap. Both inventories must remain flat UUID-keyed objects.
        let fixture = br#"{
            "last_version":1,"compacted_actions":1,
            "checkpoint":{
                "metadata":{
                    "column_metadatas":[{
                        "column_schema":{"name":"ts","data_type":{"Timestamp":{"Millisecond":null}},
                            "is_nullable":false,"is_time_index":true,"default_constraint":null,"metadata":{}},
                        "semantic_type":"Timestamp","column_id":0
                    }],
                    "primary_key":[],"region_id":98784247841,"schema_version":0,
                    "primary_key_encoding":"dense","partition_expr":null
                },
                "files":{"00000000-0000-0000-0000-000000000001":{
                    "region_id":98784247841,"file_id":"00000000-0000-0000-0000-000000000001",
                    "time_range":[{"value":0,"unit":"Millisecond"},{"value":10,"unit":"Millisecond"}],
                    "level":0,"file_size":30,"max_row_group_uncompressed_size":0,
                    "available_indexes":[],"indexes":[],"index_file_size":0,"index_version":0,
                    "num_rows":2,"num_row_groups":0,"sequence":7,"partition_expr":null,"num_series":1,
                    "format":{"narthex_samples":{"parts":[{"file_size":30,"tail_size":10}]}}
                }},
                "series_indexes":{"00000000-0000-0000-0000-000000000002":{
                    "region_id":98784247841,"file_id":"00000000-0000-0000-0000-000000000002",
                    "time_range":[{"value":0,"unit":"Millisecond"},{"value":10,"unit":"Millisecond"}],
                    "level":0,"file_size":200,"max_row_group_uncompressed_size":0,
                    "available_indexes":[],"indexes":[],"index_file_size":0,"index_version":0,
                    "num_rows":0,"num_row_groups":0,"sequence":7,"partition_expr":null,"num_series":1,
                    "format":{"narthex_series_index":{"catalog_tail_size":150,"parts":[{"file_size":200}]}}
                }},
                "removed_files":{"removed_files":[]},"flushed_entry_id":1,"flushed_sequence":7,
                "committed_sequence":7,"manifest_version":1,"truncated_entry_id":null,
                "compaction_time_window":null,"sst_format":"narthex","append_mode":null
            }
        }"#;
        let expected: serde_json::Value = serde_json::from_slice(fixture).unwrap();
        let checkpoint = RegionCheckpoint::decode(fixture).unwrap();
        let encoded: serde_json::Value =
            serde_json::from_slice(&checkpoint.encode().unwrap()).unwrap();
        for field in ["files", "series_indexes"] {
            assert_eq!(expected["checkpoint"][field], encoded["checkpoint"][field]);
        }
    }

    #[test]
    fn test_region_action_compatibility() {
        let region_edit = r#"{
            "flushed_entry_id":null,
            "compaction_time_window":null,
            "files_to_add":[
            {"region_id":4402341478400,"file_id":"4b220a70-2b03-4641-9687-b65d94641208","time_range":[{"value":1451609210000,"unit":"Millisecond"},{"value":1451609520000,"unit":"Millisecond"}],"level":1,"file_size":100}
            ],
            "files_to_remove":[
            {"region_id":4402341478400,"file_id":"34b6ebb9-b8a5-4a4b-b744-56f67defad02","time_range":[{"value":1451609210000,"unit":"Millisecond"},{"value":1451609520000,"unit":"Millisecond"}],"level":0,"file_size":100}
            ]
        }"#;
        let _ = serde_json::from_str::<RegionEdit>(region_edit).unwrap();

        let region_edit = r#"{
            "flushed_entry_id":10,
            "flushed_sequence":10,
            "compaction_time_window":null,
            "files_to_add":[
            {"region_id":4402341478400,"file_id":"4b220a70-2b03-4641-9687-b65d94641208","time_range":[{"value":1451609210000,"unit":"Millisecond"},{"value":1451609520000,"unit":"Millisecond"}],"level":1,"file_size":100}
            ],
            "files_to_remove":[
            {"region_id":4402341478400,"file_id":"34b6ebb9-b8a5-4a4b-b744-56f67defad02","time_range":[{"value":1451609210000,"unit":"Millisecond"},{"value":1451609520000,"unit":"Millisecond"}],"level":0,"file_size":100}
            ]
        }"#;
        let _ = serde_json::from_str::<RegionEdit>(region_edit).unwrap();

        // Note: For backward compatibility, the test accepts a RegionChange without sst_format
        let region_change = r#" {
            "metadata":{
                "column_metadatas":[
                {"column_schema":{"name":"a","data_type":{"Int64":{}},"is_nullable":false,"is_time_index":false,"default_constraint":null,"metadata":{}},"semantic_type":"Tag","column_id":1},{"column_schema":{"name":"b","data_type":{"Float64":{}},"is_nullable":false,"is_time_index":false,"default_constraint":null,"metadata":{}},"semantic_type":"Field","column_id":2},{"column_schema":{"name":"c","data_type":{"Timestamp":{"Millisecond":null}},"is_nullable":false,"is_time_index":false,"default_constraint":null,"metadata":{}},"semantic_type":"Timestamp","column_id":3}
                ],
                "primary_key":[1],
                "region_id":5299989648942,
                "schema_version":0
            }
            }"#;
        let _ = serde_json::from_str::<RegionChange>(region_change).unwrap();

        let region_remove = r#"{"region_id":42}"#;
        let _ = serde_json::from_str::<RegionRemove>(region_remove).unwrap();

        let region_partition_expr_change = r#"{
            "partition_expr": "{\"expr\":\"x < 100\"}"
        }"#;
        let _ = serde_json::from_str::<RegionPartitionExprChange>(region_partition_expr_change)
            .unwrap();
    }

    #[test]
    fn test_region_manifest_compatibility() {
        // Test deserializing RegionManifest from old schema where FileId is a UUID string
        let region_manifest_json = r#"{
            "metadata": {
                "column_metadatas": [
                    {
                        "column_schema": {
                            "name": "a",
                            "data_type": {"Int64": {}},
                            "is_nullable": false,
                            "is_time_index": false,
                            "default_constraint": null,
                            "metadata": {}
                        },
                        "semantic_type": "Tag",
                        "column_id": 1
                    },
                    {
                        "column_schema": {
                            "name": "b",
                            "data_type": {"Float64": {}},
                            "is_nullable": false,
                            "is_time_index": false,
                            "default_constraint": null,
                            "metadata": {}
                        },
                        "semantic_type": "Field",
                        "column_id": 2
                    },
                    {
                        "column_schema": {
                            "name": "c",
                            "data_type": {"Timestamp": {"Millisecond": null}},
                            "is_nullable": false,
                            "is_time_index": false,
                            "default_constraint": null,
                            "metadata": {}
                        },
                        "semantic_type": "Timestamp",
                        "column_id": 3
                    }
                ],
                "primary_key": [1],
                "region_id": 4402341478400,
                "schema_version": 0
            },
            "files": {
                "4b220a70-2b03-4641-9687-b65d94641208": {
                    "region_id": 4402341478400,
                    "file_id": "4b220a70-2b03-4641-9687-b65d94641208",
                    "time_range": [
                        {"value": 1451609210000, "unit": "Millisecond"},
                        {"value": 1451609520000, "unit": "Millisecond"}
                    ],
                    "level": 1,
                    "file_size": 100
                },
                "34b6ebb9-b8a5-4a4b-b744-56f67defad02": {
                    "region_id": 4402341478400,
                    "file_id": "34b6ebb9-b8a5-4a4b-b744-56f67defad02",
                    "time_range": [
                        {"value": 1451609210000, "unit": "Millisecond"},
                        {"value": 1451609520000, "unit": "Millisecond"}
                    ],
                    "level": 0,
                    "file_size": 100
                }
            },
            "flushed_entry_id": 10,
            "flushed_sequence": 20,
            "manifest_version": 1,
            "truncated_entry_id": null,
            "compaction_time_window": null
        }"#;

        let manifest = serde_json::from_str::<RegionManifest>(region_manifest_json).unwrap();

        // Verify that the files were correctly deserialized
        assert_eq!(manifest.files.len(), 2);
        assert_eq!(manifest.flushed_entry_id, 10);
        assert_eq!(manifest.flushed_sequence, 20);
        assert_eq!(manifest.manifest_version, 1);

        // Verify that FileIds were correctly parsed from UUID strings
        let mut file_ids: Vec<String> = manifest.files.keys().map(|id| id.to_string()).collect();
        file_ids.sort_unstable();
        assert_eq!(
            file_ids,
            vec![
                "34b6ebb9-b8a5-4a4b-b744-56f67defad02",
                "4b220a70-2b03-4641-9687-b65d94641208",
            ]
        );

        // Roundtrip test with current FileId format
        let serialized_manifest = serde_json::to_string(&manifest).unwrap();
        let deserialized_manifest: RegionManifest =
            serde_json::from_str(&serialized_manifest).unwrap();
        assert_eq!(manifest, deserialized_manifest);
        assert_ne!(serialized_manifest, region_manifest_json);
    }

    #[test]
    fn test_region_truncate_compat() {
        // Test deserializing RegionTruncate from old schema
        let region_truncate_json = r#"{
            "region_id": 4402341478400,
            "truncated_entry_id": 10,
            "truncated_sequence": 20
        }"#;

        let truncate_v1: RegionTruncate = serde_json::from_str(region_truncate_json).unwrap();
        assert_eq!(truncate_v1.region_id, 4402341478400);
        assert_eq!(
            truncate_v1.kind,
            TruncateKind::All {
                truncated_entry_id: 10,
                truncated_sequence: 20,
            }
        );

        // Test deserializing RegionTruncate from new schema
        let region_truncate_v2_json = r#"{
    "region_id": 4402341478400,
    "files_to_remove": [
        {
            "region_id": 4402341478400,
            "file_id": "4b220a70-2b03-4641-9687-b65d94641208",
            "time_range": [
                {
                    "value": 1451609210000,
                    "unit": "Millisecond"
                },
                {
                    "value": 1451609520000,
                    "unit": "Millisecond"
                }
            ],
            "level": 1,
            "file_size": 100
        }
    ]
}"#;

        let truncate_v2: RegionTruncate = serde_json::from_str(region_truncate_v2_json).unwrap();
        assert_eq!(truncate_v2.region_id, 4402341478400);
        assert_eq!(
            truncate_v2.kind,
            TruncateKind::Partial {
                files_to_remove: vec![FileMeta {
                    region_id: RegionId::from_u64(4402341478400),
                    file_id: FileId::parse_str("4b220a70-2b03-4641-9687-b65d94641208").unwrap(),
                    time_range: (
                        Timestamp::new_millisecond(1451609210000),
                        Timestamp::new_millisecond(1451609520000)
                    ),
                    level: 1,
                    file_size: 100,
                    ..Default::default()
                }]
            }
        );
    }

    #[test]
    fn test_region_manifest_removed_files() {
        let region_metadata = r#"{
                "column_metadatas": [
                    {
                        "column_schema": {
                            "name": "a",
                            "data_type": {"Int64": {}},
                            "is_nullable": false,
                            "is_time_index": false,
                            "default_constraint": null,
                            "metadata": {}
                        },
                        "semantic_type": "Tag",
                        "column_id": 1
                    },
                    {
                        "column_schema": {
                            "name": "b",
                            "data_type": {"Float64": {}},
                            "is_nullable": false,
                            "is_time_index": false,
                            "default_constraint": null,
                            "metadata": {}
                        },
                        "semantic_type": "Field",
                        "column_id": 2
                    },
                    {
                        "column_schema": {
                            "name": "c",
                            "data_type": {"Timestamp": {"Millisecond": null}},
                            "is_nullable": false,
                            "is_time_index": false,
                            "default_constraint": null,
                            "metadata": {}
                        },
                        "semantic_type": "Timestamp",
                        "column_id": 3
                    }
                ],
                "primary_key": [1],
                "region_id": 4402341478400,
                "schema_version": 0
            }"#;

        let metadata: RegionMetadataRef =
            serde_json::from_str(region_metadata).expect("Failed to parse region metadata");
        let manifest = RegionManifest {
            metadata: metadata.clone(),
            files: Default::default(),
            flushed_entry_id: 0,
            flushed_sequence: 0,
            committed_sequence: None,
            manifest_version: 0,
            truncated_entry_id: None,
            compaction_time_window: None,
            removed_files: RemovedFilesRecord {
                removed_files: vec![RemovedFiles {
                    removed_at: 0,
                    files: HashSet::from([RemovedFile::File(
                        FileId::parse_str("4b220a70-2b03-4641-9687-b65d94641208").unwrap(),
                        None,
                    )]),
                }],
            },
            sst_format: FormatType::PrimaryKey,
            append_mode: None,
            pending_tails: Default::default(),
            series_indexes: Default::default(),
            handoff_floors: Default::default(),
            owner: None,
        };

        let json = serde_json::to_string(&manifest).unwrap();
        let new: RegionManifest = serde_json::from_str(&json).unwrap();

        assert_eq!(manifest, new);
    }

    #[test]
    fn test_remove_tracks_current_manifest_index_version() {
        let file_id = FileId::random();
        let current = FileMeta {
            region_id: RegionId::new(1, 1),
            file_id,
            available_indexes: smallvec::smallvec![crate::sst::file::IndexType::InvertedIndex],
            index_file_size: 1024,
            index_version: 2,
            ..Default::default()
        };
        let mut stale = current.clone();
        stale.available_indexes.clear();
        stale.index_file_size = 0;
        stale.index_version = 0;

        let mut builder = RegionManifestBuilder::default();
        builder.apply_edit(
            1,
            RegionEdit {
                files_to_add: vec![current.clone().into()],
                files_to_remove: Vec::new(),
                timestamp_ms: None,
                compaction_time_window: None,
                flushed_entry_id: None,
                flushed_sequence: None,
                committed_sequence: None,
                ..Default::default()
            },
        );
        builder.apply_edit(
            2,
            RegionEdit {
                files_to_add: Vec::new(),
                files_to_remove: vec![stale.clone()],
                timestamp_ms: Some(42),
                compaction_time_window: None,
                flushed_entry_id: None,
                flushed_sequence: None,
                committed_sequence: None,
                ..Default::default()
            },
        );

        assert_eq!(
            builder.removed_files.removed_files[0].files,
            HashSet::from([RemovedFile::File(file_id, Some(2))])
        );

        let mut builder = RegionManifestBuilder::default();
        builder.apply_edit(
            1,
            RegionEdit {
                files_to_add: vec![current.into()],
                files_to_remove: Vec::new(),
                timestamp_ms: None,
                compaction_time_window: None,
                flushed_entry_id: None,
                flushed_sequence: None,
                committed_sequence: None,
                ..Default::default()
            },
        );
        builder.apply_truncate(
            2,
            RegionTruncate {
                region_id: RegionId::new(1, 1),
                kind: TruncateKind::Partial {
                    files_to_remove: vec![stale],
                },
                timestamp_ms: Some(42),
            },
        );

        assert_eq!(
            builder.removed_files.removed_files[0].files,
            HashSet::from([RemovedFile::File(file_id, Some(2))])
        );
    }

    /// Test if old version can still be deserialized then serialized to the new version.
    #[test]
    fn test_old_region_manifest_compat() {
        #[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
        pub struct RegionManifestV1 {
            /// Metadata of the region.
            pub metadata: RegionMetadataRef,
            /// SST files.
            pub files: HashMap<FileId, FileMeta>,
            /// Last WAL entry id of flushed data.
            pub flushed_entry_id: EntryId,
            /// Last sequence of flushed data.
            pub flushed_sequence: SequenceNumber,
            /// Current manifest version.
            pub manifest_version: ManifestVersion,
            /// Last WAL entry id of truncated data.
            pub truncated_entry_id: Option<EntryId>,
            /// Inferred compaction time window.
            #[serde(with = "humantime_serde")]
            pub compaction_time_window: Option<Duration>,
        }

        let region_metadata = r#"{
                "column_metadatas": [
                    {
                        "column_schema": {
                            "name": "a",
                            "data_type": {"Int64": {}},
                            "is_nullable": false,
                            "is_time_index": false,
                            "default_constraint": null,
                            "metadata": {}
                        },
                        "semantic_type": "Tag",
                        "column_id": 1
                    },
                    {
                        "column_schema": {
                            "name": "b",
                            "data_type": {"Float64": {}},
                            "is_nullable": false,
                            "is_time_index": false,
                            "default_constraint": null,
                            "metadata": {}
                        },
                        "semantic_type": "Field",
                        "column_id": 2
                    },
                    {
                        "column_schema": {
                            "name": "c",
                            "data_type": {"Timestamp": {"Millisecond": null}},
                            "is_nullable": false,
                            "is_time_index": false,
                            "default_constraint": null,
                            "metadata": {}
                        },
                        "semantic_type": "Timestamp",
                        "column_id": 3
                    }
                ],
                "primary_key": [1],
                "region_id": 4402341478400,
                "schema_version": 0
            }"#;

        let metadata: RegionMetadataRef =
            serde_json::from_str(region_metadata).expect("Failed to parse region metadata");

        // first test v1 empty to new
        let v1 = RegionManifestV1 {
            metadata: metadata.clone(),
            files: HashMap::new(),
            flushed_entry_id: 0,
            flushed_sequence: 0,
            manifest_version: 0,
            truncated_entry_id: None,
            compaction_time_window: None,
        };
        let json = serde_json::to_string(&v1).unwrap();
        let new_from_old: RegionManifest = serde_json::from_str(&json).unwrap();
        assert_eq!(
            new_from_old,
            RegionManifest {
                metadata: metadata.clone(),
                files: Default::default(),
                removed_files: Default::default(),
                flushed_entry_id: 0,
                flushed_sequence: 0,
                committed_sequence: None,
                manifest_version: 0,
                truncated_entry_id: None,
                compaction_time_window: None,
                sst_format: FormatType::PrimaryKey,
                append_mode: None,
                pending_tails: Default::default(),
                series_indexes: Default::default(),
                handoff_floors: Default::default(),
                owner: None,
            }
        );

        let new_manifest = RegionManifest {
            metadata: metadata.clone(),
            files: Default::default(),
            removed_files: Default::default(),
            flushed_entry_id: 0,
            flushed_sequence: 0,
            committed_sequence: None,
            manifest_version: 0,
            truncated_entry_id: None,
            compaction_time_window: None,
            sst_format: FormatType::PrimaryKey,
            append_mode: None,
            pending_tails: Default::default(),
            series_indexes: Default::default(),
            handoff_floors: Default::default(),
            owner: None,
        };
        let json = serde_json::to_string(&new_manifest).unwrap();
        let old_from_new: RegionManifestV1 = serde_json::from_str(&json).unwrap();
        assert_eq!(
            old_from_new,
            RegionManifestV1 {
                metadata: metadata.clone(),
                files: HashMap::new(),
                flushed_entry_id: 0,
                flushed_sequence: 0,
                manifest_version: 0,
                truncated_entry_id: None,
                compaction_time_window: None,
            }
        );

        #[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
        pub struct RegionEditV1 {
            pub files_to_add: Vec<FileMeta>,
            pub files_to_remove: Vec<FileMeta>,
            #[serde(with = "humantime_serde")]
            pub compaction_time_window: Option<Duration>,
            pub flushed_entry_id: Option<EntryId>,
            pub flushed_sequence: Option<SequenceNumber>,
        }

        let json = serde_json::to_string(&RegionEditV1 {
            files_to_add: vec![],
            files_to_remove: vec![],
            compaction_time_window: None,
            flushed_entry_id: None,
            flushed_sequence: None,
        })
        .unwrap();
        let new_from_old: RegionEdit = serde_json::from_str(&json).unwrap();
        assert_eq!(
            RegionEdit {
                files_to_add: vec![],
                files_to_remove: vec![],
                timestamp_ms: None,
                compaction_time_window: None,
                flushed_entry_id: None,
                flushed_sequence: None,
                committed_sequence: None,
                ..Default::default()
            },
            new_from_old
        );

        // test new version with timestamp_ms set can deserialize to old version
        let new = RegionEdit {
            files_to_add: vec![],
            files_to_remove: vec![],
            timestamp_ms: Some(42),
            compaction_time_window: None,
            flushed_entry_id: None,
            flushed_sequence: None,
            committed_sequence: None,
            ..Default::default()
        };

        let new_json = serde_json::to_string(&new).unwrap();

        let old_from_new: RegionEditV1 = serde_json::from_str(&new_json).unwrap();
        assert_eq!(
            RegionEditV1 {
                files_to_add: vec![],
                files_to_remove: vec![],
                compaction_time_window: None,
                flushed_entry_id: None,
                flushed_sequence: None,
            },
            old_from_new
        );
    }

    #[test]
    fn test_region_change_backward_compatibility() {
        // Test that we can deserialize a RegionChange without sst_format
        let region_change_json = r#"{
            "metadata": {
                "column_metadatas": [
                    {"column_schema":{"name":"a","data_type":{"Int64":{}},"is_nullable":false,"is_time_index":false,"default_constraint":null,"metadata":{}},"semantic_type":"Tag","column_id":1},
                    {"column_schema":{"name":"b","data_type":{"Int64":{}},"is_nullable":false,"is_time_index":false,"default_constraint":null,"metadata":{}},"semantic_type":"Field","column_id":2},
                    {"column_schema":{"name":"c","data_type":{"Timestamp":{"Millisecond":null}},"is_nullable":false,"is_time_index":false,"default_constraint":null,"metadata":{}},"semantic_type":"Timestamp","column_id":3}
                ],
                "primary_key": [
                    1
                ],
                "region_id": 42,
                "schema_version": 0
            }
        }"#;

        let region_change: RegionChange = serde_json::from_str(region_change_json).unwrap();
        assert_eq!(region_change.sst_format, FormatType::PrimaryKey);

        // Test serialization and deserialization with sst_format
        let region_change = RegionChange {
            metadata: region_change.metadata.clone(),
            sst_format: FormatType::Flat,
            append_mode: None,
        };

        let serialized = serde_json::to_string(&region_change).unwrap();
        let deserialized: RegionChange = serde_json::from_str(&serialized).unwrap();
        assert_eq!(deserialized.sst_format, FormatType::Flat);
    }

    #[test]
    fn test_removed_file_compatibility() {
        let file_id = FileId::random();
        // Case 1: Deserialize from FileId string (Legacy format)
        let json_str = format!("\"{}\"", file_id);
        let removed_file: RemovedFile = serde_json::from_str(&json_str).unwrap();
        assert_eq!(removed_file, RemovedFile::File(file_id, None));

        // Case 2: Deserialize from new format (File)
        let removed_file_v2 = RemovedFile::File(file_id, Some(10));
        let json_v2 = serde_json::to_string(&removed_file_v2).unwrap();
        let deserialized_v2: RemovedFile = serde_json::from_str(&json_v2).unwrap();
        assert_eq!(removed_file_v2, deserialized_v2);

        // Case 3: Deserialize from new format (Index)
        let removed_index = RemovedFile::Index(file_id, 20);
        let json_index = serde_json::to_string(&removed_index).unwrap();
        let deserialized_index: RemovedFile = serde_json::from_str(&json_index).unwrap();
        assert_eq!(removed_index, deserialized_index);

        // Case 4: Round-trip serialization/deserialization of new enum format with None as index version
        let removed_file = RemovedFile::File(file_id, None);
        let json = serde_json::to_string(&removed_file).unwrap();
        let deserialized: RemovedFile = serde_json::from_str(&json).unwrap();
        assert_eq!(removed_file, deserialized);

        // Case 5: Deserialize mixed set in RemovedFilesRecord
        // This simulates a Set<RemovedFile> which might contain old strings or new objects if manually constructed or from old versions.
        // Actually, if it was HashSet<FileId>, the JSON is ["id1", "id2"].
        // If it is HashSet<RemovedFile>, the JSON is [{"File":...}, "id2"] if mixed (which shouldn't happen usually but good to test).

        let json_set = format!("[\"{}\"]", file_id);
        let removed_files_set: HashSet<RemovedFile> = serde_json::from_str(&json_set).unwrap();
        assert!(removed_files_set.contains(&RemovedFile::File(file_id, None)));
    }

    /// It is intentionally acceptable to ignore the legacy `file_ids` field when
    /// deserializing [`RemovedFiles`].
    ///
    /// In older manifests, `file_ids` recorded the set of SSTable files that were
    /// candidates for garbage collection at a given `removed_at` timestamp. The
    /// newer format stores this information in the `files` field instead. When we
    /// deserialize an old manifest entry into the new struct, we *drop* the
    /// `file_ids` field instead of trying to recover or merge it.
    ///
    /// Dropping `file_ids` does **not** risk deleting live data: a file is only
    /// physically removed when it is both (a) no longer referenced by any region
    /// metadata and (b) selected by the GC worker as safe to delete. Losing the
    /// historical list of candidate `file_ids` merely means some obsolete files
    /// may stay on disk longer than strictly necessary.
    ///
    /// The GC worker periodically scans storage (e.g. by walking the data
    /// directories and/or consulting the latest manifest) to discover files that
    /// are no longer referenced anywhere. Any files that were only referenced via
    /// the dropped `file_ids` field will be rediscovered during these scans and
    /// eventually deleted. Thus the system converges to a correct, fully-collected
    /// state without relying on `file_ids`, and the only potential impact of
    /// ignoring it is temporary disk space overhead, not data loss.
    #[test]
    fn test_removed_files_backward_compatibility() {
        // Define the old version struct with file_ids field
        #[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
        struct OldRemovedFiles {
            pub removed_at: i64,
            pub file_ids: HashSet<FileId>,
        }

        // Create an old version instance
        let mut file_ids = HashSet::new();
        file_ids.insert(FileId::random());
        file_ids.insert(FileId::random());

        let old_removed_files = OldRemovedFiles {
            removed_at: 1234567890,
            file_ids,
        };

        // Serialize the old version
        let old_json = serde_json::to_string(&old_removed_files).unwrap();

        // Try to deserialize into new version - file_ids should be ignored
        let result: Result<RemovedFiles, _> = serde_json::from_str(&old_json);

        // This should succeed and create a default RemovedFiles (empty files set)
        assert!(result.is_ok(), "{:?}", result);
        let removed_files = result.unwrap();
        assert_eq!(removed_files.removed_at, 1234567890);
        assert!(removed_files.files.is_empty());

        // Test that new format still works
        let file_id = FileId::random();
        let new_json = format!(
            r#"{{
            "removed_at": 1234567890,
            "files": ["{}"]
        }}"#,
            file_id
        );

        let result: Result<RemovedFiles, _> = serde_json::from_str(&new_json);
        assert!(result.is_ok());
        let removed_files = result.unwrap();
        assert_eq!(removed_files.removed_at, 1234567890);
        assert_eq!(removed_files.files.len(), 1);
        assert!(
            removed_files
                .files
                .contains(&RemovedFile::File(file_id, None))
        );
    }

    fn wal_recovery_edit(
        flushed_entry_id: Option<EntryId>,
        wal_recovery: WalRecoveryEdit,
    ) -> RegionEdit {
        RegionEdit {
            files_to_add: vec![],
            files_to_remove: vec![],
            timestamp_ms: None,
            compaction_time_window: None,
            flushed_entry_id,
            flushed_sequence: None,
            committed_sequence: None,
            wal_recovery,
            ..Default::default()
        }
    }

    fn manifest_builder() -> RegionManifestBuilder {
        let mut builder = RegionManifestBuilder::default();
        builder.apply_change(
            0,
            RegionChange {
                metadata: Arc::new(crate::manifest::tests::utils::basic_region_metadata()),
                sst_format: FormatType::PrimaryKey,
                append_mode: None,
            },
        );
        builder
    }

    #[test]
    fn test_large_manifest_json_round_trip() {
        let mut manifest = manifest_builder().try_build().unwrap();
        let mut edit = RegionEdit::default();
        for i in 0..=codec::FILE_BATCH_SIZE as u128 {
            let file = FileMeta {
                file_id: FileId::from_bytes(i.to_be_bytes()),
                file_size: i as u64,
                ..Default::default()
            };
            let file = FileMetaRef::from(file);
            manifest.files.insert(file.file_id, file.clone());
            edit.files_to_add.push(file);
        }
        let id = manifest.metadata.region_id;
        let target_manifest = manifest_builder().try_build().unwrap();
        let blobs = manifest
            .encode_shared_files([(id, target_manifest)].into())
            .unwrap();
        let staging = blobs[0].1.to_vec();
        assert_eq!(manifest, RegionManifest::decode(&staging).unwrap());
        assert_eq!(manifest, serde_json::from_slice(&staging).unwrap());
        let mut short = vec![0; staging.len() / 2];
        let error = codec::encode_to(short.as_mut_slice(), &manifest).unwrap_err();
        assert_eq!(Some(std::io::ErrorKind::WriteZero), error.io_error_kind());

        let checkpoint = RegionCheckpoint {
            last_version: 42,
            compacted_actions: 7,
            checkpoint: Some(manifest),
        };
        let bytes = serde_json::to_vec(&checkpoint).unwrap();
        assert_eq!(bytes, checkpoint.encode().unwrap());
        assert_eq!(checkpoint, RegionCheckpoint::decode(&bytes).unwrap());
        codec::assert_decode_attempts::<RegionCheckpoint>(&bytes, 1);

        let actions = RegionMetaActionList::with_action(RegionMetaAction::Edit(edit));
        let mut bytes = serde_json::to_vec(&actions).unwrap();
        assert_eq!(bytes, actions.encode().unwrap());
        assert_eq!(actions, RegionMetaActionList::decode(&bytes).unwrap());
        codec::assert_decode_attempts::<RegionMetaActionList>(&bytes, 1);

        // The inner file error must still point into the original document.
        let key = b"\"file_size\":";
        let at = bytes.windows(key.len()).rposition(|w| w == key).unwrap() + key.len();
        bytes[at] = b'-';
        codec::assert_decode_attempts::<RegionMetaActionList>(&bytes, 2);
        let expected = serde_json::from_slice::<RegionMetaActionList>(&bytes).unwrap_err();
        let crate::error::Error::SerdeJson { error, .. } =
            RegionMetaActionList::decode(&bytes).unwrap_err()
        else {
            panic!("expected a JSON error");
        };
        assert_eq!(expected.to_string(), error.to_string());
    }

    #[test]
    fn test_duplicate_file_across_json_batches() {
        let manifest = manifest_builder().try_build().unwrap();
        let id = FileId::from_bytes([1; 16]);
        let mut file = FileMeta {
            file_id: id,
            file_size: 1,
            ..Default::default()
        };
        let key = serde_json::to_string(&id).unwrap();
        let entry = format!("{key}:{},", serde_json::to_string(&file).unwrap());
        file.file_size = 2;
        let files = format!(
            "\"files\":{{{}{key}:{}}}",
            entry.repeat(codec::FILE_BATCH_SIZE),
            serde_json::to_string(&file).unwrap()
        );
        let json = serde_json::to_string(&manifest)
            .unwrap()
            .replace("\"files\":{}", &files);
        let decoded = RegionManifest::decode(json.as_bytes()).unwrap();
        assert_eq!(1, decoded.files.len());
        assert_eq!(2, decoded.files[&id].file_size);
    }

    #[test]
    fn test_narthex_manifest_fixture() {
        let bytes = include_bytes!("../../../../tests/compatibility/manifest/narthex/delta.json");
        let (_, _, edit) = RegionMetaActionList::decode(bytes)
            .unwrap()
            .split_region_change_and_edit();
        let encoded = serde_json::to_value(&edit).unwrap();
        assert!(encoded["files_to_add"][0]["format"]["narthex_samples"].is_object());
        assert!(encoded["series_indexes_to_add"][0]["format"]["narthex_series_index"].is_object());
        let mut builder = manifest_builder();
        assert_eq!(edit.files_to_add.len(), 2);
        assert_eq!(edit.series_indexes_to_add.len(), 1);
        let index = edit.series_indexes_to_add[0].clone();
        assert!(index.valid_inventory());
        // Older readers expect plain FileMeta arrays, with no reference wrapper.
        for (field, files) in [
            ("files_to_add", &edit.files_to_add),
            ("series_indexes_to_add", &edit.series_indexes_to_add),
        ] {
            let owned: Vec<FileMeta> = serde_json::from_value(encoded[field].clone()).unwrap();
            assert!(owned.iter().eq(files.iter().map(AsRef::as_ref)));
        }
        // Old writers could include a per-file coverage flag. New readers accept
        // those manifests and omit the obsolete field when serializing them.
        assert!(
            encoded["files_to_add"][0]["format"]["narthex_samples"]
                .get("series_index_covered")
                .is_none()
        );

        let first = edit.files_to_add[0].clone();
        // Sequence trust follows file ownership without format-specific metadata.
        assert!(!first.is_effective_target_sequence_trusted(first.region_id));
        let foreign_target = RegionId::new(first.region_id.table_id(), 99);
        assert!(first.is_effective_target_sequence_trusted(foreign_target));
        builder.apply_edit(1, edit);
        let checkpoint = builder.try_build().unwrap();
        let encoded = serde_json::to_vec(&checkpoint).unwrap();
        let restored = RegionManifest::decode(&encoded).unwrap();
        assert_eq!(checkpoint, restored);
        assert_eq!(restored.series_indexes[&index.file_id], index);
        let mut builder =
            RegionManifestBuilder::with_checkpoint(Some(restored), Default::default());
        builder.apply_edit(
            2,
            RegionEdit {
                files_to_remove: vec![first.as_ref().clone()],
                ..Default::default()
            },
        );
        let replaced = builder.try_build().unwrap();
        assert_eq!(replaced.files.len(), 1);
        assert_eq!(replaced.series_indexes[&index.file_id], index);
        assert_eq!(checkpoint.series_indexes.len(), 1);
        let id = index.file_id();
        let mut builder =
            RegionManifestBuilder::with_checkpoint(Some(replaced), Default::default());
        builder.apply_edit(
            3,
            RegionEdit {
                series_indexes_to_remove: vec![id],
                ..Default::default()
            },
        );
        let empty = builder.try_build().unwrap();
        let restored = RegionManifest::decode(&serde_json::to_vec(&empty).unwrap()).unwrap();
        assert!(restored.series_indexes.is_empty());
        let legacy =
            include_bytes!("../../../../tests/compatibility/manifest/region_edit/legacy-edit.json");
        let (_, _, legacy) = RegionMetaActionList::decode(legacy)
            .unwrap()
            .split_region_change_and_edit();
        assert!(
            legacy
                .files_to_add
                .iter()
                .all(|file| matches!(file.format, file::FileFormat::Parquet))
        );
        assert!(legacy.series_indexes_to_add.is_empty());
    }

    #[test]
    fn test_removed_series_index_tracks_puffin_generation() {
        let bytes = include_bytes!("../../../../tests/compatibility/manifest/narthex/delta.json");
        let (_, _, mut edit) = RegionMetaActionList::decode(bytes)
            .unwrap()
            .split_region_change_and_edit();
        let series = edit.series_indexes_to_add[0].make_mut();
        series.available_indexes.push(file::IndexType::HllIndex);
        series.index_version = 7;
        let id = series.file_id();
        let mut builder = manifest_builder();
        builder.apply_edit(1, edit);
        let snapshot = builder.series_indexes.clone();
        let stale =
            file::RegionFileId::new(RegionId::new(id.region_id().table_id(), 99), id.file_id());
        builder.apply_edit(
            2,
            RegionEdit {
                series_indexes_to_remove: vec![stale],
                ..Default::default()
            },
        );
        // Compare the map slots, since a detached shard still shares the underlying metadata.
        assert!(std::ptr::eq(
            &snapshot[&id.file_id()],
            &builder.series_indexes[&id.file_id()]
        ));
        assert!(builder.removed_files.removed_files.is_empty());

        builder.apply_edit(
            3,
            RegionEdit {
                series_indexes_to_remove: vec![id],
                ..Default::default()
            },
        );
        assert_eq!(
            builder.removed_files.removed_files.last().unwrap().files,
            HashSet::from([
                RemovedFile::Narthex(id.file_id()),
                RemovedFile::Index(id.file_id(), 7),
            ])
        );
    }

    #[test]
    fn test_checkpoint_sharing_preserves_owned_allocations() {
        let mut checkpoint = manifest_builder().try_build().unwrap();
        let expr = partition::expr::col("tag").lt(datatypes::value::Value::UInt32(10));
        let mut allocations = HashMap::new();
        for _ in 0..4 {
            let meta = FileMetaRef::from(FileMeta {
                region_id: RegionId::new(1, 1),
                file_id: FileId::random(),
                indexes: vec![crate::sst::file::ColumnIndexMetadata::default()],
                partition_expr: Some(expr.clone().into()),
                ..Default::default()
            });
            allocations.insert(
                meta.file_id,
                (std::ptr::from_ref(meta.as_ref()), meta.indexes.as_ptr()),
            );
            checkpoint.files.insert(meta.file_id, meta);
        }
        let interner = Arc::new(crate::sst::file_metadata::FileMetadataInterner::default());
        let manifest = RegionManifestBuilder::with_checkpoint(Some(checkpoint), interner.clone())
            .try_build()
            .unwrap();
        let expression = manifest
            .files
            .values()
            .next()
            .unwrap()
            .partition_expr
            .as_ref()
            .unwrap();
        for meta in manifest.files.values() {
            assert_eq!(
                allocations[&meta.file_id],
                (std::ptr::from_ref(meta.as_ref()), meta.indexes.as_ptr())
            );
            assert!(MetadataRef::ptr_eq(
                expression,
                meta.partition_expr.as_ref().unwrap()
            ));
        }
        let decoded = serde_json::from_slice(&serde_json::to_vec(&manifest).unwrap()).unwrap();
        let recovered = RegionManifestBuilder::with_checkpoint(Some(decoded), interner)
            .try_build()
            .unwrap();
        for (id, meta) in &manifest.files {
            assert!(MetadataRef::ptr_eq(meta, &recovered.files[id]));
        }
    }

    #[test]
    fn test_pending_tails_change_only_when_set() {
        let mut builder = manifest_builder();
        builder.apply_edit(
            1,
            wal_recovery_edit(
                None,
                WalRecoveryEdit {
                    pending_tails: Some(vec![tail(1, 10, 20)]),
                    handoff_floor: None,
                },
            ),
        );
        builder.apply_edit(2, wal_recovery_edit(Some(5), WalRecoveryEdit::default()));
        assert_eq!(builder.pending_tails, vec![tail(1, 10, 20)]);

        builder.apply_edit(
            3,
            wal_recovery_edit(
                None,
                WalRecoveryEdit {
                    pending_tails: Some(vec![]),
                    handoff_floor: None,
                },
            ),
        );
        assert!(builder.pending_tails.is_empty());
    }

    #[test]
    fn test_flushed_entry_id_drops_reached_floors_and_keeps_tails() {
        let mut builder = manifest_builder();
        for (node_id, entry_id) in [(1, 20), (2, 30)] {
            builder.apply_edit(
                1,
                wal_recovery_edit(
                    None,
                    WalRecoveryEdit {
                        pending_tails: Some(vec![tail(1, 10, 20)]),
                        handoff_floor: Some(HandoffFloor { node_id, entry_id }),
                    },
                ),
            );
        }
        builder.apply_edit(2, wal_recovery_edit(Some(20), WalRecoveryEdit::default()));

        let manifest = builder.try_build().unwrap();
        assert_eq!(manifest.pending_tails, vec![tail(1, 10, 20)]);
        assert_eq!(manifest.handoff_floors, BTreeMap::from([(2, 30)]));
    }

    #[test]
    fn test_truncate_drops_reached_floors() {
        let mut builder = manifest_builder();
        builder.apply_edit(
            1,
            wal_recovery_edit(
                None,
                WalRecoveryEdit {
                    pending_tails: None,
                    handoff_floor: Some(HandoffFloor {
                        node_id: 1,
                        entry_id: 20,
                    }),
                },
            ),
        );
        builder.apply_truncate(
            2,
            RegionTruncate {
                region_id: RegionId::new(1, 1),
                kind: TruncateKind::All {
                    truncated_entry_id: 20,
                    truncated_sequence: 20,
                },
                timestamp_ms: None,
            },
        );

        assert!(builder.try_build().unwrap().handoff_floors.is_empty());
    }

    #[test]
    fn test_wal_replay_start() {
        let mut builder = manifest_builder();
        // Node 1 was handed off at 40 after its first tail, so its second tail starts
        // there and entries in (20, 40] belong to no tail.
        builder.apply_edit(
            1,
            wal_recovery_edit(
                Some(10),
                WalRecoveryEdit {
                    pending_tails: Some(vec![tail(1, 10, 20), tail(2, 30, 60), tail(1, 40, 50)]),
                    handoff_floor: Some(HandoffFloor {
                        node_id: 1,
                        entry_id: 40,
                    }),
                },
            ),
        );
        builder.apply_edit(
            2,
            wal_recovery_edit(
                None,
                WalRecoveryEdit {
                    pending_tails: None,
                    handoff_floor: Some(HandoffFloor {
                        node_id: 3,
                        entry_id: 40,
                    }),
                },
            ),
        );
        let manifest = builder.try_build().unwrap();

        assert_eq!(manifest.wal_replay_start(Some(1)), 50);
        assert_eq!(manifest.wal_replay_start(Some(2)), 60);
        assert_eq!(manifest.wal_replay_start(Some(3)), 40);
        assert_eq!(manifest.wal_replay_start(Some(4)), 10);
        assert_eq!(manifest.wal_replay_start(None), 10);
    }

    const PENDING_TAILS_DELTA: &str =
        include_str!("../../../../tests/compatibility/manifest/pending_tails/delta.json");
    const PENDING_TAILS_CHECKPOINT: &str =
        include_str!("../../../../tests/compatibility/manifest/pending_tails/checkpoint.json");

    fn fixture_pending_tails() -> Vec<PendingTail> {
        vec![
            tail(1, 1 << 32, (1 << 32) + 5),
            PendingTail {
                upto_kind: UptoKind::Listed,
                ..tail(2, 2 << 32, 3 << 32)
            },
        ]
    }

    #[test]
    fn test_pending_tails_fixtures() {
        let delta = PENDING_TAILS_DELTA.trim_end();
        let actions = RegionMetaActionList::decode(delta.as_bytes()).unwrap();
        let [RegionMetaAction::Edit(edit)] = actions.actions.as_slice() else {
            panic!("unexpected actions: {actions:?}");
        };
        let expected = WalRecoveryEdit {
            pending_tails: Some(fixture_pending_tails()),
            handoff_floor: Some(HandoffFloor {
                node_id: 3,
                entry_id: 4 << 32,
            }),
        };
        assert_eq!(edit.wal_recovery, expected);
        assert_eq!(actions.encode().unwrap(), delta.as_bytes());

        let checkpoint = PENDING_TAILS_CHECKPOINT.trim_end();
        let decoded = RegionCheckpoint::decode(checkpoint.as_bytes()).unwrap();
        let manifest = decoded.checkpoint.as_ref().unwrap();
        assert_eq!(manifest.pending_tails, fixture_pending_tails());
        assert_eq!(manifest.handoff_floors, BTreeMap::from([(3, 4 << 32)]));
        let encoded: serde_json::Value =
            serde_json::from_slice(&decoded.encode().unwrap()).unwrap();
        let frozen: serde_json::Value = serde_json::from_str(checkpoint).unwrap();
        for key in ["pending_tails", "handoff_floors"] {
            assert_eq!(encoded["checkpoint"][key], frozen["checkpoint"][key]);
        }
    }

    /// The shape of [RegionEdit] before it had series indexes, pending tails or an owner.
    #[derive(Serialize, Deserialize)]
    struct OldRegionEdit {
        files_to_add: Vec<FileMeta>,
        files_to_remove: Vec<FileMeta>,
        #[serde(default)]
        timestamp_ms: Option<i64>,
        #[serde(with = "humantime_serde")]
        compaction_time_window: Option<Duration>,
        flushed_entry_id: Option<EntryId>,
        flushed_sequence: Option<SequenceNumber>,
        committed_sequence: Option<SequenceNumber>,
    }

    /// The shape of [RegionManifest] before it had series indexes, pending tails or an owner.
    #[derive(Serialize, Deserialize)]
    struct OldRegionManifest {
        metadata: RegionMetadataRef,
        files: HashMap<FileId, FileMeta>,
        #[serde(default)]
        removed_files: RemovedFilesRecord,
        flushed_entry_id: EntryId,
        flushed_sequence: SequenceNumber,
        committed_sequence: Option<SequenceNumber>,
        manifest_version: ManifestVersion,
        truncated_entry_id: Option<EntryId>,
        #[serde(with = "humantime_serde")]
        compaction_time_window: Option<Duration>,
        #[serde(default)]
        sst_format: FormatType,
        #[serde(default)]
        append_mode: Option<bool>,
    }

    /// Decodes a delta and a checkpoint with the old shapes, and returns the edit and manifest
    /// decoded from what those shapes write back, which must encode exactly as they do.
    fn rewrite_with_old_shapes(delta: &str, checkpoint: &str) -> (RegionEdit, RegionManifest) {
        let delta: serde_json::Value = serde_json::from_str(delta).unwrap();
        let old_edit: OldRegionEdit =
            serde_json::from_value(delta["actions"][0]["Edit"].clone()).unwrap();
        let old_json = serde_json::to_string(&old_edit).unwrap();
        let edit: RegionEdit = serde_json::from_str(&old_json).unwrap();
        assert_eq!(serde_json::to_string(&edit).unwrap(), old_json);

        let checkpoint: serde_json::Value = serde_json::from_str(checkpoint).unwrap();
        let old_manifest: OldRegionManifest =
            serde_json::from_value(checkpoint["checkpoint"].clone()).unwrap();
        let old_json = serde_json::to_string(&old_manifest).unwrap();
        let manifest: RegionManifest = serde_json::from_str(&old_json).unwrap();
        assert_eq!(serde_json::to_string(&manifest).unwrap(), old_json);
        (edit, manifest)
    }

    /// Checks the fixtures against the shapes before pending tails were added.
    #[test]
    fn test_pending_tails_old_shape_compat() {
        let (edit, manifest) =
            rewrite_with_old_shapes(PENDING_TAILS_DELTA, PENDING_TAILS_CHECKPOINT);
        assert_eq!(edit.committed_sequence, Some((1 << 40) + 5));
        assert_eq!(edit.wal_recovery, WalRecoveryEdit::default());
        assert_eq!(manifest.flushed_entry_id, 1 << 32);
        assert!(manifest.pending_tails.is_empty() && manifest.handoff_floors.is_empty());
    }

    const REGION_OWNER_DELTA: &str =
        include_str!("../../../../tests/compatibility/manifest/region_owner/delta.json");
    const REGION_OWNER_CHECKPOINT: &str =
        include_str!("../../../../tests/compatibility/manifest/region_owner/checkpoint.json");

    fn fixture_owner() -> RegionOwner {
        RegionOwner {
            owner_term: (1 << 32) + 5,
            node_id: 2,
            node_epoch: 1762732800000,
        }
    }

    #[test]
    fn test_region_owner_fixtures() {
        let actions = RegionMetaActionList::decode(REGION_OWNER_DELTA.as_bytes()).unwrap();
        let [RegionMetaAction::Edit(edit)] = actions.actions.as_slice() else {
            panic!("unexpected actions: {actions:?}");
        };
        assert_eq!(edit.owner, Some(fixture_owner()));
        let encoded: serde_json::Value =
            serde_json::from_slice(&actions.encode().unwrap()).unwrap();
        let frozen: serde_json::Value = serde_json::from_str(REGION_OWNER_DELTA).unwrap();
        assert_eq!(encoded, frozen);

        let decoded = RegionCheckpoint::decode(REGION_OWNER_CHECKPOINT.as_bytes()).unwrap();
        assert_eq!(
            decoded.checkpoint.as_ref().unwrap().owner,
            Some(fixture_owner())
        );
        let encoded: serde_json::Value =
            serde_json::from_slice(&decoded.encode().unwrap()).unwrap();
        let frozen: serde_json::Value = serde_json::from_str(REGION_OWNER_CHECKPOINT).unwrap();
        assert_eq!(
            encoded["checkpoint"]["owner"],
            frozen["checkpoint"]["owner"]
        );
    }

    /// Checks the fixtures against shapes that do not know the owner. It is the only field of the
    /// fixtures that those shapes lack.
    #[test]
    fn test_region_owner_old_shape_compat() {
        let (edit, manifest) = rewrite_with_old_shapes(REGION_OWNER_DELTA, REGION_OWNER_CHECKPOINT);
        assert_eq!(edit.owner, None);
        assert_eq!(manifest.owner, None);
    }

    /// An edit shape that knows the WAL recovery fields but not the owner finds the owner among
    /// the keys left for its flattened fields.
    #[test]
    fn test_flattened_old_edit_ignores_owner() {
        #[derive(Serialize, Deserialize)]
        struct OldRegionEditWithWalRecovery {
            #[serde(flatten)]
            edit: OldRegionEdit,
            #[serde(flatten)]
            wal_recovery: WalRecoveryEdit,
        }

        let frozen = RegionMetaActionList::decode(PENDING_TAILS_DELTA.as_bytes()).unwrap();
        let [RegionMetaAction::Edit(without_owner)] = frozen.actions.as_slice() else {
            panic!("unexpected actions: {frozen:?}");
        };
        let with_owner = RegionEdit {
            owner: Some(fixture_owner()),
            ..without_owner.clone()
        };
        let json = serde_json::to_string(&with_owner).unwrap();
        let old_edit: OldRegionEditWithWalRecovery = serde_json::from_str(&json).unwrap();
        assert_eq!(old_edit.wal_recovery, without_owner.wal_recovery);
        let old_json = serde_json::to_string(&old_edit).unwrap();
        let edit: RegionEdit = serde_json::from_str(&old_json).unwrap();
        assert_eq!(&edit, without_owner);
    }

    /// Returns an edit whose owner differs from that of [`owner_edit`] in every value and has a
    /// smaller term.
    fn other_owner_edit() -> RegionEdit {
        RegionEdit {
            owner: Some(RegionOwner {
                owner_term: 0,
                node_id: 2,
                node_epoch: 50,
            }),
            ..Default::default()
        }
    }

    #[test]
    fn test_owner_changes_only_when_an_edit_carries_it() {
        let mut builder = manifest_builder();
        let mut metadata = builder.metadata.as_deref().unwrap().clone();
        let region_id = metadata.region_id;
        metadata.schema_version += 1;
        let schema_version = metadata.schema_version;
        let change = RegionChange {
            metadata: metadata.into(),
            sst_format: FormatType::PrimaryKey,
            append_mode: None,
        };
        let expr = partition::expr::col("pk").lt(datatypes::value::Value::from("m"));
        let partition_expr = Some(expr.as_json_str().unwrap());
        let partition_expr_change = RegionPartitionExprChange {
            partition_expr: partition_expr.clone(),
        };
        let files = [FileId::random(), FileId::random()].map(|file_id| FileMeta {
            file_id,
            ..Default::default()
        });
        let first = owner_edit().owner;

        builder.apply_edit(
            1,
            RegionEdit {
                files_to_add: files.iter().cloned().map(Into::into).collect(),
                ..owner_edit()
            },
        );
        assert_eq!(builder.owner, first);
        builder.apply_edit(2, RegionEdit::default());
        assert_eq!(builder.owner, first);
        builder.apply_change(3, change);
        let metadata = builder.metadata.as_ref().unwrap();
        assert_eq!(metadata.schema_version, schema_version);
        assert_eq!(builder.owner, first);
        builder.apply_partition_expr_change(4, partition_expr_change);
        let metadata = builder.metadata.as_ref().unwrap();
        assert_eq!(metadata.partition_expr, partition_expr);
        assert_eq!(builder.owner, first);
        let partial = TruncateKind::Partial {
            files_to_remove: files[..1].to_vec(),
        };
        let all = TruncateKind::All {
            truncated_entry_id: 1,
            truncated_sequence: 1,
        };
        for (kind, files_left) in [(partial, 1), (all, 0)] {
            let truncate = RegionTruncate {
                region_id,
                kind,
                timestamp_ms: None,
            };
            builder.apply_truncate(5, truncate);
            assert_eq!(builder.files.len(), files_left);
            assert_eq!(builder.owner, first);
        }

        // The last edit replaces the whole owner, even with a smaller term.
        builder.apply_edit(6, other_owner_edit());
        let manifest = builder.try_build().unwrap();
        assert_eq!(manifest.owner, other_owner_edit().owner);

        let mut builder =
            RegionManifestBuilder::from_shared_manifest(Some(manifest.clone()), Default::default());
        builder.apply_edit(6, other_owner_edit());
        assert_eq!(builder.try_build().unwrap(), manifest);
    }

    #[test]
    fn test_split_takes_the_last_owner() {
        let edits = [owner_edit(), other_owner_edit(), RegionEdit::default()];
        let actions = RegionMetaActionList::new(edits.map(RegionMetaAction::Edit).into());
        let (_, _, edit) = actions.split_region_change_and_edit();
        assert_eq!(edit.owner, other_owner_edit().owner);
    }
}
