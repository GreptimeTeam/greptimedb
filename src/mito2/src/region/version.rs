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

//! Version control of mito engine.
//!
//! Version is an immutable snapshot of region's metadata.
//!
//! To read latest data from `VersionControl`, we should
//! 1. Acquire `Version` from `VersionControl`.
//! 2. Then acquire last sequence.
//!
//! Reason: data may be flushed/compacted and some data with old sequence may be removed
//! and became invisible between step 1 and 2, so need to acquire version at first.

use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use common_telemetry::info;
use snafu::ensure;
use store_api::compaction_progress::l1_byte_ratio;
use store_api::metadata::RegionMetadataRef;
use store_api::storage::{RegionId, SequenceNumber};

use crate::error::{RegionPendingTailsSnafu, Result};
use crate::manifest::action::{PendingTail, RegionEdit, TruncateKind};
use crate::memtable::time_partition::TimePartitions;
use crate::memtable::version::{MemtableVersion, MemtableVersionRef};
use crate::memtable::{MemtableBuilderRef, MemtableId};
use crate::metrics::compaction_progress::{
    remove_region_sst_layout_metrics, set_region_compaction_progress, set_region_sst_layout,
};
use crate::region::options::RegionOptions;
use crate::region::{RegionState, RegionStateControl};
use crate::sst::file::{FileMeta, FileMetaRef, RegionFileId};
use crate::sst::file_purger::FilePurgerRef;
use crate::sst::version::{LevelMeta, SstVersion, SstVersionRef};
use crate::wal::EntryId;

/// Sequence of the files a repartition imports into a region it created, below the region's
/// first write.
pub(crate) const NEW_REGION_IMPORT_SEQUENCE: SequenceNumber = 1;

/// Controls metadata and sequence numbers for a region.
///
/// It manages metadata in a copy-on-write fashion. Any modification to a region's metadata
/// will generate a new [Version].
#[derive(Debug)]
pub(crate) struct VersionControl {
    data: RwLock<VersionControlData>,
    /// Publication state of this instance's sample SST layout gauges.
    sst_layout: Mutex<SstLayoutPublication>,
}

/// Publication state of one instance's sample SST layout gauges.
#[derive(Debug, Default)]
struct SstLayoutPublication {
    /// Whether this instance is the one in the live map.
    active: bool,
    /// Whether this instance wrote the time series and must remove it.
    published: bool,
}

impl VersionControl {
    /// Returns a new [VersionControl] with specific `version`.
    pub(crate) fn new(version: Version) -> VersionControl {
        // Initialize sequence and entry id from flushed sequence and entry id.
        let (flushed_sequence, flushed_entry_id) =
            (version.flushed_sequence, version.flushed_entry_id);
        // A repartition creates a region with its final partition expression and routes writes to
        // it before the import, so its first write already leaves room for the imported files.
        let partition_expr = version.metadata.partition_expr.as_deref();
        let last_sequence = if !version.options.preserve_row_sequence
            && partition_expr.is_some_and(|expr| !expr.is_empty())
        {
            flushed_sequence.max(NEW_REGION_IMPORT_SEQUENCE)
        } else {
            flushed_sequence
        };
        VersionControl {
            data: RwLock::new(VersionControlData {
                version: Arc::new(version),
                last_sequence,
                committed_sequence: flushed_sequence,
                last_entry_id: flushed_entry_id,
                is_dropped: false,
            }),
            sst_layout: Mutex::new(SstLayoutPublication::default()),
        }
    }

    /// Grants gauge publication to this instance and publishes the installed
    /// sample SST layout.
    ///
    /// Only the instance in the live map publishes, so a region that is reopened
    /// or replaced keeps a single set of time series.
    pub(crate) fn activate_sst_layout_metrics(&self) {
        let mut publication = self.lock_sst_layout();
        publication.active = true;
        self.write_sst_layout(&mut publication);
    }

    /// Revokes publication and removes the time series this instance wrote.
    pub(crate) fn deactivate_sst_layout_metrics(&self) {
        let mut publication = self.lock_sst_layout();
        publication.active = false;
        if publication.published {
            publication.published = false;
            remove_region_sst_layout_metrics(self.region_id());
        }
    }

    fn lock_sst_layout(&self) -> std::sync::MutexGuard<'_, SstLayoutPublication> {
        // Metrics must keep working after an unrelated panic poisons the lock.
        self.sst_layout
            .lock()
            .unwrap_or_else(|error| error.into_inner())
    }

    /// Publishes the installed layout when this instance may publish.
    ///
    /// Callers must have dropped the data lock. The installed version is read
    /// while the publication lock is held, so a value computed from an older
    /// version can never overwrite a newer one.
    fn publish_sst_layout(&self) {
        let mut publication = self.lock_sst_layout();
        if publication.active {
            self.write_sst_layout(&mut publication);
        }
    }

    fn write_sst_layout(&self, publication: &mut SstLayoutPublication) {
        let version = self.data.read().unwrap().version.clone();
        let region_id = version.metadata.region_id;
        let levels = version.ssts.levels();
        // The ratio is defined on the two levels; the gauges follow the level
        // array so a third level would report without touching this function.
        let l0_bytes = levels.first().map_or(0, LevelMeta::total_bytes);
        let l1_bytes = levels.get(1).map_or(0, LevelMeta::total_bytes);
        set_region_compaction_progress(region_id, l1_byte_ratio(l0_bytes, l1_bytes));
        for level in levels {
            set_region_sst_layout(
                region_id,
                level.level,
                level.file_count(),
                level.total_bytes(),
            );
        }
        publication.published = true;
    }

    /// Returns the id of the region controlled by this instance.
    pub(crate) fn region_id(&self) -> RegionId {
        self.data.read().unwrap().version.metadata.region_id
    }

    /// Returns current copy of data.
    pub(crate) fn current(&self) -> VersionControlData {
        self.data.read().unwrap().clone()
    }

    /// Samples the role while the version is pinned by the read lock.
    pub(super) fn current_with_state(
        &self,
        state_control: &RegionStateControl,
    ) -> (VersionControlData, RegionState) {
        let data = self.data.read().unwrap();
        let state = state_control.current_state();
        (data.clone(), state)
    }

    /// Updates last sequence number to the maximum.
    pub(crate) fn update_last_sequence(&self, seq: SequenceNumber) {
        let mut data = self.data.write().unwrap();
        data.last_sequence = data.last_sequence.max(seq);
    }

    /// Updates the `committed_sequence` of version.
    pub(crate) fn set_committed_sequence(&self, seq: SequenceNumber) {
        let mut data = self.data.write().unwrap();
        data.committed_sequence = data.committed_sequence.max(seq);
        data.last_sequence = data.last_sequence.max(data.committed_sequence);
    }

    /// Updates committed sequence and entry id.
    pub(crate) fn set_sequence_and_entry_id(&self, seq: SequenceNumber, entry_id: EntryId) {
        let mut data = self.data.write().unwrap();
        data.committed_sequence = data.committed_sequence.max(seq);
        data.last_sequence = data.last_sequence.max(data.committed_sequence);
        data.last_entry_id = entry_id;
    }

    /// Updates last entry id.
    pub(crate) fn set_entry_id(&self, entry_id: EntryId) {
        let mut data = self.data.write().unwrap();
        data.last_entry_id = entry_id;
    }

    /// Sequence number of last committed data.
    pub(crate) fn committed_sequence(&self) -> SequenceNumber {
        self.data.read().unwrap().committed_sequence
    }

    /// Freezes the mutable memtable if it is not empty.
    pub(crate) fn freeze_mutable(&self) -> Result<()> {
        let version = self.current().version;
        let time_window = version.compaction_time_window;

        let Some(new_memtables) = version
            .memtables
            .freeze_mutable(&version.metadata, time_window)?
        else {
            return Ok(());
        };

        // Create a new version with memtable switched.
        let new_version = Arc::new(
            VersionBuilder::from_version(version)
                .memtables(new_memtables)
                .build(),
        );

        let mut version_data = self.data.write().unwrap();
        version_data.version = new_version;

        Ok(())
    }

    /// Applies region option changes and generates a new version.
    pub(crate) fn alter_options(&self, options: RegionOptions) {
        let version = self.current().version;
        let new_version = Arc::new(
            VersionBuilder::from_version(version)
                .options(options)
                .build(),
        );
        let mut version_data = self.data.write().unwrap();
        version_data.version = new_version;
        drop(version_data);
    }

    /// Apply edit to current version.
    ///
    /// If `edit` is None, only removes the specified memtables.
    pub(crate) fn apply_edit(
        &self,
        edit: Option<RegionEdit>,
        memtables_to_remove: &[MemtableId],
        purger: FilePurgerRef,
    ) {
        let version = self.current().version;
        let builder = VersionBuilder::from_version(version);
        let committed_sequence = edit.as_ref().and_then(|e| e.committed_sequence);
        // Only sample files carry the level that the progress counts.
        let sample_files_changed = edit
            .as_ref()
            .is_some_and(|edit| !edit.files_to_add.is_empty() || !edit.files_to_remove.is_empty());
        let builder = if let Some(edit) = edit {
            builder.apply_edit(edit, purger)
        } else {
            builder
        };
        let new_version = Arc::new(builder.remove_memtables(memtables_to_remove).build());

        let mut version_data = self.data.write().unwrap();
        version_data.committed_sequence = if let Some(committed_in_edit) = committed_sequence {
            version_data.committed_sequence.max(committed_in_edit)
        } else {
            version_data.committed_sequence
        };
        version_data.last_sequence = version_data
            .last_sequence
            .max(version_data.committed_sequence);
        version_data.version = new_version;
        drop(version_data);
        if sample_files_changed {
            self.publish_sst_layout();
        }
    }

    /// Mark all opened files as deleted and set the delete marker in [VersionControlData]
    pub(crate) fn mark_dropped(&self) {
        let version = self.current().version;
        let memtable_builder = version.memtables.mutable.memtable_builder().clone();
        let new_mutable =
            Self::new_mutable_from_version(&version, version.metadata.clone(), memtable_builder);

        let mut data = self.data.write().unwrap();
        data.is_dropped = true;
        data.version.ssts.mark_all_deleted();
        // Reset version so we can release the reference to memtables and SSTs.
        let new_version =
            Arc::new(VersionBuilder::new(version.metadata.clone(), new_mutable).build());
        data.version = new_version;
        drop(data);
    }

    /// Alter schema of the region.
    ///
    /// Only Narthex tag additions can reach here with buffered rows.
    pub(crate) fn alter_schema(&self, metadata: RegionMetadataRef) {
        let version = self.current().version;
        let memtables = if version.memtables.is_empty() {
            let builder = version.memtables.mutable.memtable_builder().clone();
            MemtableVersion::new(Self::new_mutable_from_version(
                &version,
                metadata.clone(),
                builder,
            ))
        } else {
            debug_assert_eq!(
                version.options.sst_format,
                Some(crate::sst::FormatType::Narthex)
            );
            version.memtables.with_added_tags(&metadata)
        };
        let new_version = Arc::new(
            VersionBuilder::from_version(version)
                .metadata(metadata)
                .memtables(memtables)
                .build(),
        );

        let mut version_data = self.data.write().unwrap();
        version_data.version = new_version;
        drop(version_data);
    }

    /// Alter metadata of the region without rebuilding memtables.
    pub(crate) fn alter_metadata(&self, metadata: RegionMetadataRef) {
        let version = self.current().version;
        let new_version = Arc::new(
            VersionBuilder::from_version(version)
                .metadata(metadata)
                .build(),
        );

        let mut version_data = self.data.write().unwrap();
        version_data.version = new_version;
        drop(version_data);
    }

    /// Alter schema and format of the region.
    ///
    /// It replaces existing mutable memtable with a memtable that uses the
    /// new format. Memtables of the version must be empty.
    pub(crate) fn alter_schema_and_format(
        &self,
        metadata: RegionMetadataRef,
        options: RegionOptions,
        memtable_builder: MemtableBuilderRef,
    ) {
        let version = self.current().version;
        // Use the new metadata to build `TimePartitions`.
        let new_mutable =
            Self::new_mutable_from_version(&version, metadata.clone(), memtable_builder);
        debug_assert!(version.memtables.mutable.is_empty());
        debug_assert!(version.memtables.immutables().is_empty());
        let new_version = Arc::new(
            VersionBuilder::from_version(version)
                .metadata(metadata)
                .options(options)
                .memtables(MemtableVersion::new(new_mutable))
                .build(),
        );

        let mut version_data = self.data.write().unwrap();
        version_data.version = new_version;
        drop(version_data);
    }

    /// Truncate current version.
    pub(crate) fn truncate(&self, truncate_kind: TruncateKind, series_indexes: Vec<RegionFileId>) {
        let version = self.current().version;

        match truncate_kind {
            TruncateKind::All {
                truncated_entry_id,
                truncated_sequence,
            } => {
                let memtable_builder = version.memtables.mutable.memtable_builder().clone();
                let new_mutable = Self::new_mutable_from_version(
                    &version,
                    version.metadata.clone(),
                    memtable_builder,
                );
                let new_version = Arc::new(
                    VersionBuilder::from_version(version)
                        .memtables(MemtableVersion::new(new_mutable))
                        .clear_files()
                        .flushed_entry_id(truncated_entry_id)
                        .flushed_sequence(truncated_sequence)
                        .truncated_entry_id(Some(truncated_entry_id))
                        .build(),
                );

                let mut version_data = self.data.write().unwrap();
                version_data.version.ssts.mark_all_deleted();
                version_data.version = new_version;
            }
            TruncateKind::Partial { files_to_remove } => {
                let mut builder =
                    VersionBuilder::from_version(version).remove_files(files_to_remove.into_iter());
                Arc::make_mut(&mut builder.ssts).remove_series_indexes(series_indexes.into_iter());
                self.data.write().unwrap().version = Arc::new(builder.build());
            }
        };
        self.publish_sst_layout();
    }

    /// Discards all memtables while preserving persisted SST files.
    pub(crate) fn discard_unflushed(
        &self,
        discarded_entry_id: EntryId,
        discarded_sequence: SequenceNumber,
    ) {
        let version = self.current().version;
        let memtable_builder = version.memtables.mutable.memtable_builder().clone();
        let new_mutable =
            Self::new_mutable_from_version(&version, version.metadata.clone(), memtable_builder);
        let new_version = Arc::new(
            VersionBuilder::from_version(version)
                .memtables(MemtableVersion::new(new_mutable))
                .flushed_entry_id(discarded_entry_id)
                .flushed_sequence(discarded_sequence)
                .build(),
        );

        let mut version_data = self.data.write().unwrap();
        version_data.version = new_version;
    }

    /// Overwrites the current version with a new version.
    pub(crate) fn overwrite_current(&self, version: VersionRef) {
        let mut version_data = self.data.write().unwrap();
        version_data.last_sequence = version_data.last_sequence.max(version.flushed_sequence);
        version_data.version = version;
        drop(version_data);
        self.publish_sst_layout();
    }

    fn new_mutable_from_version(
        version: &Version,
        metadata: RegionMetadataRef,
        memtable_builder: MemtableBuilderRef,
    ) -> TimePartitions {
        TimePartitions::new(
            metadata,
            memtable_builder,
            version.memtables.mutable.next_memtable_id(),
            Some(version.memtables.mutable.part_duration()),
        )
    }
}

pub(crate) type VersionControlRef = Arc<VersionControl>;

/// Data of [VersionControl].
#[derive(Debug, Clone)]
pub(crate) struct VersionControlData {
    /// Latest version.
    pub(crate) version: VersionRef,
    /// Last allocated sequence number.
    pub(crate) last_sequence: SequenceNumber,
    /// Sequence number of last committed data.
    ///
    /// Starts from 1 (zero means no data).
    pub(crate) committed_sequence: SequenceNumber,
    /// Last WAL entry Id.
    ///
    /// Starts from 1 (zero means no data).
    pub(crate) last_entry_id: EntryId,
    /// Marker of whether this region is dropped/dropping
    pub(crate) is_dropped: bool,
}

impl VersionControlData {
    /// Approximate timeseries count in current version.
    pub(crate) fn series_count(&self) -> usize {
        self.version.memtables.mutable.series_count()
    }
}

/// A region snapshot that owns both its memtables and its SST version.
///
/// Holding this snapshot across background I/O can keep flushed memtables alive.
/// SST-only work should clone `ssts` and the metadata it needs, then release the
/// region snapshot before starting I/O.
#[derive(Clone, Debug)]
pub(crate) struct Version {
    /// Metadata of the region.
    ///
    /// Altering metadata isn't frequent, storing metadata in Arc to allow sharing
    /// metadata and reuse metadata when creating a new `Version`.
    pub(crate) metadata: RegionMetadataRef,
    /// Mutable and immutable memtables.
    ///
    /// Wrapped in Arc to make clone of `Version` much cheaper.
    pub(crate) memtables: MemtableVersionRef,
    /// SSTs of the region.
    pub(crate) ssts: SstVersionRef,
    /// Inclusive max WAL entry id of flushed data.
    pub(crate) flushed_entry_id: EntryId,
    /// Inclusive max sequence of flushed data.
    pub(crate) flushed_sequence: SequenceNumber,
    /// Latest entry id during the truncating table.
    ///
    /// Used to check if it is a flush task during the truncating table.
    pub(crate) truncated_entry_id: Option<EntryId>,
    /// Inferred compaction time window from flush.
    ///
    /// If compaction options contain a time window, it will overwrite this value
    /// when creating a new version from the [VersionBuilder].
    pub(crate) compaction_time_window: Option<Duration>,
    /// Options of the region.
    pub(crate) options: RegionOptions,
    /// WAL ranges the region still has to recover.
    pub(crate) pending_tails: Vec<PendingTail>,
}

impl Version {
    pub(crate) fn has_pending_tails(&self) -> bool {
        !self.pending_tails.is_empty()
    }

    pub(crate) fn ensure_no_pending_tails(&self) -> Result<()> {
        ensure!(
            !self.has_pending_tails(),
            RegionPendingTailsSnafu {
                region_id: self.metadata.region_id,
            }
        );
        Ok(())
    }
}

pub(crate) type VersionRef = Arc<Version>;

/// Version builder.
pub(crate) struct VersionBuilder {
    metadata: RegionMetadataRef,
    memtables: MemtableVersionRef,
    ssts: SstVersionRef,
    flushed_entry_id: EntryId,
    flushed_sequence: SequenceNumber,
    truncated_entry_id: Option<EntryId>,
    compaction_time_window: Option<Duration>,
    options: RegionOptions,
    pending_tails: Vec<PendingTail>,
}

impl VersionBuilder {
    /// Returns a new builder.
    pub(crate) fn new(metadata: RegionMetadataRef, mutable: TimePartitions) -> Self {
        VersionBuilder {
            metadata: metadata.clone(),
            memtables: Arc::new(MemtableVersion::new(mutable)),
            ssts: Arc::new(SstVersion::new(metadata)),
            flushed_entry_id: 0,
            flushed_sequence: 0,
            truncated_entry_id: None,
            compaction_time_window: None,
            options: RegionOptions::default(),
            pending_tails: Vec::new(),
        }
    }

    /// Returns a new builder from an existing version.
    pub(crate) fn from_version(version: VersionRef) -> Self {
        VersionBuilder {
            metadata: version.metadata.clone(),
            memtables: version.memtables.clone(),
            ssts: version.ssts.clone(),
            flushed_entry_id: version.flushed_entry_id,
            flushed_sequence: version.flushed_sequence,
            truncated_entry_id: version.truncated_entry_id,
            compaction_time_window: version.compaction_time_window,
            options: version.options.clone(),
            pending_tails: version.pending_tails.clone(),
        }
    }

    /// Sets memtables.
    pub(crate) fn memtables(mut self, memtables: MemtableVersion) -> Self {
        self.memtables = Arc::new(memtables);
        self
    }

    /// Sets metadata.
    pub(crate) fn metadata(mut self, metadata: RegionMetadataRef) -> Self {
        if !Arc::ptr_eq(&self.metadata, &metadata) {
            Arc::make_mut(&mut self.ssts).set_metadata(metadata.clone());
        }
        self.metadata = metadata;
        self
    }

    /// Sets flushed entry id.
    pub(crate) fn flushed_entry_id(mut self, entry_id: EntryId) -> Self {
        self.flushed_entry_id = entry_id;
        self
    }

    /// Sets flushed sequence.
    pub(crate) fn flushed_sequence(mut self, sequence: SequenceNumber) -> Self {
        self.flushed_sequence = sequence;
        self
    }

    /// Sets truncated entry id.
    pub(crate) fn truncated_entry_id(mut self, entry_id: Option<EntryId>) -> Self {
        self.truncated_entry_id = entry_id;
        self
    }

    /// Sets compaction time window.
    pub(crate) fn compaction_time_window(mut self, window: Option<Duration>) -> Self {
        self.compaction_time_window = window;
        self
    }

    /// Sets options.
    pub(crate) fn options(mut self, options: RegionOptions) -> Self {
        self.options = options;
        self
    }

    pub(crate) fn pending_tails(mut self, pending_tails: Vec<PendingTail>) -> Self {
        self.pending_tails = pending_tails;
        self
    }

    /// Apply edit to the builder.
    pub(crate) fn apply_edit(mut self, edit: RegionEdit, file_purger: FilePurgerRef) -> Self {
        if let Some(entry_id) = edit.flushed_entry_id {
            self.flushed_entry_id = self.flushed_entry_id.max(entry_id);
        }
        if let Some(sequence) = edit.flushed_sequence {
            self.flushed_sequence = self.flushed_sequence.max(sequence);
        }
        if let Some(window) = edit.compaction_time_window {
            self.compaction_time_window = Some(window);
        }
        if edit.has_file_changes() {
            let mut ssts = (*self.ssts).clone();
            ssts.add_series_indexes(file_purger.clone(), edit.series_indexes_to_add.into_iter());
            ssts.remove_series_indexes(edit.series_indexes_to_remove.into_iter());
            ssts.add_files(file_purger, edit.files_to_add.into_iter());
            ssts.remove_files(edit.files_to_remove.into_iter());
            self.ssts = Arc::new(ssts);
        }
        if let Some(pending_tails) = edit.wal_recovery.pending_tails {
            self.pending_tails = pending_tails;
        }

        self
    }

    /// Remove memtables from the builder.
    pub(crate) fn remove_memtables(mut self, ids: &[MemtableId]) -> Self {
        if !ids.is_empty() {
            let mut memtables = (*self.memtables).clone();
            memtables.remove_memtables(ids);
            self.memtables = Arc::new(memtables);
        }
        self
    }

    pub(crate) fn add_series_indexes(
        mut self,
        purger: FilePurgerRef,
        files: impl Iterator<Item = FileMetaRef>,
    ) -> Self {
        Arc::make_mut(&mut self.ssts).add_series_indexes(purger, files);
        self
    }

    /// Add files to the builder.
    pub(crate) fn add_files(
        mut self,
        file_purger: FilePurgerRef,
        files: impl Iterator<Item = impl Into<FileMetaRef>>,
    ) -> Self {
        let mut ssts = (*self.ssts).clone();
        ssts.add_files(file_purger, files);
        self.ssts = Arc::new(ssts);

        self
    }

    pub(crate) fn remove_files(mut self, files: impl Iterator<Item = FileMeta>) -> Self {
        let mut ssts = (*self.ssts).clone();
        ssts.remove_files(files);
        self.ssts = Arc::new(ssts);

        self
    }

    /// Clear all files in the builder.
    pub(crate) fn clear_files(mut self) -> Self {
        self.ssts = Arc::new(SstVersion::new(self.metadata.clone()));
        self
    }

    /// Builds a new [Version] from the builder.
    /// It overwrites the window size by compaction option.
    pub(crate) fn build(self) -> Version {
        let compaction_time_window = self
            .options
            .compaction
            .time_window()
            .or(self.compaction_time_window);
        if self.compaction_time_window.is_some()
            && compaction_time_window != self.compaction_time_window
        {
            info!(
                "VersionBuilder overwrites region compaction time window from {:?} to {:?}, region: {}",
                self.compaction_time_window, compaction_time_window, self.metadata.region_id
            );
        }

        Version {
            metadata: self.metadata,
            memtables: self.memtables,
            ssts: self.ssts,
            flushed_entry_id: self.flushed_entry_id,
            flushed_sequence: self.flushed_sequence,
            truncated_entry_id: self.truncated_entry_id,
            compaction_time_window,
            options: self.options,
            pending_tails: self.pending_tails,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::version_util::VersionControlBuilder;

    #[test]
    fn test_sequence_watermarks_are_monotonic() {
        let builder = VersionControlBuilder::new();
        let mut version = builder.build_version();
        version.flushed_sequence = 8;
        version.flushed_entry_id = 4;
        let vc = VersionControl::new(version);
        assert_eq!(
            (vc.current().last_sequence, vc.committed_sequence()),
            (8, 8)
        );

        vc.update_last_sequence(20);
        vc.update_last_sequence(9);
        vc.set_committed_sequence(10);
        vc.set_committed_sequence(9);
        assert_eq!(
            (vc.current().last_sequence, vc.committed_sequence()),
            (20, 10)
        );
        assert_eq!(vc.current().last_entry_id, 4);
        vc.set_sequence_and_entry_id(12, 5);
        vc.set_sequence_and_entry_id(4, 6);
        assert_eq!(
            (vc.current().last_sequence, vc.committed_sequence()),
            (20, 12)
        );
        assert_eq!(vc.current().version.flushed_sequence, 8);

        for sequence in [25, 11] {
            vc.apply_edit(
                Some(RegionEdit {
                    files_to_add: vec![],
                    files_to_remove: vec![],
                    timestamp_ms: None,
                    compaction_time_window: None,
                    flushed_entry_id: None,
                    flushed_sequence: None,
                    committed_sequence: Some(sequence),
                    ..Default::default()
                }),
                &[],
                builder.file_purger(),
            );
            assert_eq!(
                (vc.current().last_sequence, vc.committed_sequence()),
                (25, 25)
            );
            assert_eq!(vc.current().last_entry_id, 6);
        }
    }
}
