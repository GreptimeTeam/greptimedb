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

//! SST version.
use std::fmt;
use std::sync::Arc;

use common_time::{TimeToLive, Timestamp};
use store_api::metadata::RegionMetadataRef;
use store_api::storage::{FileId, RegionId};

use crate::sst::file::{self, FileHandle, FileMeta, FileMetaRef, FileTimeRange, Level};
use crate::sst::file_map::FileMap;
use crate::sst::file_purger::FilePurgerRef;
use crate::sst::primary_key::PrimaryKeyRangeMapper;

/// A version of all SSTs in a region.
#[derive(Debug, Clone)]
pub(crate) struct SstVersion {
    /// Region whose manifest references this version.
    region_id: RegionId,
    /// SST metadata organized by levels.
    levels: Arc<LevelMetaArray>,
    series_indexes: Arc<FileMap<FileHandle>>,
    primary_key_mapper: Arc<PrimaryKeyRangeMapper>,
}

pub(crate) type SstVersionRef = Arc<SstVersion>;

/// Statistics for files visible in an SST version.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct SstStatistics {
    pub(crate) num_rows: u64,
    pub(crate) num_files: u64,
    pub(crate) sst_size: u64,
    pub(crate) index_size: u64,
    pub(crate) time_range: Option<FileTimeRange>,
}

impl SstStatistics {
    pub(crate) fn add_file(&mut self, region_id: RegionId, meta: &FileMeta) {
        let (start, end) = meta.time_range;
        self.time_range = Some(match self.time_range {
            Some((min, max)) => (min.min(start), max.max(end)),
            None => (start, end),
        });
        if meta.region_id == region_id {
            self.num_files += 1;
            self.num_rows += meta.num_rows;
            self.sst_size += meta.file_size;
            self.index_size += meta.index_file_size;
        }
    }

    pub(crate) fn add_series_index(&mut self, region_id: RegionId, meta: &FileMeta) {
        if meta.region_id == region_id {
            self.index_size += meta.file_size;
        }
    }
}

impl SstVersion {
    /// Returns a new [SstVersion].
    pub(crate) fn new(metadata: RegionMetadataRef) -> SstVersion {
        SstVersion {
            region_id: metadata.region_id,
            levels: Arc::new(new_level_meta_vec()),
            series_indexes: Arc::new(FileMap::default()),
            primary_key_mapper: Arc::new(PrimaryKeyRangeMapper::new(metadata)),
        }
    }

    /// Iterates visible SSTs and the independent series indexes sharing the local cache.
    pub(crate) fn files_with_series_indexes(&self) -> impl Iterator<Item = &FileHandle> {
        self.levels()
            .iter()
            .flat_map(LevelMeta::files)
            .chain(self.series_indexes().values())
    }

    pub(crate) fn series_indexes(&self) -> &FileMap<FileHandle> {
        &self.series_indexes
    }

    pub(crate) fn add_series_indexes(
        &mut self,
        purger: FilePurgerRef,
        files: impl Iterator<Item = impl Into<FileMetaRef>>,
    ) {
        for file in files {
            let indexes = Arc::make_mut(&mut self.series_indexes);
            let file = file.into();
            indexes
                .entry(file.file_id)
                .and_modify(|current| {
                    if current.file_id() != file.file_id() {
                        // Reimport can move the UUID to another physical owner. Existing
                        // readers keep their old handle and its lifetime.
                        *current = FileHandle::new(file.clone(), purger.clone());
                    } else if current.meta_ref() != file.as_ref() {
                        *current = current.with_updated_index(file.clone());
                    }
                })
                .or_insert_with(|| FileHandle::new(file, purger.clone()));
        }
    }

    pub(crate) fn remove_series_indexes(&mut self, ids: impl Iterator<Item = file::RegionFileId>) {
        for id in ids {
            let indexes = Arc::make_mut(&mut self.series_indexes);
            if indexes
                .get(&id.file_id())
                .is_some_and(|file| file.file_id() == id)
                && let Some(file) = indexes.remove(&id.file_id())
                && id.region_id() == self.region_id
            {
                file.mark_deleted();
            }
        }
    }

    /// Changes the target schema without copying the SST list or rebinding handles.
    pub(crate) fn set_metadata(&mut self, metadata: RegionMetadataRef) {
        self.primary_key_mapper = Arc::new(self.primary_key_mapper.with_metadata(metadata));
    }

    /// Shares the target schema and encoded defaults with comparisons.
    pub(crate) fn primary_key_mapper(&self) -> Arc<PrimaryKeyRangeMapper> {
        self.primary_key_mapper.clone()
    }

    /// Returns a slice to metadatas of all levels.
    pub(crate) fn levels(&self) -> &[LevelMeta] {
        self.levels.as_ref()
    }

    /// Only the index generation referenced by this snapshot is immutable.
    #[cfg(feature = "enterprise")]
    pub(crate) fn published_index(&self, id: file::RegionIndexId) -> Option<&FileMeta> {
        self.levels
            .iter()
            .filter_map(|level| level.files.get(&id.file_id()))
            .map(FileHandle::meta_ref)
            .find(|meta| meta.index_id() == id && meta.has_downloadable_index())
    }

    /// Returns the current handle matching the selected file's identity in its immutable level.
    pub(crate) fn file_for_compaction(&self, selected: &FileHandle) -> Option<&FileHandle> {
        let current = self
            .levels
            .get(selected.level() as usize)?
            .files
            .get(&selected.file_id().file_id())?;
        (current.file_id() == selected.file_id()).then_some(current)
    }

    /// Add files to the version. If a file with the same `file_id` already exists,
    /// it will be overwritten with the new file.
    ///
    /// # Panics
    /// Panics if the level of [FileMeta] is outside the fixed level array.
    pub(crate) fn add_files(
        &mut self,
        file_purger: FilePurgerRef,
        files_to_add: impl Iterator<Item = impl Into<FileMetaRef>>,
    ) {
        let levels = Arc::make_mut(&mut self.levels);
        for file in files_to_add {
            let file = file.into();
            let level = file.level;
            let new_index_version = file.index_version;
            // Slots are keyed by bare `FileId`, but a handle names one physical object. A file
            // of another creator replaces that object in the region, so the stale handle leaves
            // every slot instead of lending the new one its bounds, index, proof or lifetime.
            // It is not marked deleted: a reader that still holds it keeps its object.
            for level_meta in levels.iter_mut() {
                if level_meta
                    .files
                    .get(&file.file_id)
                    .is_some_and(|visible| visible.file_id() != file.file_id())
                {
                    level_meta.remove_file(&file.file_id);
                }
            }
            // A trusted L0 adoption changes classification, not the physical object.
            // Detach the old handle without marking it deleted (old readers may hold it).
            let slot = level as usize;
            let level_meta = &mut levels[slot];
            let previous_bytes = level_meta
                .files
                .get(&file.file_id)
                .map_or(0, FileHandle::size);
            level_meta
                .files
                .entry(file.file_id)
                .and_modify(|f| {
                    if f.meta_ref() == file.as_ref() {
                        return;
                    }
                    if f.meta_ref().is_index_up_to_date(&file) {
                        if f.index_id().version > new_index_version {
                            common_telemetry::warn!(
                                "Adding file with older index version, existing: {:?}, new: {:?}, retaining current index",
                                f.meta_ref(),
                                file
                            );
                        }
                        let current = f.meta_ref();
                        if current.file_id() == file.file_id()
                            && (current.dedup_marker_trusted != file.dedup_marker_trusted
                                || current.inherits_source_sequence != file.inherits_source_sequence)
                        {
                            // Adopt the committed provenance with its file bounds and partition
                            // scope while keeping the current index generation.
                            let meta = FileMeta {
                                available_indexes: current.available_indexes.clone(),
                                indexes: current.indexes.clone(),
                                json_path_index_skips: current.json_path_index_skips.clone(),
                                index_file_size: current.index_file_size,
                                index_version: current.index_version,
                                ..file.as_ref().clone()
                            };
                            *f = f.with_updated_index(meta);
                        }
                    } else {
                        *f = f.with_updated_index(file.clone());
                    }
                })
                .or_insert_with(|| {
                    FileHandle::new(file.clone(), file_purger.clone())
                });
            let current_bytes = level_meta
                .files
                .get(&file.file_id)
                .map_or(0, FileHandle::size);
            level_meta.note_size_change(previous_bytes, current_bytes);
        }
    }

    /// Remove files from the version.
    ///
    /// # Panics
    /// Panics if the level of [FileMeta] is outside the fixed level array.
    pub(crate) fn remove_files(&mut self, files_to_remove: impl Iterator<Item = FileMeta>) {
        let levels = Arc::make_mut(&mut self.levels);
        for file in files_to_remove {
            let slot = file.level as usize;
            if let Some(handle) = levels[slot].remove_file(&file.file_id) {
                handle.advance_cleanup_metadata(&file);
                handle.mark_deleted();
            }
        }
    }

    /// Marks all SSTs in this version as deleted.
    pub(crate) fn mark_all_deleted(&self) {
        for file in self.series_indexes.values() {
            file.mark_deleted();
        }
        for level_meta in self.levels.iter() {
            for file_handle in level_meta.files.values() {
                file_handle.mark_deleted();
            }
        }
    }

    /// Counts rows, files and bytes owned by the region. The time range also
    /// includes SSTs referenced from other regions after repartition.
    pub(crate) fn statistics(&self, region_id: RegionId) -> SstStatistics {
        let mut stats = SstStatistics::default();
        for handle in self.levels.iter().flat_map(LevelMeta::files) {
            let meta = handle.meta_ref();
            stats.add_file(region_id, meta);
        }
        for handle in self.series_indexes.values() {
            let meta = handle.meta_ref();
            stats.add_series_index(region_id, meta);
        }
        stats
    }
}

// We only has fixed number of level, so we use array to hold elements. This implementation
// detail of LevelMetaArray should not be exposed to users of [LevelMetas].
type LevelMetaArray = [LevelMeta; file::MAX_LEVEL as usize];

/// Metadata of files in the same SST level.
#[derive(Clone)]
pub struct LevelMeta {
    /// Level number.
    pub level: Level,
    /// Handles of SSTs in this level.
    pub files: FileMap<FileHandle>,
    /// Total size of the visible files, kept in step with `files` so a layout
    /// sample does not walk the level.
    total_bytes: u64,
}

impl LevelMeta {
    /// Returns an empty meta of specific `level`.
    pub(crate) fn new(level: Level) -> LevelMeta {
        LevelMeta {
            level,
            files: FileMap::default(),
            total_bytes: 0,
        }
    }

    /// Returns the number of visible files in this level.
    pub fn file_count(&self) -> u64 {
        self.files.len() as u64
    }

    /// Returns the total size of the visible files in this level.
    pub fn total_bytes(&self) -> u64 {
        self.total_bytes
    }

    /// Removes a file and keeps [Self::total_bytes] in step.
    fn remove_file(&mut self, id: &FileId) -> Option<FileHandle> {
        let handle = self.files.remove(id)?;
        self.total_bytes = self.total_bytes.saturating_sub(handle.size());
        Some(handle)
    }

    /// Applies the size of a handle an edit replaced.
    fn note_size_change(&mut self, previous_bytes: u64, current_bytes: u64) {
        self.total_bytes = self
            .total_bytes
            .saturating_sub(previous_bytes)
            .saturating_add(current_bytes);
    }

    /// Returns expired SSTs from current level.
    pub fn get_expired_files(&self, now: &Timestamp, ttl: &TimeToLive) -> Vec<FileHandle> {
        self.files
            .values()
            .filter(|file| file.is_expired(now, ttl))
            .cloned()
            .collect()
    }

    pub fn files(&self) -> impl Iterator<Item = &FileHandle> {
        self.files.values()
    }
}

impl fmt::Debug for LevelMeta {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LevelMeta")
            .field("level", &self.level)
            .field(
                "files",
                &fmt::from_fn(|f| f.debug_list().entries(self.files.keys()).finish()),
            )
            .field("total_bytes", &self.total_bytes)
            .finish()
    }
}

fn new_level_meta_vec() -> LevelMetaArray {
    [LevelMeta::new(0), LevelMeta::new(1)]
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;
    use crate::sst::file_purger::FilePurger;
    use crate::test_util::new_noop_file_purger;

    #[derive(Debug, Default)]
    struct RecordingPurger(Mutex<Vec<FileMeta>>);

    impl FilePurger for RecordingPurger {
        fn purge_file(&self, meta: FileMeta) {
            self.0.lock().unwrap().push(meta);
        }
    }

    #[test]
    fn test_snapshot_pins_removed_files_and_series_indexes() {
        let purger = Arc::new(RecordingPurger::default());
        let mut version = SstVersion::new(crate::test_util::memtable_util::metadata_for_test());
        let file = FileMeta {
            region_id: version.region_id,
            file_id: FileId::random(),
            ..Default::default()
        };
        let index = FileMeta {
            file_id: FileId::random(),
            ..file.clone()
        };
        version.add_files(purger.clone(), [file.clone()].into_iter());
        version.add_series_indexes(purger.clone(), [index.clone()].into_iter());
        let snapshot = version.clone();

        version.remove_files([file.clone()].into_iter());
        version.remove_series_indexes([index.file_id()].into_iter());
        assert!(version.levels()[0].files.is_empty());
        assert!(version.series_indexes().is_empty());
        assert_eq!(&file, snapshot.levels()[0].files[&file.file_id].meta_ref());
        assert_eq!(&index, snapshot.series_indexes()[&index.file_id].meta_ref());
        assert!(purger.0.lock().unwrap().is_empty());

        drop(snapshot);
        let purged = purger.0.lock().unwrap();
        assert_eq!(2, purged.len());
        assert!(purged.contains(&file));
        assert!(purged.contains(&index));
    }

    #[test]
    fn remove_file_advances_cleanup_metadata() {
        let purger = Arc::new(RecordingPurger::default());
        let meta = FileMeta {
            region_id: RegionId::new(1, 1),
            file_id: FileId::random(),
            level: 0,
            ..Default::default()
        };
        let mut version = SstVersion::new(crate::test_util::memtable_util::metadata_for_test());
        version.add_files(purger.clone(), [meta.clone()].into_iter());
        let mut updated = meta;
        updated.index_version = 1;
        version.remove_files([updated].into_iter());

        let purged = purger.0.lock().unwrap();
        assert_eq!(1, purged.len());
        assert_eq!(1, purged[0].index_version);
    }

    #[test]
    fn time_range_spans_files_referenced_from_other_regions() {
        let purger = new_noop_file_purger();
        let owned = FileMeta {
            file_id: FileId::random(),
            region_id: RegionId::new(1, 1),
            time_range: (
                Timestamp::new_millisecond(200),
                Timestamp::new_millisecond(300),
            ),
            ..Default::default()
        };
        let referenced = FileMeta {
            file_id: FileId::random(),
            region_id: RegionId::new(2, 1),
            time_range: (
                Timestamp::new_millisecond(50),
                Timestamp::new_millisecond(100),
            ),
            ..Default::default()
        };

        let mut version = SstVersion::new(crate::test_util::memtable_util::metadata_for_test());
        version.add_files(purger, [owned, referenced].into_iter());

        assert_eq!(
            version.statistics(RegionId::new(1, 1)).time_range,
            Some((
                Timestamp::new_millisecond(50),
                Timestamp::new_millisecond(300)
            ))
        );
    }

    #[test]
    fn time_range_compares_across_units() {
        let purger = new_noop_file_purger();
        let seconds = FileMeta {
            file_id: FileId::random(),
            time_range: (Timestamp::new_second(1), Timestamp::new_second(2)),
            ..Default::default()
        };
        let millis = FileMeta {
            file_id: FileId::random(),
            time_range: (
                Timestamp::new_millisecond(500),
                Timestamp::new_millisecond(2500),
            ),
            ..Default::default()
        };

        let mut version = SstVersion::new(crate::test_util::memtable_util::metadata_for_test());
        version.add_files(purger, [seconds, millis].into_iter());

        assert_eq!(
            version.statistics(RegionId::new(1, 1)).time_range,
            Some((
                Timestamp::new_millisecond(500),
                Timestamp::new_millisecond(2500)
            ))
        );
    }

    #[test]
    fn time_range_is_none_without_files() {
        let version = SstVersion::new(crate::test_util::memtable_util::metadata_for_test());
        assert_eq!(version.statistics(RegionId::new(1, 1)).time_range, None);
    }

    #[rstest::rstest]
    fn test_index_replacement_shares_retirement_with_old_readers(
        #[values(false, true)] retire_before_update: bool,
    ) {
        let purger = new_noop_file_purger();
        let meta = FileMeta {
            file_id: FileId::random(),
            ..Default::default()
        };
        let mut version = SstVersion::new(crate::test_util::memtable_util::metadata_for_test());
        version.add_files(purger.clone(), [meta.clone()].into_iter());
        let old_snapshot = version.clone();
        let old_reader = old_snapshot.levels()[0].files[&meta.file_id].clone();
        let independent = FileHandle::new(meta.clone(), purger.clone());
        if retire_before_update {
            old_reader.mark_deleted();
        }
        let mut updated = meta.clone();
        updated.index_version = 1;
        updated
            .available_indexes
            .push(crate::sst::file::IndexType::InvertedIndex);
        version.add_files(purger, [updated.clone()].into_iter());
        let new_reader = version.levels()[0].files[&meta.file_id].clone();

        assert_eq!(old_reader.meta_ref(), &meta);
        assert_eq!(new_reader.meta_ref(), &updated);
        assert_eq!(new_reader.is_deleted(), retire_before_update);
        version.remove_files([updated].into_iter());
        assert!(new_reader.is_deleted());
        assert!(old_reader.is_deleted());
        assert!(!independent.is_deleted());
        drop(version);
        assert!(old_snapshot.levels()[0].files[&meta.file_id].is_deleted());
    }

    #[rstest::rstest]
    fn test_file_meta_provenance_update_retains_a_newer_index(
        #[values(false, true)] initial: bool,
        #[values(
            |file: &mut FileMeta| file.dedup_marker_trusted ^= true,
            |file: &mut FileMeta| file.inherits_source_sequence ^= true
        )]
        flip: fn(&mut FileMeta),
    ) {
        let purger = new_noop_file_purger();
        let indexed = FileMeta {
            file_id: FileId::random(),
            index_version: 2,
            available_indexes: smallvec::smallvec![crate::sst::file::IndexType::InvertedIndex],
            dedup_marker_trusted: initial,
            inherits_source_sequence: initial,
            ..Default::default()
        };
        let mut version = SstVersion::new(crate::test_util::memtable_util::metadata_for_test());
        version.add_files(purger.clone(), [indexed.clone()].into_iter());
        let old_reader = version.levels()[0].files[&indexed.file_id].clone();
        let mut update = FileMeta {
            index_version: 1,
            num_rows: 3,
            ..indexed.clone()
        };
        flip(&mut update);
        version.add_files(purger, [update.clone()].into_iter());

        assert_eq!(&indexed, old_reader.meta_ref());
        update.index_version = indexed.index_version;
        let current = &version.levels()[0].files[&indexed.file_id];
        assert_eq!(&update, current.meta_ref());
    }

    /// A slot is keyed by bare `FileId`, but a handle names one physical object. Another
    /// creator's file under the same `FileId` has its own bounds, index generation and proof, so
    /// it replaces the handle instead of borrowing its view, and the previous object stays with
    /// the readers that still hold it.
    #[rstest::rstest]
    fn test_file_meta_of_another_creator_replaces_the_handle(
        #[values(1, 2)] incoming_index_version: u64,
    ) {
        let purger = new_noop_file_purger();
        let region_id = RegionId::new(1, 1);
        let other_region_id = RegionId::new(1, 2);
        let file_id = FileId::random();
        let current = FileMeta {
            region_id,
            file_id,
            index_version: 2,
            available_indexes: smallvec::smallvec![crate::sst::file::IndexType::InvertedIndex],
            num_rows: 7,
            ..Default::default()
        };
        let mut version = SstVersion::new(crate::test_util::memtable_util::metadata_for_test());
        version.add_files(purger.clone(), [current.clone()].into_iter());
        let old_reader = version.levels()[0].files[&file_id].clone();
        let incoming = FileMeta {
            region_id: other_region_id,
            file_id,
            index_version: incoming_index_version,
            available_indexes: smallvec::smallvec![crate::sst::file::IndexType::BloomFilterIndex],
            num_rows: 3,
            time_range: (
                Timestamp::new_millisecond(0),
                Timestamp::new_millisecond(1_000),
            ),
            ..Default::default()
        };
        version.add_files(purger, [incoming.clone()].into_iter());

        let installed = &version.levels()[0].files[&file_id];
        assert_eq!(incoming.file_id(), installed.file_id());
        assert_eq!(&incoming, installed.meta_ref());
        assert_eq!(&current, old_reader.meta_ref());
        assert!(
            !old_reader.is_deleted(),
            "a reader that still holds the replaced object keeps it"
        );
    }

    #[cfg(feature = "enterprise")]
    #[test]
    fn published_index_requires_the_snapshot_owner_and_generation() {
        let mut version = SstVersion::new(crate::test_util::memtable_util::metadata_for_test());
        let mut meta = FileMeta {
            file_id: FileId::random(),
            index_file_size: 64,
            ..Default::default()
        };
        meta.available_indexes.push(file::IndexType::InvertedIndex);
        let original = meta.index_id();
        version.add_files(new_noop_file_purger(), [meta.clone()].into_iter());
        let snapshot = version.clone();
        meta.index_version = 1;
        let next = meta.index_id();
        assert!(snapshot.published_index(next).is_none());
        version.add_files(new_noop_file_purger(), [meta.clone()].into_iter());
        assert!(version.published_index(original).is_none());
        assert!(snapshot.published_index(original).is_some());
        assert_eq!(version.published_index(next), Some(&meta));
        meta.region_id = RegionId::from_u64(meta.region_id.as_u64() + 1);
        assert!(version.published_index(meta.index_id()).is_none());
    }

    #[test]
    fn test_add_files() {
        let purger = new_noop_file_purger();

        let files = (1..=3)
            .map(|_| FileMeta {
                file_id: FileId::random(),
                ..Default::default()
            })
            .collect::<Vec<_>>();

        let mut version = SstVersion::new(crate::test_util::memtable_util::metadata_for_test());
        // files[1] is added multiple times, and that's ok.
        version.add_files(purger.clone(), files[..=1].iter().cloned());
        version.add_files(purger, files[1..].iter().cloned());

        let added_files = &version.levels()[0].files;
        assert_eq!(added_files.len(), 3);
        files.iter().for_each(|f| {
            assert!(added_files.contains_key(&f.file_id));
        });
    }

    #[test]
    fn test_file_for_compaction_uses_selected_level() {
        let purger = new_noop_file_purger();
        let file_id = FileId::random();
        let selected = FileHandle::new(
            FileMeta {
                file_id,
                level: 1,
                ..Default::default()
            },
            purger.clone(),
        );
        let mut version = SstVersion::new(crate::test_util::memtable_util::metadata_for_test());
        version.add_files(
            purger,
            [
                FileMeta {
                    file_id,
                    level: 0,
                    ..Default::default()
                },
                selected.meta_ref().clone(),
            ]
            .into_iter(),
        );

        let current = version.file_for_compaction(&selected).unwrap();
        assert_eq!(selected.file_id(), current.file_id());
        assert_eq!(selected.level(), current.level());
    }

    #[test]
    fn test_usage_only_counts_owned_files() {
        let purger = new_noop_file_purger();
        let region_id = RegionId::new(1, 1);
        let other_region_id = RegionId::new(1, 2);

        let files = [
            FileMeta {
                region_id,
                file_id: FileId::random(),
                file_size: 100,
                index_file_size: 10,
                num_rows: 1,
                ..Default::default()
            },
            FileMeta {
                region_id,
                file_id: FileId::random(),
                file_size: 200,
                index_file_size: 20,
                num_rows: 2,
                ..Default::default()
            },
            FileMeta {
                region_id: other_region_id,
                file_id: FileId::random(),
                file_size: 300,
                index_file_size: 30,
                num_rows: 3,
                ..Default::default()
            },
        ];

        let mut version = SstVersion::new(crate::test_util::memtable_util::metadata_for_test());
        version.add_files(purger.clone(), files.iter().cloned());
        version.add_series_indexes(
            purger,
            [FileMeta {
                region_id,
                file_id: FileId::random(),
                file_size: 45,
                ..Default::default()
            }]
            .into_iter(),
        );

        let time_range = Some(files[0].time_range);
        assert_eq!(
            version.statistics(region_id),
            SstStatistics {
                num_rows: 3,
                num_files: 2,
                sst_size: 300,
                index_size: 75,
                time_range,
            }
        );
        assert_eq!(
            version.statistics(other_region_id),
            SstStatistics {
                num_rows: 3,
                num_files: 1,
                sst_size: 300,
                index_size: 30,
                time_range,
            }
        );
    }
}
