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

use async_trait::async_trait;
use bytes::Bytes;
use common_base::file_key::StorageFileKey;
use common_base::range_read::RangeReader;
use common_error::ext::BoxedError;
use common_time::range::TimestampRange;
use puffin::puffin_manager::{PuffinManager, PuffinReader};
use snafu::{OptionExt, ResultExt};
use store_api::index_snapshot::{IndexBlobMetadata, RegionIndexSnapshot, SnapshotFile};
use store_api::metadata::RegionMetadataRef;
use store_api::storage::FileRef;

use crate::error::InvalidRequestSnafu;
use crate::sst::FormatType;
use crate::sst::file::FileHandle;
use crate::sst::index::puffin_manager::{SstPuffinManager, SstPuffinReader};
use crate::sst::version::SstVersionRef;

/// Pins the region metadata and SST version used to resolve index files.
pub(crate) struct MitoIndexSnapshot {
    metadata: RegionMetadataRef,
    format: FormatType,
    ssts: SstVersionRef,
    manager: SstPuffinManager,
}

impl MitoIndexSnapshot {
    pub(crate) fn new(
        metadata: RegionMetadataRef,
        format: FormatType,
        ssts: SstVersionRef,
        manager: SstPuffinManager,
    ) -> Self {
        Self {
            metadata,
            format,
            ssts,
            manager,
        }
    }

    /// Narthex persists the write distribution on series indexes independently of sample rewrites.
    pub(crate) fn sketch_files(
        &self,
        range: TimestampRange,
    ) -> Box<dyn Iterator<Item = Result<SnapshotFile, BoxedError>> + Send + '_> {
        match self.format {
            FormatType::Narthex => Self::snapshot_files(self.ssts.series_indexes().values(), range),
            FormatType::PrimaryKey | FormatType::Flat => self.files(range, None),
        }
    }

    fn snapshot_files<'a>(
        files: impl Iterator<Item = &'a FileHandle> + Send + 'a,
        range: TimestampRange,
    ) -> Box<dyn Iterator<Item = Result<SnapshotFile, BoxedError>> + Send + 'a> {
        if range.is_empty() {
            return Box::new(std::iter::empty());
        }
        Box::new(
            files
                .map(|file| file.meta_ref())
                .filter(move |meta| {
                    range.start().is_none_or(|start| start <= meta.time_range.1)
                        && range.end().is_none_or(|end| meta.time_range.0 < end)
                })
                .map(|meta| {
                    Ok(SnapshotFile {
                        file: FileRef::new(meta.region_id, meta.file_id, meta.index_version()),
                        level: meta.level,
                        time_range: meta.time_range,
                        file_size: meta.file_size,
                        num_rows: meta.num_rows,
                        partition_expr: meta
                            .partition_expr
                            .as_ref()
                            .map(|expr| expr.as_json_str())
                            .transpose()
                            .map_err(BoxedError::new)?,
                    })
                }),
        )
    }

    fn indexed_file(&self, file: &FileRef) -> Result<&FileHandle, BoxedError> {
        let version = file
            .index_version
            .with_context(|| InvalidRequestSnafu {
                region_id: self.metadata.region_id,
                reason: format!("File reference {file:?} has no index version"),
            })
            .map_err(BoxedError::new)?;
        let matches_ref = |handle: &&FileHandle| {
            handle.region_id() == file.region_id
                && handle.meta_ref().exists_index()
                && handle.index_id().version == version
        };
        if self.format == FormatType::Narthex
            && let Some(handle) = self
                .ssts
                .series_indexes()
                .get(&file.file_id)
                .filter(matches_ref)
        {
            return Ok(handle);
        }
        self.ssts
            .levels()
            .iter()
            .filter_map(|level| level.files.get(&file.file_id))
            .find(matches_ref)
            .with_context(|| InvalidRequestSnafu {
                region_id: self.metadata.region_id,
                reason: format!("Index generation for {file:?} is absent from this snapshot"),
            })
            .map_err(BoxedError::new)
    }

    async fn reader(&self, file: &FileRef) -> Result<SstPuffinReader, BoxedError> {
        let handle = self.indexed_file(file)?;
        let size = handle.meta_ref().index_file_size;
        Ok(self
            .manager
            .reader(&handle.index_id())
            .await
            .map_err(BoxedError::new)?
            .with_file_size_hint((size > 0).then_some(size)))
    }
}

#[async_trait]
impl RegionIndexSnapshot for MitoIndexSnapshot {
    fn metadata(&self) -> &RegionMetadataRef {
        &self.metadata
    }

    fn files(
        &self,
        range: TimestampRange,
        max_level: Option<u8>,
    ) -> Box<dyn Iterator<Item = Result<SnapshotFile, BoxedError>> + Send + '_> {
        let files = self
            .ssts
            .levels()
            .iter()
            .filter(move |level| max_level.is_none_or(|max| level.level <= max))
            .flat_map(|level| level.files());
        Self::snapshot_files(files, range)
    }

    fn index_file_key(&self, file: &FileRef) -> Result<StorageFileKey<FileRef>, BoxedError> {
        let handle = self.indexed_file(file)?;
        Ok(self
            .manager
            .file_key(&handle.index_id())
            .map_handle(|_| file.clone()))
    }

    async fn blob_metadata(
        &self,
        file: &FileRef,
        key: &str,
    ) -> Result<Option<IndexBlobMetadata>, BoxedError> {
        let metadata = self
            .reader(file)
            .await?
            .blob_metadata(key)
            .await
            .map_err(BoxedError::new)?;
        Ok(metadata.map(|blob| IndexBlobMetadata {
            stored_length: blob.length,
            is_compressed: blob.compression_codec.is_some(),
            properties: blob.properties,
        }))
    }

    async fn read_blob(&self, file: &FileRef, key: &str) -> Result<Bytes, BoxedError> {
        let reader = self.reader(file).await?;
        let blob = reader.blob(key).await.map_err(BoxedError::new)?;
        let payload = blob.reader().await.map_err(BoxedError::new)?;
        let length = payload
            .metadata()
            .await
            .context(puffin::error::ReadSnafu)
            .map_err(BoxedError::new)?
            .content_length;
        if length == 0 {
            return Ok(Bytes::new());
        }
        payload
            .read(0..length)
            .await
            .context(puffin::error::ReadSnafu)
            .map_err(BoxedError::new)
    }
}

#[cfg(test)]
mod tests {
    use common_time::Timestamp;
    use store_api::region_engine::RegionEngine;
    use store_api::region_request::RegionRequest;
    use store_api::storage::{FileId, RegionId};

    use super::*;
    use crate::sst::file::{FileMeta, IndexType};
    use crate::sst::version::SstVersion;
    use crate::test_util::{CreateRequestBuilder, TestEnv, new_noop_file_purger};

    async fn snapshot_with_files(
        env: &mut TestEnv,
        region_id: RegionId,
        files: Vec<FileMeta>,
    ) -> MitoIndexSnapshot {
        let engine = env.create_engine(Default::default()).await;
        let request = CreateRequestBuilder::new().build();
        engine
            .handle_request(region_id, RegionRequest::Create(request))
            .await
            .unwrap();
        let region = engine.get_region(region_id).unwrap();
        let metadata = region.metadata();
        let mut ssts = SstVersion::new(metadata.clone());
        ssts.add_files(new_noop_file_purger(), files.into_iter());
        MitoIndexSnapshot::new(
            metadata,
            region.version().options.sst_format.unwrap_or_default(),
            ssts.into(),
            region.access_layer.build_puffin_manager(),
        )
    }

    #[tokio::test]
    async fn test_index_snapshot_reads_empty_blob() {
        use puffin::puffin_manager::PuffinWriter;

        let mut env = TestEnv::new().await;
        let region_id = RegionId::new(1, 1);
        let meta = FileMeta {
            region_id,
            file_id: FileId::random(),
            available_indexes: [IndexType::InvertedIndex].into_iter().collect(),
            ..Default::default()
        };
        let id = meta.index_id();
        let snapshot = snapshot_with_files(&mut env, region_id, vec![meta]).await;
        let mut writer = snapshot.manager.writer(&id).await.unwrap();
        writer
            .put_blob(
                "empty",
                futures::io::empty(),
                Default::default(),
                Default::default(),
            )
            .await
            .unwrap();
        writer.finish().await.unwrap();

        let file = snapshot
            .files(TimestampRange::min_to_max(), None)
            .next()
            .unwrap()
            .unwrap()
            .file;
        assert_eq!(
            snapshot.read_blob(&file, "empty").await.unwrap(),
            Bytes::new()
        );
        assert!(snapshot.read_blob(&file, "missing").await.is_err());
    }

    #[tokio::test]
    async fn test_index_snapshot_file_identity() {
        let mut env = TestEnv::new().await;
        let region_id = RegionId::new(1, 1);
        let creator = RegionId::new(1, 2);
        let shared = FileMeta {
            region_id: creator,
            file_id: FileId::random(),
            level: 1,
            available_indexes: [IndexType::InvertedIndex].into_iter().collect(),
            index_version: 7,
            ..Default::default()
        };
        let unindexed = FileMeta {
            region_id,
            file_id: FileId::random(),
            ..Default::default()
        };
        let snapshot = snapshot_with_files(&mut env, region_id, vec![shared, unindexed]).await;
        let all = TimestampRange::min_to_max();
        assert_eq!(
            snapshot
                .files(all, Some(0))
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
                .len(),
            1
        );
        let files = snapshot
            .files(all, None)
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let shared = &files.iter().find(|f| f.level == 1).unwrap().file;
        assert_eq!(shared.region_id, creator);
        assert_eq!(snapshot.index_file_key(shared).unwrap().handle(), shared);
        let wrong_creator = FileRef {
            region_id,
            ..shared.clone()
        };
        assert!(snapshot.index_file_key(&wrong_creator).is_err());

        let unindexed = &files.iter().find(|f| f.level == 0).unwrap().file;
        assert_eq!(unindexed.index_version, None);
        let error = snapshot.index_file_key(unindexed).unwrap_err();
        assert!(
            error.to_string().contains("has no index version"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn test_index_snapshot_file_filters() {
        let mut env = TestEnv::new().await;
        let region_id = RegionId::new(1, 1);
        let files = [0, 1]
            .into_iter()
            .map(|level| FileMeta {
                region_id,
                file_id: FileId::random(),
                time_range: (Timestamp::new_second(1), Timestamp::new_second(2)),
                level,
                ..Default::default()
            })
            .collect();
        let snapshot = snapshot_with_files(&mut env, region_id, files).await;

        for (start_ms, end_ms, max_level, expected) in [
            (1500, 1500, None, vec![]),
            (0, 1000, None, vec![]),
            (2000, 2001, None, vec![0, 1]),
            (2001, 2002, None, vec![]),
            (1000, 2000, Some(0), vec![0]),
            (1000, 2000, Some(1), vec![0, 1]),
        ] {
            let range = TimestampRange::new(
                Timestamp::new_millisecond(start_ms),
                Timestamp::new_millisecond(end_ms),
            )
            .unwrap();
            let mut levels: Vec<_> = snapshot
                .files(range, max_level)
                .map(|file| file.unwrap().level)
                .collect();
            levels.sort_unstable();
            assert_eq!(levels, expected, "range={range:?}, max_level={max_level:?}");
        }
    }
}
