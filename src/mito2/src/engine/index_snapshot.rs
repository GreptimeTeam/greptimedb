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
use crate::sst::file::FileHandle;
use crate::sst::index::puffin_manager::{SstPuffinManager, SstPuffinReader};
use crate::sst::version::SstVersionRef;

pub(crate) struct MitoIndexSnapshot {
    pub(crate) metadata: RegionMetadataRef,
    pub(crate) ssts: SstVersionRef,
    pub(crate) manager: SstPuffinManager,
}

impl MitoIndexSnapshot {
    fn indexed_file(&self, file: &FileRef) -> Result<&FileHandle, BoxedError> {
        self.ssts
            .levels()
            .iter()
            .filter_map(|level| level.files.get(&file.file_id))
            .find(|handle| {
                handle.region_id() == file.region_id
                    && handle.meta_ref().exists_index()
                    && Some(handle.index_id().version) == file.index_version
            })
            .with_context(|| InvalidRequestSnafu {
                region_id: self.metadata.region_id,
                reason: format!("Index {file:?} is absent from this snapshot"),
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
        Box::new(
            self.ssts
                .levels()
                .iter()
                .filter(move |level| {
                    !range.is_empty() && max_level.is_none_or(|max| level.level <= max)
                })
                .flat_map(|level| level.files())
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
        payload
            .read(0..length)
            .await
            .context(puffin::error::ReadSnafu)
            .map_err(BoxedError::new)
    }
}
