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

//! Immutable samples objects resident in the bulk memtable.

use std::sync::Arc;

use bytes::Bytes;
use object_store::ObjectStore;
use snafu::ResultExt;
use store_api::storage::{FileId, RegionId};

use crate::access_layer::OperationType;
use crate::cache::file_cache::{FileType, IndexKey};
use crate::cache::write_cache::{UploadOptions, WriteCache};
use crate::error::{OpenDalSnafu, Result};
use crate::series_index::samples::metadata::{Block, Column};
use crate::series_index::samples::{MemoryArtifact, MemorySamplePart, ValueColumn};
use crate::sst::file::{FileHandle, FileMeta};
use crate::sst::location::narthex_part_path;
use crate::sst::{DEFAULT_WRITE_BUFFER_SIZE, DEFAULT_WRITE_CONCURRENCY};

#[derive(Debug, Clone)]
pub(crate) struct NarthexBulkPart(pub(super) Arc<MemoryArtifact>, usize);

impl NarthexBulkPart {
    pub(super) fn new(artifact: MemoryArtifact) -> Self {
        let retained_bytes = size_of::<MemoryArtifact>()
            + artifact.keys.len()
            + artifact.parts.capacity() * size_of::<MemorySamplePart>()
            + artifact
                .parts
                .iter()
                .map(|part| part.bytes.len())
                .sum::<usize>()
            + artifact.blocks.capacity() * size_of::<(usize, Block)>()
            + artifact
                .blocks
                .iter()
                .map(|(_, b)| b.columns.capacity() * size_of::<Column>())
                .sum::<usize>()
            + artifact.fields.capacity() * size_of::<ValueColumn>()
            + artifact
                .fields
                .iter()
                .map(|f| f.name.capacity() + f.data_type.capacity())
                .sum::<usize>();
        Self(Arc::new(artifact), retained_bytes)
    }

    pub(crate) async fn upload(
        &self,
        store: &ObjectStore,
        prefix: &str,
        region_id: RegionId,
        cache: Option<&WriteCache>,
    ) -> Result<()> {
        for (index, sample_part) in self.parts().iter().enumerate() {
            let bytes = &sample_part.bytes;
            let path = narthex_part_path(prefix, index, "samples");
            let part = index as u32;
            if let Some(cache) = cache {
                let key = IndexKey::new(region_id, self.file_id(), FileType::Samples(part));
                let files = cache.file_cache();
                write_object(
                    &files.local_store(),
                    &files.cache_file_path(key),
                    bytes.clone(),
                )
                .await
                .context(OpenDalSnafu)?;
                cache
                    .upload(
                        key,
                        &path,
                        store,
                        UploadOptions {
                            op_type: OperationType::Flush,
                            write_buffer_size: DEFAULT_WRITE_BUFFER_SIZE,
                        },
                    )
                    .await?;
            } else if let Err(error) = write_object(store, &path, bytes.clone()).await {
                if let Err(err) = store.delete_with(prefix).recursive(true).await {
                    common_telemetry::warn!(err; "Cleaning failed Narthex upload {prefix}");
                }
                return Err(error).context(OpenDalSnafu);
            }
        }
        Ok(())
    }

    pub(crate) fn series_count(&self) -> u64 {
        self.0
            .blocks
            .iter()
            .filter(|(_, block)| block.ordinal == 0)
            .count() as u64
    }

    pub(crate) fn file_id(&self) -> FileId {
        self.0.file_id
    }

    /// Pins both uploaded objects while this memtable can retry a possibly committed flush.
    pub(crate) fn retain_flush(&self, samples: FileHandle, index: FileHandle) {
        let _ = self.0.retained_flush.set((samples, index));
    }

    /// Returns the original index so a retry can publish the same immutable objects.
    pub(crate) fn retained_index(&self) -> Option<&FileMeta> {
        self.0
            .retained_flush
            .get()
            .map(|(_, index)| index.meta_ref())
    }

    pub(crate) fn parts(&self) -> &[MemorySamplePart] {
        &self.0.parts
    }
    pub(crate) fn size_bytes(&self) -> usize {
        self.1
    }

    pub(super) fn key(&self, block: &Block) -> Bytes {
        let start = block.key.offset as usize;
        self.0.keys.slice(start..start + block.key.length as usize)
    }

    /// Streams encoded keys and row counts without decoding the samples payload.
    pub(crate) fn series_keys(&self) -> impl Iterator<Item = (Bytes, u64)> + '_ {
        self.0
            .blocks
            .iter()
            .map(|(_, block)| (self.key(block), u64::from(block.rows)))
    }

    pub(crate) fn primary_keys(&self) -> crate::memtable::BoxedPrimaryKeyIterator {
        let part = self.clone();
        Box::new((0..part.0.blocks.len()).map(move |index| {
            let (_, block) = &part.0.blocks[index];
            part.key(block)
        }))
    }
}

async fn write_object(store: &ObjectStore, path: &str, bytes: Bytes) -> object_store::Result<()> {
    let mut writer = store
        .writer_with(path)
        .chunk(DEFAULT_WRITE_BUFFER_SIZE.as_bytes() as usize)
        .concurrent(DEFAULT_WRITE_CONCURRENCY)
        .await?;
    let result = match writer.write(bytes).await {
        Ok(()) => writer.close().await.map(|_| ()),
        Err(error) => Err(error),
    };
    if result.is_err()
        && let Err(err) = writer.abort().await
    {
        common_telemetry::warn!(err; "Aborting failed Narthex upload {path}");
    }
    result
}
