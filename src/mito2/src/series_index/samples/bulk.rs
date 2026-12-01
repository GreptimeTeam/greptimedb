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
use snafu::{IntoError, ResultExt};
use store_api::storage::{FileId, RegionId};
use tokio_util::sync::CancellationToken;

use crate::access_layer::OperationType;
use crate::cache::file_cache::{FileType, IndexKey};
use crate::cache::write_cache::{UploadOptions, WriteCache};
use crate::error::{OpenDalSnafu, Result, SstWriteCancelledSnafu};
use crate::series_index::samples::metadata::{Block, Column};
use crate::series_index::samples::{MemoryArtifact, ValueColumn};
use crate::sst::location::{narthex_manifest_path, narthex_part_path};
use crate::sst::{DEFAULT_WRITE_BUFFER_SIZE, DEFAULT_WRITE_CONCURRENCY};

#[derive(Debug, Clone)]
pub(crate) struct NarthexBulkPart(pub(super) Arc<MemoryArtifact>, usize);

impl NarthexBulkPart {
    pub(super) fn new(artifact: MemoryArtifact) -> Self {
        let retained_bytes = size_of::<MemoryArtifact>()
            + artifact.manifest.len()
            + artifact.keys.len()
            + artifact.parts.capacity() * size_of::<Bytes>()
            + artifact.parts.iter().map(Bytes::len).sum::<usize>()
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
        cancellation: &CancellationToken,
    ) -> Result<()> {
        let parts = self.parts().iter().enumerate().map(|(i, data)| {
            (
                narthex_part_path(prefix, i, "samples"),
                Some(i as u32),
                data,
            )
        });
        for (path, part, bytes) in parts.chain(std::iter::once((
            narthex_manifest_path(prefix),
            None,
            self.manifest(),
        ))) {
            if let Some(cache) = cache {
                let key = IndexKey::new(region_id, self.file_id(), FileType::Samples(part));
                let files = cache.file_cache();
                write_object(
                    &files.local_store(),
                    &files.cache_file_path(key),
                    bytes,
                    cancellation,
                )
                .await?;
                cache
                    .upload_with_cancellation(
                        key,
                        &path,
                        store,
                        UploadOptions {
                            op_type: OperationType::Flush,
                            write_buffer_size: DEFAULT_WRITE_BUFFER_SIZE,
                        },
                        Some(cancellation),
                    )
                    .await?;
            } else if let Err(error) = write_object(store, &path, bytes, cancellation).await {
                if let Err(err) = store.delete_with(prefix).recursive(true).await {
                    common_telemetry::warn!(err; "Cleaning failed Narthex upload {prefix}");
                }
                return Err(error);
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
    pub(crate) fn manifest(&self) -> &Bytes {
        &self.0.manifest
    }
    pub(crate) fn parts(&self) -> &[Bytes] {
        &self.0.parts
    }
    pub(crate) fn size_bytes(&self) -> usize {
        self.1
    }

    pub(super) fn key(&self, block: &Block) -> Bytes {
        let start = block.key.offset as usize;
        self.0.keys.slice(start..start + block.key.length as usize)
    }

    pub(crate) fn primary_keys(&self) -> crate::memtable::BoxedPrimaryKeyIterator {
        let part = self.clone();
        Box::new((0..part.0.blocks.len()).map(move |index| {
            let (_, block) = &part.0.blocks[index];
            part.key(block)
        }))
    }
}

async fn write_object(
    store: &ObjectStore,
    path: &str,
    bytes: &Bytes,
    cancellation: &CancellationToken,
) -> Result<()> {
    let mut writer = cancellation
        .run_until_cancelled(async {
            store
                .writer_with(path)
                .chunk(DEFAULT_WRITE_BUFFER_SIZE.as_bytes() as usize)
                .concurrent(DEFAULT_WRITE_CONCURRENCY)
                .await
        })
        .await
        .ok_or_else(|| SstWriteCancelledSnafu.build())?
        .context(OpenDalSnafu)?;
    let result = cancellation
        .run_until_cancelled(async {
            writer.write(bytes.clone()).await?;
            writer.close().await
        })
        .await;
    let result = match result {
        Some(result) => result
            .map(|_| ())
            .map_err(|error| OpenDalSnafu.into_error(error)),
        None => Err(SstWriteCancelledSnafu.build()),
    };
    if result.is_err()
        && let Err(err) = writer.abort().await
    {
        common_telemetry::warn!(err; "Aborting failed Narthex upload {path}");
    }
    result
}
