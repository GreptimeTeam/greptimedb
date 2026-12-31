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
#[cfg(feature = "enterprise")]
use common_time::Timestamp;
use object_store::ObjectStore;
use snafu::ResultExt;
use store_api::storage::{FileId, RegionId};

use crate::access_layer::OperationType;
use crate::cache::file_cache::{FileType, IndexKey};
#[cfg(feature = "enterprise")]
use crate::cache::remote_cache::RemoteWriteContext;
#[cfg(feature = "enterprise")]
use crate::cache::remote_write::RemoteSstBypass;
use crate::cache::write_cache::{UploadOptions, WriteCache};
use crate::error::{OpenDalSnafu, Result};
use crate::region::WriteGuardRegistry;
use crate::series_index::samples::metadata::{Block, Column};
use crate::series_index::samples::{MemoryArtifact, MemorySamplePart, ValueColumn};
use crate::series_index::samples::{NarthexFlushOutputs, NarthexFlushOutputsHandle};
use crate::sst::location::narthex_part_path;
use crate::sst::{DEFAULT_WRITE_BUFFER_SIZE, DEFAULT_WRITE_CONCURRENCY};

#[derive(Debug, Clone)]
pub(crate) struct NarthexBulkPart(pub(super) Arc<MemoryArtifact>, usize);

/// Shared-cache copy of the parts of one encoded file.
///
/// Every part of a logical file belongs to the window of the whole file, so the
/// authorization and the file's upper time bound travel together.
#[cfg(feature = "enterprise")]
#[derive(Clone, Copy)]
pub(crate) struct NarthexPartWriteThrough<'a> {
    /// Authorization opened when the write started.
    pub(crate) ctx: &'a RemoteWriteContext,
    /// Inclusive upper bound of the file's time range.
    pub(crate) file_time_end: Timestamp,
    /// Optional cancellation signal of the owning flush task.
    pub(crate) cancellation: Option<&'a tokio_util::sync::CancellationToken>,
}

impl NarthexBulkPart {
    pub(super) fn new(artifact: MemoryArtifact) -> Self {
        let retained_bytes = size_of::<MemoryArtifact>()
            + artifact.series.size_bytes()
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

    /// Artifacts of a previous attempt at this encoded part.
    ///
    /// Reading it leaves the record in place, so every retry reuses the same files instead of
    /// leaving the earlier ones behind.
    pub(crate) fn flush_outputs(&self) -> Option<NarthexFlushOutputs> {
        self.0
            .flush_outputs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Handle that clears the record of the last attempt at this part.
    pub(crate) fn flush_outputs_handle(&self) -> NarthexFlushOutputsHandle {
        NarthexFlushOutputsHandle::new(self.0.clone())
    }

    /// Drops the record of an attempt whose files were removed.
    pub(crate) fn clear_flush_outputs(&self) {
        self.flush_outputs_handle().clear();
    }

    pub(crate) fn set_flush_outputs(&self, outputs: NarthexFlushOutputs) {
        *self
            .0
            .flush_outputs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(outputs);
    }

    pub(crate) fn ensure_write_guard(&self, registry: &WriteGuardRegistry) {
        let mut guard = self
            .0
            .write_guard
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.is_none() {
            *guard = Some(registry.guard(self.0.file_id));
        }
    }

    /// Uploads every part of this encoded file.
    ///
    /// Each part is its own physical object at its own authoritative path. When
    /// `remote_write` authorizes the file's window, the bytes already resident here are
    /// offered to the shared cache as well; they are never read back from the store, and
    /// only a part the store accepted may become visible there.
    pub(crate) async fn upload(
        &self,
        store: &ObjectStore,
        prefix: &str,
        region_id: RegionId,
        cache: Option<&WriteCache>,
        preserve_existing: bool,
        #[cfg(feature = "enterprise")] remote_write: Option<NarthexPartWriteThrough<'_>>,
    ) -> Result<()> {
        #[cfg(feature = "enterprise")]
        let remote_write =
            remote_write.filter(|write| write.ctx.matches_window(write.file_time_end));
        for (index, sample_part) in self.parts().iter().enumerate() {
            let bytes = &sample_part.bytes;
            let path = narthex_part_path(prefix, index, "samples");
            let part = index as u32;
            // The copy follows this part's own upload: the queue holds a clone of the
            // resident bytes and no `Finish` precedes the accepted write.
            #[cfg(feature = "enterprise")]
            let bypass = remote_write.and_then(|write| {
                RemoteSstBypass::open_resident_samples_with_cancellation(
                    write.ctx,
                    path.clone(),
                    region_id,
                    bytes,
                    write.cancellation.cloned(),
                )
                .map(|stream| (stream, write.file_time_end))
            });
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
                            // The staged copy of this resident part is exactly these bytes.
                            expected_size: Some(bytes.len() as u64),
                        },
                    )
                    .await?;
            } else if let Err(error) = write_object(store, &path, bytes.clone()).await {
                if !preserve_existing
                    && let Err(err) = store.delete_with(prefix).recursive(true).await
                {
                    common_telemetry::warn!(err; "Cleaning failed Narthex upload {prefix}");
                }
                return Err(error).context(OpenDalSnafu);
            }
            #[cfg(feature = "enterprise")]
            if let Some((bypass, file_time_end)) = bypass {
                if remote_write
                    .and_then(|write| write.cancellation)
                    .is_some_and(tokio_util::sync::CancellationToken::is_cancelled)
                {
                    bypass.cancel();
                } else {
                    // The store holds the complete part, so the copy may be published.
                    bypass.finish(bytes.len() as u64, file_time_end);
                }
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

    pub(crate) fn parts(&self) -> &[MemorySamplePart] {
        &self.0.parts
    }
    pub(crate) fn size_bytes(&self) -> usize {
        self.1
    }

    pub(crate) fn series(&self) -> &crate::series_index::columnar::writer::EncodedSeries {
        &self.0.series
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
