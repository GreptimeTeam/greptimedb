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

use super::MetricSeriesId;
use crate::access_layer::OperationType;
use crate::cache::file_cache::{FileType, IndexKey};
use crate::cache::write_cache::{UploadOptions, WriteCache};
use crate::error::DecodeSnafu;
use crate::error::{OpenDalSnafu, Result};
use crate::series_index::columnar::invalid;
use crate::series_index::samples::metadata::{Block, Column};
use crate::series_index::samples::{MemoryArtifact, MemorySamplePart, ValueColumn};
use crate::sst::file::FileMeta;
use crate::sst::location::narthex_part_path;
use crate::sst::{DEFAULT_WRITE_BUFFER_SIZE, DEFAULT_WRITE_CONCURRENCY};
use datatypes::arrow::array::{Array, ArrayBuilder, StringArray, StringBuilder};
use mito_codec::row_converter::sparse::SparsePrimaryKeyView;
use mito_codec::row_converter::{SparseOffsetsCache, SparsePrimaryKeyCodec};

#[derive(Debug, Clone)]
pub(crate) struct NarthexBulkPart(pub(super) Arc<MemoryArtifact>, usize);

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

    pub(crate) fn flush_series_index(&self) -> Option<FileMeta> {
        self.0
            .flush_series_index
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub(crate) fn set_flush_series_index(&self, output: FileMeta) {
        *self
            .0
            .flush_series_index
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(output);
    }

    pub(crate) async fn upload(
        &self,
        store: &ObjectStore,
        prefix: &str,
        region_id: RegionId,
        cache: Option<&WriteCache>,
        preserve_existing: bool,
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
                if !preserve_existing
                    && let Err(err) = store.delete_with(prefix).recursive(true).await
                {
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

    pub(crate) fn parts(&self) -> &[MemorySamplePart] {
        &self.0.parts
    }
    pub(crate) fn size_bytes(&self) -> usize {
        self.1
    }

    pub(crate) fn series(&self) -> &MemorySeries {
        &self.0.series
    }

    /// Aggregate adjacent blocks for a direct flush without decoding sample payloads.
    pub(crate) fn series_bounds(&self) -> impl Iterator<Item = (u64, i64, i64)> + '_ {
        let mut blocks = self.0.blocks.iter().peekable();
        std::iter::from_fn(move || {
            let (_, first) = blocks.next()?;
            let mut rows = u64::from(first.rows);
            let mut max = first.max;
            while let Some((_, block)) = blocks.next_if(|(_, b)| b.id == first.id) {
                rows += u64::from(block.rows);
                max = block.max;
            }
            Some((rows, first.min, max))
        })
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

/// One entry per series, independent of the number of sample blocks.
/// Absent tag columns consume no Arrow buffers.
#[derive(Debug)]
pub(crate) struct MemorySeries {
    pub(crate) ids: Vec<MetricSeriesId>,
    pub(crate) tags: Vec<(u32, StringArray)>,
}

impl MemorySeries {
    fn size_bytes(&self) -> usize {
        self.ids.capacity() * size_of::<MetricSeriesId>()
            + self.tags.capacity() * size_of::<(u32, StringArray)>()
            + self
                .tags
                .iter()
                .map(|(_, column)| column.get_buffer_memory_size())
                .sum::<usize>()
    }

    pub(crate) fn labels(&self, row: usize) -> impl Iterator<Item = (u32, &str)> {
        self.tags
            .iter()
            .filter(move |(_, column)| column.is_valid(row))
            .map(move |(id, column)| (*id, column.value(row)))
    }

    /// Only the generic bulk iterator's raw record batches require a sparse dictionary.
    /// Prepared Narthex scans and direct flushes borrow the ID and tag columns instead.
    pub(super) fn raw_key(&self, id: MetricSeriesId) -> Result<Vec<u8>> {
        let row = self
            .ids
            .binary_search(&id)
            .map_err(|_| invalid("missing bulk series"))?;
        let codec = SparsePrimaryKeyCodec::schemaless();
        let mut key = Vec::new();
        codec
            .encode_internal(id.table_id, id.tsid, &mut key)
            .map_err(|e| invalid(e.to_string()))?;
        codec
            .encode_to_vec(
                self.labels(row)
                    .map(|(id, v)| (id, datatypes::value::ValueRef::String(v))),
                &mut key,
            )
            .map_err(|e| invalid(e.to_string()))?;
        Ok(key)
    }
}

#[derive(Default)]
pub(super) struct SeriesBuilder {
    ids: Vec<MetricSeriesId>,
    tags: Vec<(u32, StringBuilder)>,
    ordinals: std::collections::HashMap<u32, usize>,
    offsets: SparseOffsetsCache,
    buffer: Vec<u8>,
}

impl SeriesBuilder {
    pub(super) fn push(&mut self, id: MetricSeriesId, bytes: &[u8]) -> Result<()> {
        let row = self.ids.len();
        self.ids.push(id);
        let mut view = SparsePrimaryKeyView::new(bytes, &mut self.offsets).context(DecodeSnafu)?;
        view.visit_labels(|id, label| {
            if let Some(value) = label.decode(&mut self.buffer)? {
                let index = *self.ordinals.entry(id).or_insert_with(|| {
                    self.tags.push((id, StringBuilder::new()));
                    self.tags.len() - 1
                });
                let builder = &mut self.tags[index].1;
                builder.append_nulls(row - builder.len());
                builder.append_value(value);
            }
            Ok(())
        })
        .context(DecodeSnafu)
    }

    pub(super) fn finish(mut self, metadata: &store_api::metadata::RegionMetadata) -> MemorySeries {
        // A label first encountered on a later series can precede the earlier
        // labels in the canonical ordering required by raw batch consumers.
        self.tags.sort_unstable_by_key(|(id, _)| {
            metadata
                .column_by_id(*id)
                .map(|column| column.column_schema.name.as_str())
        });
        let tags = self
            .tags
            .into_iter()
            .map(|(id, mut builder)| {
                builder.append_nulls(self.ids.len() - builder.len());
                (id, builder.finish())
            })
            .collect();
        MemorySeries {
            ids: self.ids,
            tags,
        }
    }
}
