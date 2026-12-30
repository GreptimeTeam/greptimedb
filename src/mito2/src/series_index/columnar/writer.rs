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

//! Streaming aggregation and owned OpenDAL outputs.

mod merge;

pub(crate) use merge::MergeCursor;

use async_trait::async_trait;
use bytes::Bytes;
use common_time::Timestamp;
use common_time::timestamp::TimeUnit;
#[cfg(test)]
use datatypes::arrow::record_batch::RecordBatch;
use mito_codec::row_converter::SparseOffsetsCache;
use mito_codec::row_converter::sparse::{COLUMN_ID_ENCODE_SIZE, SparsePrimaryKeyView};
use object_store::{Buffer, ObjectStore};
use snafu::ResultExt;
use store_api::metadata::RegionMetadataRef;
use store_api::storage::FileId;

use crate::cache::file_cache::FileType;
use crate::error::{DecodeSnafu, Result};
use crate::series_index::artifact_writer::{Outputs, PairWriteMetrics};
use crate::series_index::columnar::codec::{self, DictionaryBuilder, encode_integers};
use crate::series_index::columnar::metadata::{
    self, Block, Column, Page, PageReference, Trailer, pack, pack_into,
};
use crate::series_index::columnar::{
    ColumnarSeriesFormat, Part, TimeBounds, catalog, invalid, require,
};
use crate::series_index::coverage::BucketBounds;
use crate::series_index::format::FormatWriter;
use crate::series_index::identity::{TagOrdinals, visit_series_labels};
use crate::series_index::samples::series_id;
use crate::series_index::writer::{tag_columns, validate_metadata};
use crate::series_index::{
    MAX_TS_COLUMN, MIN_TS_COLUMN, MetricSeriesId, ROW_COUNT_COLUMN, TSID_COLUMN,
};
use crate::sst::file::{FileTimeRange, NarthexPartMeta, NarthexSeriesIndexMeta};

/// Bound decoded block size, allowing one oversized series on its own.
const BLOCK_BYTE_BUDGET: usize = 8 * 1024 * 1024;
/// Coalesces tiny per-table series blocks before handing chunks to OpenDAL.
const SERIES_WRITE_BUFFER_BYTES: usize = 512 * 1024;

type EncodedBlock = (Block, Vec<Vec<u8>>);

/// Bounds are normalized before aggregation, including for files with different units.
struct SeriesStats {
    count: u64,
    min: i64,
    max: i64,
}

impl SeriesStats {
    fn new(bounds: TimeBounds, count: u64, (min, max): FileTimeRange) -> Result<Self> {
        let min = bounds.floor(min.convert_to(bounds.unit).map_or(i64::MIN, |t| t.value()));
        let max = bounds.ceil(
            max.convert_to_ceil(bounds.unit)
                .map_or(i64::MAX, |t| t.value()),
        );
        require(min <= max, "reversed series time bounds")?;
        Ok(Self { count, min, max })
    }
}

#[derive(Default)]
struct SeriesBlock {
    table_id: u32,
    tsids: Vec<u64>,
    counts: Vec<u64>,
    /// Stored time bounds, as the u64 bit pattern of the i64 values.
    mins: Vec<u64>,
    maxs: Vec<u64>,
    // A wide region can contain many tags that are absent from this table.
    // Map schema ordinals to a compact working set for this block.
    slots: Vec<usize>,
    active: Vec<usize>,
    builders: Vec<DictionaryBuilder>,
    // Decoded values and per-row statistics, excluding codes and null entries.
    value_bytes: usize,
}

/// Final file statistics and layout for a columnar series index.
#[derive(Debug)]
pub(crate) struct ColumnarWriterOutput {
    pub(crate) file_size: u64,
    pub(crate) num_series: u64,
    pub(crate) meta: NarthexSeriesIndexMeta,
}

pub(crate) struct ColumnarWriter {
    options: ColumnarSeriesFormat,
    time_bounds: TimeBounds,
    prefix: String,
    generation: FileId,
    parts: Vec<Part>,
    outputs: Outputs,
    tags: Vec<(u32, std::sync::Arc<str>)>,
    offsets: SparseOffsetsCache,
    buffer: Vec<u8>,
    encode_scratch: Vec<u8>,
    block_payload: Vec<u8>,
    descriptor_scratch: Vec<u8>,
    write_buf: Vec<u8>,
    ordinals: TagOrdinals,
    block: SeriesBlock,
    leaves: Vec<Vec<Block>>,
    leaf_bytes: usize,
    descriptor_bytes: usize,
    position: u64,
    part_rows: u64,
    failed: bool,
}
impl ColumnarWriter {
    pub(crate) fn set_pair_metrics(&mut self, metrics: std::sync::Arc<PairWriteMetrics>) {
        self.outputs.metrics = Some(metrics);
    }

    #[cfg(feature = "enterprise")]
    pub(crate) fn set_remote_write(&mut self, remote: crate::cache::remote_write::RemoteParts) {
        self.outputs.remote = Some(Box::new(remote));
    }

    #[cfg(feature = "enterprise")]
    pub(crate) fn set_time_end(&mut self, end: Timestamp) {
        if let Some(remote) = &mut self.outputs.remote {
            remote.set_time_end(end);
        }
    }

    pub(crate) fn set_upload(&mut self, upload: crate::cache::write_cache::NarthexUpload) {
        self.outputs.upload = Some(upload);
    }

    pub(crate) fn new(
        options: ColumnarSeriesFormat,
        metadata: RegionMetadataRef,
        store: ObjectStore,
        file_id: FileId,
        region_dir: &str,
    ) -> Result<Self> {
        validate_metadata(&metadata)?;
        let prefix = crate::sst::location::narthex_series_index_dir(region_dir, file_id);
        require(
            prefix.ends_with('/') && !prefix.split('/').any(|part| part == ".."),
            "invalid narthex series prefix",
        )?;
        require(
            options.block_rows > 0
                && options.block_rows <= codec::COLUMN_LIMIT / 10
                && options.root_capacity > 0
                && options.root_capacity <= metadata::ROOT_CAPACITY
                && (12..=metadata::PAGE_TARGET).contains(&options.page_bytes),
            "invalid columnar writer options",
        )?;
        let tags = tag_columns(&metadata);
        Ok(Self {
            time_bounds: TimeBounds::new(metadata.time_index_type().unit()),
            options,
            prefix,
            generation: file_id,
            parts: Vec::new(),
            outputs: Outputs::new(store),
            ordinals: TagOrdinals::new(tags.iter().map(|(id, _)| *id)),
            block: SeriesBlock {
                slots: vec![usize::MAX; tags.len()],
                ..Default::default()
            },
            tags,
            offsets: SparseOffsetsCache::new(),
            buffer: Vec::new(),
            encode_scratch: Vec::new(),
            block_payload: Vec::new(),
            descriptor_scratch: Vec::new(),
            write_buf: Vec::new(),
            leaves: Vec::new(),
            leaf_bytes: 12,
            descriptor_bytes: 0,
            position: 0,
            part_rows: 0,
            failed: false,
        })
    }

    /// Aggregate consecutive rows with the same table ID and TSID across batches.
    ///
    /// `min` and `max` bound the input rows of `key`. They are rounded outward to the writer's
    /// time unit and bound granularity; a bound that overflows the unit becomes unbounded.
    pub(crate) async fn append_key(
        &mut self,
        key: &[u8],
        count: u64,
        min: Timestamp,
        max: Timestamp,
    ) -> Result<()> {
        let stats = SeriesStats::new(self.time_bounds, count, (min, max))?;
        self.append_run(series_id(key)?, key, stats).await
    }

    /// Append a nonempty run of one ID from a flat batch or an encoded sample page.
    pub(crate) async fn append_samples(
        &mut self,
        id: MetricSeriesId,
        key: &[u8],
        times: &[i64],
        unit: TimeUnit,
    ) -> Result<()> {
        // Standalone index builds can receive unordered timestamps within a run.
        let (min, max) = times[1..]
            .iter()
            .fold((times[0], times[0]), |(lo, hi), &t| (lo.min(t), hi.max(t)));
        self.append_samples_with_bounds(
            id,
            key,
            times.len() as u64,
            Timestamp::new(min, unit),
            Timestamp::new(max, unit),
        )
        .await
    }

    /// Append a nonempty run whose inclusive timestamp extrema are already known.
    pub(crate) async fn append_samples_with_bounds(
        &mut self,
        id: MetricSeriesId,
        key: &[u8],
        count: u64,
        min: Timestamp,
        max: Timestamp,
    ) -> Result<()> {
        let stats = SeriesStats::new(self.time_bounds, count, (min, max))?;
        self.append_run(id, key, stats).await
    }

    async fn append_run(
        &mut self,
        id: MetricSeriesId,
        key: &[u8],
        stats: SeriesStats,
    ) -> Result<()> {
        if let Some(row) = self.block.counts.len().checked_sub(1) {
            let last = (self.block.table_id, self.block.tsids[row]);
            match (id.table_id, id.tsid).cmp(&last) {
                std::cmp::Ordering::Equal => return self.block.aggregate(row, stats),
                std::cmp::Ordering::Less => {
                    return Err(invalid("series input is not sorted by primary key"));
                }
                std::cmp::Ordering::Greater => {}
            }
        }

        let (values, projected) = self.block.row_bytes(key.len());
        let needs_flush = !self.block.counts.is_empty()
            && (self.block.table_id != id.table_id
                || self.block.counts.len() >= self.options.block_rows
                || projected > BLOCK_BYTE_BUDGET);
        if needs_flush {
            self.block_payload.clear();
            let pending = self.block.encode_into(
                &self.tags,
                &self.options,
                &mut self.encode_scratch,
                &mut self.block_payload,
            )?;
            self.write_encoded_block(pending).await?;
        }
        self.block.table_id = id.table_id;
        self.block.value_bytes = self.block.value_bytes.saturating_add(values);

        // Only the first row of a new series needs its labels decoded.
        let mut view = SparsePrimaryKeyView::new(key, &mut self.offsets).context(DecodeSnafu)?;
        let row = self.block.tsids.len();
        let block = &mut self.block;
        visit_series_labels(
            &mut view,
            &self.ordinals,
            &mut self.buffer,
            |ordinal, value| {
                block.column(ordinal).append(row, value);
            },
        )?;
        block.push(id.tsid, stats);
        Ok(())
    }

    /// Append one run whose published row claims a whole coverage bucket.
    ///
    /// `count` covers the rows of `key` in this file, and the stored bounds are the bucket in
    /// the writer's unit and granularity, so the row stays covered after the bucket rolls over.
    pub(crate) async fn append_covering_samples(
        &mut self,
        id: MetricSeriesId,
        key: &[u8],
        count: u64,
        bounds: BucketBounds,
    ) -> Result<()> {
        let stats = SeriesStats::new(
            self.time_bounds,
            count,
            (bounds.start, bounds.end_inclusive),
        )?;
        self.append_run(id, key, stats).await
    }

    /// Reuse the compressed column payloads. File offsets and pages belong to the destination.
    /// ADD appends tag ordinals; absent columns in older blocks are null.
    pub(crate) async fn append_blocks(&mut self, series: &EncodedSeries) -> Result<()> {
        require(
            self.tags.starts_with(&series.tags) && series.bounds == self.time_bounds,
            "bulk series schema changed",
        )?;
        for (block, chunks) in &series.blocks {
            self.write_block(block.clone(), chunks.clone()).await?;
        }
        Ok(())
    }

    /// Reuse every compressed tag payload of a bulk block and re-encode only its time bounds.
    pub(crate) async fn append_covered_blocks(
        &mut self,
        series: &EncodedSeries,
        bounds: BucketBounds,
    ) -> Result<()> {
        require(
            self.tags.starts_with(&series.tags) && series.bounds == self.time_bounds,
            "bulk series schema changed",
        )?;
        for (block, chunks) in &series.blocks {
            let stats = SeriesStats::new(
                self.time_bounds,
                block.rows as u64,
                (bounds.start, bounds.end_inclusive),
            )?;
            let mut block = block.clone();
            let mut chunks = chunks.clone();
            for name in [MIN_TS_COLUMN, MAX_TS_COLUMN] {
                let position = block
                    .columns
                    .iter()
                    .position(|column| column.name.as_ref() == name)
                    .ok_or_else(|| invalid(format!("missing integer column {name}")))?;
                let value = if name == MIN_TS_COLUMN {
                    stats.min
                } else {
                    stats.max
                };
                let values = vec![value as u64; block.rows as usize];
                let (payload, bytes) = pack(
                    &encode_integers(&values),
                    0,
                    codec::INTEGER,
                    self.options.compression,
                    self.options.zstd_level,
                    false,
                )?;
                let column = &mut block.columns[position];
                column.payload = payload;
                column.null_count = 0;
                chunks[position] = bytes;
            }
            self.write_block(block, chunks).await?;
        }
        Ok(())
    }

    #[cfg(test)]
    async fn write_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        require(batch.num_columns() >= 4, "series input is not a flat batch")?;
        let pk = batch.column(crate::sst::parquet::flat_format::primary_key_column_index(
            batch.num_columns(),
        ));
        let (ts, unit) = timestamp_values(batch.column(
            crate::sst::parquet::flat_format::time_index_column_index(batch.num_columns()),
        ))?;
        let ids = crate::series_index::samples::SampleIds::new(pk.as_ref())?;
        let mut row = 0;
        while row < batch.num_rows() {
            let (id, end) = ids.run(row, batch.num_rows())?;
            self.append_samples(id, ids.bytes(row)?, &ts.values()[row..end], unit)
                .await?;
            row = end;
        }
        Ok(())
    }

    async fn flush_write_buf(&mut self) -> Result<()> {
        if self.write_buf.is_empty() {
            return Ok(());
        }
        let bytes = Bytes::from(std::mem::take(&mut self.write_buf));
        self.outputs.write(bytes.into()).await
    }

    async fn write_buffered(&mut self, data: &[u8]) -> Result<()> {
        if self.write_buf.is_empty() && data.len() >= SERIES_WRITE_BUFFER_BYTES {
            return self
                .outputs
                .write(Bytes::copy_from_slice(data).into())
                .await;
        }
        if self.write_buf.len() + data.len() > SERIES_WRITE_BUFFER_BYTES {
            self.flush_write_buf().await?;
        }
        self.write_buf.extend_from_slice(data);
        if self.write_buf.len() >= SERIES_WRITE_BUFFER_BYTES {
            self.flush_write_buf().await?;
        }
        Ok(())
    }

    /// Writes a block whose column payloads have already been packed consecutively
    /// into `self.block_payload`.
    async fn write_encoded_block(&mut self, mut block: Block) -> Result<()> {
        self.descriptor_scratch.clear();
        block.encode(&mut self.descriptor_scratch);
        let descriptor_len = self.descriptor_scratch.len();
        require(
            descriptor_len + 12 <= metadata::PAGE_LIMIT,
            "series descriptor exceeds leaf limit",
        )?;
        let needs_leaf =
            !self.leaves.is_empty() && self.leaf_bytes + descriptor_len > self.options.page_bytes;
        if self.outputs.active.is_some()
            && (self.position >= self.options.part_bytes
                || self.descriptor_bytes >= self.options.metadata_bytes
                || needs_leaf && self.leaves.len() == self.options.root_capacity)
        {
            self.finish_part(false).await?;
        }
        self.ensure_part().await?;
        for column in &mut block.columns {
            column.payload.offset = self.position;
            self.position = column.payload.end()?;
        }
        if self.write_buf.len() + self.block_payload.len() > SERIES_WRITE_BUFFER_BYTES {
            self.flush_write_buf().await?;
        }
        if self.write_buf.is_empty() && self.block_payload.len() >= SERIES_WRITE_BUFFER_BYTES {
            let bytes = Bytes::from(std::mem::take(&mut self.block_payload));
            self.outputs.write(bytes.into()).await?;
        } else {
            self.write_buf.extend_from_slice(&self.block_payload);
            self.block_payload.clear();
            if self.write_buf.len() >= SERIES_WRITE_BUFFER_BYTES {
                self.flush_write_buf().await?;
            }
        }
        if self.leaves.is_empty() || self.leaf_bytes + descriptor_len > self.options.page_bytes {
            self.leaves.push(Vec::new());
            self.leaf_bytes = 12;
        }
        self.leaf_bytes += descriptor_len;
        self.descriptor_bytes += descriptor_len;
        self.part_rows += u64::from(block.rows);
        self.leaves
            .last_mut()
            .ok_or_else(|| invalid("missing series leaf"))?
            .push(block);
        Ok(())
    }

    async fn write_block(&mut self, mut block: Block, chunks: Vec<Vec<u8>>) -> Result<()> {
        self.descriptor_scratch.clear();
        block.encode(&mut self.descriptor_scratch);
        let descriptor_len = self.descriptor_scratch.len();
        require(
            descriptor_len + 12 <= metadata::PAGE_LIMIT,
            "series descriptor exceeds leaf limit",
        )?;
        let needs_leaf =
            !self.leaves.is_empty() && self.leaf_bytes + descriptor_len > self.options.page_bytes;
        if self.outputs.active.is_some()
            && (self.position >= self.options.part_bytes
                || self.descriptor_bytes >= self.options.metadata_bytes
                || needs_leaf && self.leaves.len() == self.options.root_capacity)
        {
            self.finish_part(false).await?;
        }
        self.ensure_part().await?;
        debug_assert_eq!(block.columns.len(), chunks.len());
        for column in &mut block.columns {
            column.payload.offset = self.position;
            self.position = column.payload.end()?;
        }
        let total_len: usize = chunks.iter().map(Vec::len).sum();
        if self.write_buf.len() + total_len > SERIES_WRITE_BUFFER_BYTES {
            self.flush_write_buf().await?;
        }
        if self.write_buf.is_empty() && total_len >= SERIES_WRITE_BUFFER_BYTES {
            let payload = chunks.into_iter().map(Bytes::from).collect::<Buffer>();
            self.outputs.write(payload).await?;
        } else {
            for chunk in chunks {
                self.write_buf.extend_from_slice(&chunk);
            }
            if self.write_buf.len() >= SERIES_WRITE_BUFFER_BYTES {
                self.flush_write_buf().await?;
            }
        }
        if self.leaves.is_empty() || self.leaf_bytes + descriptor_len > self.options.page_bytes {
            self.leaves.push(Vec::new());
            self.leaf_bytes = 12;
        }
        self.leaf_bytes += descriptor_len;
        self.descriptor_bytes += descriptor_len;
        self.part_rows += u64::from(block.rows);
        self.leaves
            .last_mut()
            .ok_or_else(|| invalid("missing series leaf"))?
            .push(block);
        Ok(())
    }

    async fn ensure_part(&mut self) -> Result<()> {
        if self.outputs.active.is_none() {
            let id =
                u32::try_from(self.parts.len()).map_err(|_| invalid("too many series parts"))?;
            self.outputs
                .open(crate::sst::location::narthex_part_path(
                    &self.prefix,
                    id as usize,
                    "series",
                ))
                .await?;
            self.write_buf.extend_from_slice(&metadata::header());
            self.position = metadata::HEADER_SIZE;
        }
        Ok(())
    }

    async fn write_page(
        &mut self,
        page: Page,
        first: MetricSeriesId,
        last: MetricSeriesId,
    ) -> Result<PageReference> {
        let position = self.position;
        let (payload, bytes) = pack(
            &page.encode(),
            position,
            1,
            self.options.compression,
            self.options.zstd_level,
            true,
        )?;
        self.position = payload.end()?;
        self.write_buffered(&bytes).await?;
        Ok(PageReference {
            first,
            last,
            payload,
        })
    }

    async fn finish_part(&mut self, final_part: bool) -> Result<Trailer> {
        self.ensure_part().await?;
        let payload_end = self.position;
        let mut children = Vec::new();
        for leaf in std::mem::take(&mut self.leaves) {
            let first = leaf
                .first()
                .ok_or_else(|| invalid("empty series leaf"))?
                .first_id();
            let last = leaf
                .last()
                .ok_or_else(|| invalid("empty series leaf"))?
                .last_id();
            children.push(self.write_page(Page::Leaf(leaf), first, last).await?);
        }
        let (root, depth) = match children.len() {
            0 => (Trailer::empty_root(), 0),
            1 => (children.remove(0), 1),
            len => {
                let first = children[0].first;
                let last = children[len - 1].last;
                (
                    self.write_page(Page::Internal(children), first, last)
                        .await?,
                    2,
                )
            }
        };
        let part_id =
            u32::try_from(self.parts.len()).map_err(|_| invalid("too many series parts"))?;
        self.parts.push(Part {
            part_id,
            file_size: 0,
            num_series: self.part_rows,
            first: root.first,
            last: root.last,
        });
        let catalog_start = self.position;
        self.flush_write_buf().await?;
        if final_part {
            catalog::write_mapping(
                &mut self.outputs,
                &mut self.position,
                &self.tags,
                self.options.zstd_level,
            )
            .await?;
        }
        let metadata_start = self.position;
        if final_part {
            catalog::write_descriptor(
                &mut self.outputs,
                &mut self.position,
                self.time_bounds,
                &self.parts,
            )
            .await?;
        }
        let file_length = self
            .position
            .checked_add(metadata::TRAILER_SIZE)
            .ok_or_else(|| invalid("series file length overflow"))?;
        let trailer = Trailer {
            root,
            generation: self.generation,
            part_id,
            depth,
            file_length,
            payload_end,
            mapping_size: metadata_start - catalog_start,
            metadata_size: self.position - metadata_start,
            extension_size: 0,
        };
        self.outputs.write(trailer.encode().into()).await?;
        self.outputs
            .close(FileType::Series(part_id), file_length)
            .await?;
        self.parts[part_id as usize].file_size = file_length;
        self.position = 0;
        self.part_rows = 0;
        self.descriptor_bytes = 0;
        self.leaf_bytes = 12;
        Ok(trailer)
    }

    async fn complete(&mut self) -> Result<ColumnarWriterOutput> {
        require(!self.failed, "series writer failed previously")?;
        if !self.block.counts.is_empty() {
            self.block_payload.clear();
            let pending = self.block.encode_into(
                &self.tags,
                &self.options,
                &mut self.encode_scratch,
                &mut self.block_payload,
            )?;
            self.write_encoded_block(pending).await?;
        }
        let trailer = self.finish_part(true).await?;
        let mut file_size = 0u64;
        let mut num_series = 0u64;
        let mut parts = smallvec::SmallVec::with_capacity(self.parts.len());
        for part in &self.parts {
            file_size = file_size
                .checked_add(part.file_size)
                .ok_or_else(|| invalid("series artifact length overflow"))?;
            num_series = num_series
                .checked_add(part.num_series)
                .ok_or_else(|| invalid("series count overflow"))?;
            parts.push(NarthexPartMeta {
                file_size: part.file_size,
            });
        }
        let catalog_tail_size = trailer.file_length - trailer.catalog_start()?;
        self.outputs.commit().await;
        #[cfg(feature = "enterprise")]
        if let Some(remote) = self.outputs.remote.take() {
            remote.commit(self.parts.iter().map(|part| part.file_size));
        }
        Ok(ColumnarWriterOutput {
            file_size,
            num_series,
            meta: NarthexSeriesIndexMeta {
                parts,
                catalog_tail_size,
            },
        })
    }
}

#[async_trait]
impl FormatWriter for ColumnarWriter {
    type Output = ColumnarWriterOutput;

    #[cfg(test)]
    async fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        require(!self.failed, "series writer failed previously")?;
        // A cancelled write must not allow a later finish to publish partial input.
        self.failed = true;
        let result = self.write_batch(batch).await;
        if result.is_ok() {
            self.failed = false;
        }
        result
    }
    async fn finish(mut self: Box<Self>) -> Result<Self::Output> {
        let result = self.complete().await;
        if result.is_err()
            && let Err(error) = self.outputs.cleanup().await
        {
            common_telemetry::warn!(error; "Cleaning failed series build");
        }
        result
    }
    async fn abort(mut self: Box<Self>) -> Result<()> {
        self.write_buf.clear();
        self.outputs.cleanup().await
    }
}

/// Returns the values and unit of a timestamp column.
pub(crate) fn timestamp_values(
    column: &datatypes::arrow::array::ArrayRef,
) -> Result<(datatypes::arrow::array::Int64Array, TimeUnit)> {
    let (values, unit) = datatypes::timestamp::timestamp_array_to_primitive(column)
        .ok_or_else(|| invalid("series input time index is not a timestamp"))?;
    Ok((values, TimeUnit::from(&unit)))
}

impl SeriesBlock {
    fn column(&mut self, ordinal: usize) -> &mut DictionaryBuilder {
        let slot = &mut self.slots[ordinal];
        if *slot == usize::MAX {
            *slot = self.active.len();
            self.active.push(ordinal);
            if *slot == self.builders.len() {
                self.builders.push(DictionaryBuilder::default());
            }
        }
        &mut self.builders[*slot]
    }

    // Each label adds at most one dictionary entry. Its column ID gives
    // an upper bound on the label count without another scan of the key.
    fn row_bytes(&self, key_len: usize) -> (usize, usize) {
        let labels = self.slots.len().min(key_len / COLUMN_ID_ENCODE_SIZE);
        let values = key_len + size_of::<[u64; 4]>() + labels * size_of::<Option<String>>();
        // A tag first seen in this row needs codes for all preceding rows too.
        let columns = self.slots.len().min(self.active.len() + labels);
        let per_column = size_of::<Option<String>>() + (self.counts.len() + 1) * size_of::<u32>();
        let projected = self
            .value_bytes
            .saturating_add(values)
            .saturating_add(columns.saturating_mul(per_column));
        (values, projected)
    }

    /// Only a new series can split a block. Reconstructed sparse key lengths
    /// keep the packing decisions identical during merge and flush.
    fn prepare_row(
        &mut self,
        tags: &[(u32, std::sync::Arc<str>)],
        options: &ColumnarSeriesFormat,
        table_id: u32,
        key_len: usize,
    ) -> Result<Option<EncodedBlock>> {
        let (values, projected) = self.row_bytes(key_len);
        let pending = if !self.counts.is_empty()
            && (self.table_id != table_id
                || self.counts.len() >= options.block_rows
                || projected > BLOCK_BYTE_BUDGET)
        {
            Some(self.encode(tags, options)?)
        } else {
            None
        };
        self.table_id = table_id;
        self.value_bytes = self.value_bytes.saturating_add(values);
        Ok(pending)
    }

    fn push(&mut self, tsid: u64, stats: SeriesStats) {
        self.tsids.push(tsid);
        self.counts.push(stats.count);
        self.mins.push(stats.min as u64);
        self.maxs.push(stats.max as u64);
    }

    fn aggregate(&mut self, row: usize, stats: SeriesStats) -> Result<()> {
        self.counts[row] = self.counts[row]
            .checked_add(stats.count)
            .ok_or_else(|| invalid("series row count overflow"))?;
        self.mins[row] = (self.mins[row] as i64).min(stats.min) as u64;
        self.maxs[row] = (self.maxs[row] as i64).max(stats.max) as u64;
        Ok(())
    }

    fn encode_into(
        &mut self,
        tags: &[(u32, std::sync::Arc<str>)],
        options: &ColumnarSeriesFormat,
        scratch: &mut Vec<u8>,
        payload_buf: &mut Vec<u8>,
    ) -> Result<Block> {
        let mut block = Block {
            table_id: self.table_id,
            first: *self
                .tsids
                .first()
                .ok_or_else(|| invalid("empty series block"))?,
            last: *self
                .tsids
                .last()
                .ok_or_else(|| invalid("empty series block"))?,
            rows: self.tsids.len() as u32,
            columns: Vec::with_capacity(4 + self.active.len()),
        };
        for (name, values) in [
            (TSID_COLUMN, &self.tsids),
            (ROW_COUNT_COLUMN, &self.counts),
            (MIN_TS_COLUMN, &self.mins),
            (MAX_TS_COLUMN, &self.maxs),
        ] {
            let encoded = encode_integers(values);
            let payload = pack_into(
                &encoded,
                0,
                codec::INTEGER,
                options.compression,
                options.zstd_level,
                false,
                payload_buf,
            )?;
            block.columns.push(Column {
                name: name.into(),
                ordinal: None,
                payload,
                null_count: 0,
                bounds: None,
            });
        }
        let mut tag_bounds = Vec::with_capacity(self.active.len());
        // Column descriptors must remain in schema order.
        self.active.sort_unstable();
        for &index in &self.active {
            let name = &tags[index].1;
            let column = &self.builders[self.slots[index]];
            let Some((min, max)) = column.bounds()? else {
                continue;
            };
            let null_count = column.null_count(self.tsids.len()) as u32;
            column.encode(self.tsids.len(), scratch)?;
            let payload = pack_into(
                scratch,
                0,
                codec::DICTIONARY,
                options.compression,
                options.zstd_level,
                false,
                payload_buf,
            )?;
            block.columns.push(Column {
                name: name.clone(),
                ordinal: Some(
                    u32::try_from(index).map_err(|_| invalid("series ordinal overflow"))?,
                ),
                payload,
                null_count,
                bounds: None,
            });
            tag_bounds.push((min, max));
        }
        // Bounds are optional. Keep them only when the descriptor fits in a metadata page.
        let bounds_size: usize = tag_bounds
            .iter()
            .map(|(min, max)| 2 * size_of::<u64>() + min.len() + max.len())
            .sum();
        if 12 + block.encoded_size_without_bounds() + bounds_size <= metadata::PAGE_LIMIT {
            for (column, (min, max)) in block.columns.iter_mut().skip(4).zip(tag_bounds) {
                column.bounds = Some((min.to_owned(), max.to_owned()));
            }
        }
        self.reset_after_encode();
        Ok(block)
    }

    fn encode(
        &mut self,
        tags: &[(u32, std::sync::Arc<str>)],
        options: &ColumnarSeriesFormat,
    ) -> Result<EncodedBlock> {
        let mut block = Block {
            table_id: self.table_id,
            first: *self
                .tsids
                .first()
                .ok_or_else(|| invalid("empty series block"))?,
            last: *self
                .tsids
                .last()
                .ok_or_else(|| invalid("empty series block"))?,
            rows: self.tsids.len() as u32,
            columns: Vec::new(),
        };
        let mut chunks = Vec::new();
        for (name, values) in [
            (TSID_COLUMN, &self.tsids),
            (ROW_COUNT_COLUMN, &self.counts),
            (MIN_TS_COLUMN, &self.mins),
            (MAX_TS_COLUMN, &self.maxs),
        ] {
            let (payload, bytes) = pack(
                &encode_integers(values),
                0,
                codec::INTEGER,
                options.compression,
                options.zstd_level,
                false,
            )?;
            block.columns.push(Column {
                name: name.into(),
                ordinal: None,
                payload,
                null_count: 0,
                bounds: None,
            });
            chunks.push(bytes);
        }
        let mut tag_bounds = Vec::new();
        let mut scratch = Vec::new();
        // Column descriptors must remain in schema order.
        self.active.sort_unstable();
        for &index in &self.active {
            let name = &tags[index].1;
            let column = &self.builders[self.slots[index]];
            let Some((min, max)) = column.bounds()? else {
                continue;
            };
            let null_count = column.null_count(self.tsids.len()) as u32;
            column.encode(self.tsids.len(), &mut scratch)?;
            let (payload, bytes) = pack(
                &scratch,
                0,
                codec::DICTIONARY,
                options.compression,
                options.zstd_level,
                false,
            )?;
            block.columns.push(Column {
                name: name.clone(),
                ordinal: Some(
                    u32::try_from(index).map_err(|_| invalid("series ordinal overflow"))?,
                ),
                payload,
                null_count,
                bounds: None,
            });
            tag_bounds.push((min, max));
            chunks.push(bytes);
        }
        // Bounds are optional. Keep them only when the descriptor fits in a metadata page.
        let bounds_size: usize = tag_bounds
            .iter()
            .map(|(min, max)| 2 * size_of::<u64>() + min.len() + max.len())
            .sum();
        if 12 + block.encoded_size_without_bounds() + bounds_size <= metadata::PAGE_LIMIT {
            for (column, (min, max)) in block.columns.iter_mut().skip(4).zip(tag_bounds) {
                column.bounds = Some((min.to_owned(), max.to_owned()));
            }
        }
        self.reset_after_encode();
        Ok((block, chunks))
    }

    fn reset_after_encode(&mut self) {
        self.tsids.clear();
        self.counts.clear();
        self.mins.clear();
        self.maxs.clear();
        self.value_bytes = 0;
        self.builders.truncate(self.active.len());
        for index in self.active.drain(..) {
            self.slots[index] = usize::MAX;
        }
        // Retained builders are limited to the last block's working set and byte budget.
        let mut retained = 0;
        self.builders.retain_mut(|builder| {
            let capacity = builder.capacity_bytes();
            if capacity > BLOCK_BYTE_BUDGET - retained {
                return false;
            }
            retained += capacity;
            builder.clear();
            true
        });
    }
}

/// Compressed series columns shared by discovery and direct flush.
#[derive(Debug)]
pub(crate) struct EncodedSeries {
    pub(super) tags: Vec<(u32, std::sync::Arc<str>)>,
    pub(super) bounds: TimeBounds,
    pub(super) blocks: Vec<EncodedBlock>,
}

impl EncodedSeries {
    /// Number of encoded blocks, in row order.
    pub(crate) fn block_count(&self) -> usize {
        self.blocks.len()
    }

    pub(crate) fn size_bytes(&self) -> usize {
        self.tags.capacity() * size_of::<(u32, std::sync::Arc<str>)>()
            + self.tags.iter().map(|(_, name)| name.len()).sum::<usize>()
            + self.blocks.capacity() * size_of::<EncodedBlock>()
            + self
                .blocks
                .iter()
                .map(|(b, chunks)| {
                    b.columns.capacity() * size_of::<Column>()
                        + b.columns
                            .iter()
                            .filter_map(|c| c.bounds.as_ref())
                            .map(|(a, b)| a.capacity() + b.capacity())
                            .sum::<usize>()
                        + chunks.capacity() * size_of::<Vec<u8>>()
                        + chunks.iter().map(Vec::capacity).sum::<usize>()
                })
                .sum::<usize>()
    }
}

/// Accumulates one table-local block while the sample writer consumes sorted rows.
pub(crate) struct BulkSeriesEncoder {
    output: EncodedSeries,
    options: ColumnarSeriesFormat,
    ordinals: TagOrdinals,
    offsets: SparseOffsetsCache,
    buffer: Vec<u8>,
    block: SeriesBlock,
}

impl BulkSeriesEncoder {
    pub(crate) fn new(metadata: &RegionMetadataRef) -> Self {
        let tags = tag_columns(metadata);
        Self {
            block: SeriesBlock {
                slots: vec![usize::MAX; tags.len()],
                ..Default::default()
            },
            ordinals: TagOrdinals::new(tags.iter().map(|(id, _)| *id)),
            output: EncodedSeries {
                tags,
                bounds: TimeBounds::new(metadata.time_index_type().unit()),
                blocks: Vec::new(),
            },
            options: ColumnarSeriesFormat::default(),
            offsets: Default::default(),
            buffer: Vec::new(),
        }
    }

    pub(crate) fn push(&mut self, id: MetricSeriesId, key: &[u8], time: i64) -> Result<()> {
        let stats = SeriesStats {
            count: 1,
            min: self.output.bounds.floor(time),
            max: self.output.bounds.ceil(time),
        };
        let block = &mut self.block;
        if block.table_id == id.table_id && block.tsids.last() == Some(&id.tsid) {
            return block.aggregate(block.tsids.len() - 1, stats);
        }
        if let Some(encoded) =
            block.prepare_row(&self.output.tags, &self.options, id.table_id, key.len())?
        {
            self.output.blocks.push(encoded);
        }
        let mut view = SparsePrimaryKeyView::new(key, &mut self.offsets).context(DecodeSnafu)?;
        let row = block.tsids.len();
        visit_series_labels(
            &mut view,
            &self.ordinals,
            &mut self.buffer,
            |ordinal, value| {
                block.column(ordinal).append(row, value);
            },
        )?;
        block.push(id.tsid, stats);
        Ok(())
    }

    pub(crate) fn finish(mut self) -> Result<EncodedSeries> {
        if !self.block.tsids.is_empty() {
            self.output
                .blocks
                .push(self.block.encode(&self.output.tags, &self.options)?);
        }
        Ok(self.output)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sparse_block_charges_late_columns_for_prior_rows() {
        let mut block = SeriesBlock {
            slots: vec![usize::MAX; 10_000],
            counts: vec![1; 128],
            value_bytes: BLOCK_BYTE_BUDGET - 256 * 1024,
            ..Default::default()
        };
        block.column(42).append(0, "a");
        block.column(42).append(1, "b");
        assert_eq!(block.active.len(), 1);

        // The same sparse key fits early in a block. Later, the codes for
        // preceding rows in the new columns exhaust the remaining budget.
        let key_len = 128;
        assert!(block.row_bytes(key_len).1 < BLOCK_BYTE_BUDGET);
        block.counts.resize(4096, 1);
        assert!(block.row_bytes(0).1 < BLOCK_BYTE_BUDGET);
        assert!(block.row_bytes(key_len).1 > BLOCK_BYTE_BUDGET);
    }

    #[test]
    fn active_columns_are_ordered_and_reset_between_blocks() {
        let tags = [(1, "a".into()), (2, "b".into()), (3, "c".into())];
        let options = ColumnarSeriesFormat::default();
        let mut block = SeriesBlock {
            slots: vec![usize::MAX; tags.len()],
            ..Default::default()
        };
        for id in 0..2 {
            block.tsids.push(id);
            block.counts.push(1);
            block.mins.push(0);
            block.maxs.push(0);
        }
        block.column(2).append(0, "first");
        block.column(0).append(1, "late");
        let (encoded, _) = block.encode(&tags, &options).unwrap();
        assert_eq!(encoded.columns.len(), 6);
        assert_eq!(encoded.columns[4].ordinal, Some(0));
        assert_eq!(encoded.columns[4].null_count, 1);
        assert_eq!(encoded.columns[5].ordinal, Some(2));
        assert!(block.active.is_empty());
        assert!(block.slots.iter().all(|&slot| slot == usize::MAX));

        block.tsids.push(3);
        block.counts.push(1);
        block.mins.push(0);
        block.maxs.push(0);
        block.column(1).append(0, "new");
        let (encoded, _) = block.encode(&tags, &options).unwrap();
        assert_eq!(encoded.columns.len(), 5);
        assert_eq!(encoded.columns[4].ordinal, Some(1));
        assert_eq!(encoded.columns[4].null_count, 0);
        assert_eq!(
            encoded.columns[4].bounds,
            Some(("new".into(), "new".into()))
        );
    }
}
