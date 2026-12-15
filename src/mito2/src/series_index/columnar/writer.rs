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

use async_trait::async_trait;
use datatypes::arrow::array::{Array, BinaryArray, DictionaryArray};
use datatypes::arrow::datatypes::UInt32Type;
use datatypes::arrow::record_batch::RecordBatch;
use mito_codec::row_converter::SparseOffsetsCache;
use object_store::ObjectStore;
use store_api::metadata::RegionMetadataRef;
use store_api::storage::FileId;

use crate::cache::file_cache::FileType;
use crate::error::Result;
use common_time::Timestamp;
use common_time::timestamp::TimeUnit;

use crate::series_index::artifact_writer::Outputs;
use crate::series_index::columnar::codec::{self, encode_dictionary, encode_integers};
use crate::series_index::columnar::metadata::{
    self, Block, Column, Page, PageReference, Trailer, pack,
};
use crate::series_index::columnar::{
    ColumnarSeriesFormat, Part, TimeBounds, catalog, invalid, require,
};
use crate::series_index::format::FormatWriter;
use crate::series_index::identity::ExactSeriesKey;
use crate::series_index::identity::decode_series_identity;
use crate::series_index::writer::{tag_columns, validate_metadata};
use crate::series_index::{
    MAX_TS_COLUMN, MIN_TS_COLUMN, MetricSeriesId, ROW_COUNT_COLUMN, TSID_COLUMN,
};
use crate::sst::file::{NarthexPartMeta, NarthexSeriesIndexMeta};

/// Maximum owned row bytes per block; a single larger row is flushed on its own.
const BLOCK_BYTE_BUDGET: usize = 8 * 1024 * 1024;

#[derive(Debug)]
struct Row {
    /// The exact series identity; `id` is only its prefix.
    key: ExactSeriesKey,
    count: u64,
    min: i64,
    max: i64,
    tags: Vec<Option<String>>,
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
    last_key: Vec<u8>,
    current: Option<Row>,
    rows: Vec<Row>,
    row_bytes: usize,
    leaves: Vec<Vec<Block>>,
    leaf_bytes: usize,
    descriptor_bytes: usize,
    position: u64,
    part_rows: u64,
    failed: bool,
}
impl ColumnarWriter {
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
            outputs: Outputs {
                store,
                active: None,
                paths: Vec::new(),
                committed: false,
                upload: None,
            },
            tags,
            offsets: SparseOffsetsCache::new(),
            buffer: Vec::new(),
            last_key: Vec::new(),
            current: None,
            rows: Vec::new(),
            row_bytes: 0,
            leaves: Vec::new(),
            leaf_bytes: 12,
            descriptor_bytes: 0,
            position: 0,
            part_rows: 0,
            failed: false,
        })
    }

    async fn push_current(&mut self) -> Result<()> {
        if let Some(row) = self.current.take() {
            let row_bytes = std::mem::size_of::<Row>()
                + row.tags.capacity() * std::mem::size_of::<Option<String>>()
                + row
                    .tags
                    .iter()
                    .flatten()
                    .map(String::capacity)
                    .sum::<usize>();
            if self.row_bytes.saturating_add(row_bytes) > BLOCK_BYTE_BUDGET
                || self
                    .rows
                    .first()
                    .is_some_and(|first| first.key.id().table_id != row.key.id().table_id)
            {
                self.flush_block().await?;
            }
            self.row_bytes += row_bytes;
            self.rows.push(row);
            if self.rows.len() >= self.options.block_rows || self.row_bytes >= BLOCK_BYTE_BUDGET {
                self.flush_block().await?;
            }
        }
        Ok(())
    }

    /// Aggregates the input rows represented by one exact key.
    ///
    /// Identity is the exact sparse primary key, never `(table_id, tsid)`: distinct
    /// series may share a `tsid`, and both keep their own row and labels. Rows carry
    /// their tags and are ordered by exact key, so the format can represent the pair
    /// without inventing a second identity.
    /// `min` and `max` bound the input rows of `key`. They are rounded outward to the writer's
    /// time unit and bound granularity; a bound that overflows the unit becomes unbounded.
    pub(crate) async fn append_key(
        &mut self,
        key: &[u8],
        count: u64,
        min: Timestamp,
        max: Timestamp,
    ) -> Result<()> {
        let unit = self.time_bounds.unit;
        let min = self
            .time_bounds
            .floor(min.convert_to(unit).map_or(i64::MIN, |t| t.value()));
        let max = self
            .time_bounds
            .ceil(max.convert_to_ceil(unit).map_or(i64::MAX, |t| t.value()));
        if self.current.is_some() && key == self.last_key.as_slice() {
            if let Some(row) = self.current.as_mut() {
                row.count = row
                    .count
                    .checked_add(count)
                    .ok_or_else(|| invalid("series row count overflow"))?;
                row.min = row.min.min(min);
                row.max = row.max.max(max);
            }
            return Ok(());
        }
        let (exact, tags) =
            decode_series_identity(key, &self.tags, &mut self.offsets, &mut self.buffer)?;
        if self.current.is_some() {
            // Input arrives in sparse-key order. A regression is a contract violation,
            // and the previous key cannot be the current one: equal keys return above.
            // A different key that shares `(table_id, tsid)` is a different series and
            // becomes its own row.
            require(
                key > self.last_key.as_slice(),
                "series input is not sorted by primary key",
            )?;
        }
        self.push_current().await?;
        self.current = Some(Row {
            key: exact,
            count,
            min,
            max,
            tags,
        });
        self.last_key.clear();
        self.last_key.extend_from_slice(key);
        Ok(())
    }

    async fn write_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        require(batch.num_columns() >= 4, "series input is not a flat batch")?;
        let pk = batch.column(crate::sst::parquet::flat_format::primary_key_column_index(
            batch.num_columns(),
        ));
        let (ts, unit) = timestamp_values(batch.column(
            crate::sst::parquet::flat_format::time_index_column_index(batch.num_columns()),
        ))?;
        if let Some(keys) = pk.as_any().downcast_ref::<BinaryArray>() {
            require(keys.null_count() == 0, "null series primary key")?;
            for (row, key) in keys.iter().flatten().enumerate() {
                let t = Timestamp::new(ts.value(row), unit);
                self.append_key(key, 1, t, t).await?;
            }
        } else if let Some(keys) = pk.as_any().downcast_ref::<DictionaryArray<UInt32Type>>() {
            require(keys.null_count() == 0, "null series primary key")?;
            let values = keys
                .values()
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or_else(|| invalid("series dictionary values must be binary"))?;
            for (row, key) in keys.keys().values().iter().enumerate() {
                require(
                    (*key as usize) < values.len() && !values.is_null(*key as usize),
                    "invalid series dictionary primary key",
                )?;
                let t = Timestamp::new(ts.value(row), unit);
                self.append_key(values.value(*key as usize), 1, t, t)
                    .await?;
            }
        } else {
            return Err(invalid(
                "series primary key must be binary or UInt32 dictionary",
            ));
        }
        Ok(())
    }

    async fn flush_block(&mut self) -> Result<()> {
        if self.rows.is_empty() {
            return Ok(());
        }
        let rows = std::mem::take(&mut self.rows);
        self.row_bytes = 0;
        // TODO: benchmark inline versus offloaded codecs for latency, throughput,
        // and async-worker responsiveness before adding scheduling overhead.
        let (mut block, chunks) = encode_block(rows, &self.tags, &self.options)?;
        let mut descriptor = Vec::new();
        block.encode(&mut descriptor);
        require(
            descriptor.len() + 12 <= metadata::PAGE_LIMIT,
            "series descriptor exceeds leaf limit",
        )?;
        let needs_leaf =
            !self.leaves.is_empty() && self.leaf_bytes + descriptor.len() > self.options.page_bytes;
        if self.outputs.active.is_some()
            && (self.position >= self.options.part_bytes
                || self.descriptor_bytes >= self.options.metadata_bytes
                || needs_leaf && self.leaves.len() == self.options.root_capacity)
        {
            self.finish_part(false).await?;
        }
        self.ensure_part().await?;
        for (column, chunk) in block.columns.iter_mut().zip(chunks) {
            column.payload.offset = self.position;
            self.position = column.payload.end()?;
            self.outputs.write(chunk).await?;
        }
        if self.leaves.is_empty() || self.leaf_bytes + descriptor.len() > self.options.page_bytes {
            self.leaves.push(Vec::new());
            self.leaf_bytes = 12;
        }
        self.leaf_bytes += descriptor.len();
        self.descriptor_bytes += descriptor.len();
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
            self.outputs.write(metadata::header()).await?;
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
        self.outputs.write(bytes).await?;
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
        self.outputs.write(trailer.encode()).await?;
        self.outputs.close(FileType::Series(part_id)).await?;
        self.parts[part_id as usize].file_size = file_length;
        self.position = 0;
        self.part_rows = 0;
        self.descriptor_bytes = 0;
        self.leaf_bytes = 12;
        Ok(trailer)
    }

    async fn complete(&mut self) -> Result<(u64, NarthexSeriesIndexMeta)> {
        require(!self.failed, "series writer failed previously")?;
        self.push_current().await?;
        self.flush_block().await?;
        let trailer = self.finish_part(true).await?;
        let mut file_size = 0u64;
        let mut parts = smallvec::SmallVec::with_capacity(self.parts.len());
        for part in &self.parts {
            file_size = file_size
                .checked_add(part.file_size)
                .ok_or_else(|| invalid("series artifact length overflow"))?;
            parts.push(NarthexPartMeta {
                file_size: part.file_size,
            });
        }
        let catalog_tail_size = trailer.file_length - trailer.catalog_start()?;
        self.outputs.commit().await;
        Ok((
            file_size,
            NarthexSeriesIndexMeta {
                parts,
                catalog_tail_size,
            },
        ))
    }
}

#[async_trait]
impl FormatWriter for ColumnarWriter {
    type Output = (u64, NarthexSeriesIndexMeta);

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

fn encode_block(
    rows: Vec<Row>,
    tags: &[(u32, std::sync::Arc<str>)],
    options: &ColumnarSeriesFormat,
) -> Result<(Block, Vec<Vec<u8>>)> {
    let first = rows
        .first()
        .ok_or_else(|| invalid("empty series block"))?
        .key
        .id();
    let last = rows
        .last()
        .ok_or_else(|| invalid("empty series block"))?
        .key
        .id();
    let mut block = Block {
        table_id: first.table_id,
        first: first.tsid,
        last: last.tsid,
        rows: rows.len() as u32,
        columns: Vec::new(),
    };
    let mut chunks = Vec::new();
    for (name, values) in [
        (
            TSID_COLUMN,
            rows.iter().map(|r| r.key.id().tsid).collect::<Vec<_>>(),
        ),
        (ROW_COUNT_COLUMN, rows.iter().map(|r| r.count).collect()),
        (MIN_TS_COLUMN, rows.iter().map(|r| r.min as u64).collect()),
        (MAX_TS_COLUMN, rows.iter().map(|r| r.max as u64).collect()),
    ] {
        let (payload, bytes) = pack(
            &encode_integers(&values),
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
    for (index, (_, name)) in tags.iter().enumerate() {
        let values: Vec<_> = rows.iter().map(|row| row.tags[index].as_deref()).collect();
        let null_count = values.iter().filter(|v| v.is_none()).count() as u32;
        if null_count == block.rows {
            continue;
        }
        let min = values
            .iter()
            .flatten()
            .min()
            .copied()
            .ok_or_else(|| invalid("missing tag minimum"))?;
        let max = values
            .iter()
            .flatten()
            .max()
            .copied()
            .ok_or_else(|| invalid("missing tag maximum"))?;
        let (payload, bytes) = pack(
            &encode_dictionary(&values)?,
            0,
            codec::DICTIONARY,
            options.compression,
            options.zstd_level,
            false,
        )?;
        block.columns.push(Column {
            name: name.clone(),
            ordinal: Some(u32::try_from(index).map_err(|_| invalid("series ordinal overflow"))?),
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
    Ok((block, chunks))
}
