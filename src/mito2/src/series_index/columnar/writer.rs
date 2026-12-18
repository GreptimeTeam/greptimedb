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
use common_time::Timestamp;
use common_time::timestamp::TimeUnit;
use datatypes::arrow::array::{Array, BinaryArray, DictionaryArray};
use datatypes::arrow::datatypes::UInt32Type;
use datatypes::arrow::record_batch::RecordBatch;
use mito_codec::row_converter::SparseOffsetsCache;
use mito_codec::row_converter::sparse::SparsePrimaryKeyView;
use object_store::ObjectStore;
use snafu::ResultExt;
use store_api::metadata::RegionMetadataRef;
use store_api::storage::FileId;

use crate::cache::file_cache::FileType;
use crate::error::{DecodeSnafu, Result};
use crate::series_index::artifact_writer::Outputs;
use crate::series_index::columnar::codec::{self, DictionaryBuilder, encode_integers};
use crate::series_index::columnar::metadata::{
    self, Block, Column, Page, PageReference, Trailer, pack,
};
use crate::series_index::columnar::{
    ColumnarSeriesFormat, Part, TimeBounds, catalog, invalid, require,
};
use crate::series_index::format::FormatWriter;
use crate::series_index::identity::{TagOrdinals, visit_series_labels};
use crate::series_index::writer::{tag_columns, validate_metadata};
use crate::series_index::{
    MAX_TS_COLUMN, MIN_TS_COLUMN, MetricSeriesId, ROW_COUNT_COLUMN, TSID_COLUMN,
};
use crate::sst::file::{FileTimeRange, NarthexPartMeta, NarthexSeriesIndexMeta};

/// Bound decoded block size, allowing one oversized series on its own.
const BLOCK_BYTE_BUDGET: usize = 8 * 1024 * 1024;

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
    columns: Vec<Option<Box<DictionaryBuilder>>>,
    // Only these dictionaries contain values in the current block.
    active: Vec<usize>,
    retained_bytes: usize,
    decoded_bytes: usize,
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
    ordinals: TagOrdinals,
    last_key: Vec<u8>,
    block: SeriesBlock,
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
            ordinals: TagOrdinals::new(tags.iter().map(|(id, _)| *id)),
            block: SeriesBlock {
                columns: (0..tags.len()).map(|_| None).collect(),
                ..Default::default()
            },
            tags,
            offsets: SparseOffsetsCache::new(),
            buffer: Vec::new(),
            last_key: Vec::new(),
            leaves: Vec::new(),
            leaf_bytes: 12,
            descriptor_bytes: 0,
            position: 0,
            part_rows: 0,
            failed: false,
        })
    }

    /// Keep the last series open across batches and block boundaries. Two keys
    /// sharing a table and TSID can still identify distinct series.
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
        if let Some(row) = self.block.counts.len().checked_sub(1) {
            match key.cmp(&self.last_key) {
                std::cmp::Ordering::Equal => return self.block.aggregate(row, stats),
                std::cmp::Ordering::Less => {
                    return Err(invalid("series input is not sorted by primary key"));
                }
                std::cmp::Ordering::Greater => {}
            }
        }

        let mut view = SparsePrimaryKeyView::new(key, &mut self.offsets).context(DecodeSnafu)?;
        let block = &mut self.block;
        let pending = block.prepare_row(&self.tags, &self.options, view.table_id(), key.len())?;
        let row = block.tsids.len();
        visit_series_labels(
            &mut view,
            &self.ordinals,
            &mut self.buffer,
            |ordinal, value| {
                block.column(ordinal).append(row, value);
            },
        )?;
        block.push(view.tsid(), stats);
        self.last_key.clear();
        self.last_key.extend_from_slice(key);
        if let Some((block, chunks)) = pending {
            self.write_block(block, chunks).await?;
        }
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

    async fn write_block(&mut self, mut block: Block, chunks: Vec<Vec<u8>>) -> Result<()> {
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

    async fn complete(&mut self) -> Result<ColumnarWriterOutput> {
        require(!self.failed, "series writer failed previously")?;
        if !self.block.counts.is_empty() {
            let (block, chunks) = self.block.encode(&self.tags, &self.options)?;
            self.write_block(block, chunks).await?;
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

impl SeriesBlock {
    fn column(&mut self, ordinal: usize) -> &mut DictionaryBuilder {
        let column = self.columns[ordinal].get_or_insert_with(Default::default);
        if column.is_empty() {
            self.active.push(ordinal);
            // An idle dictionary is no longer charged against the reuse budget.
            self.retained_bytes -= column.capacity_bytes();
        }
        column
    }

    /// Only a new exact key can split a block. The two input paths use the same
    /// encoded length so a merge and a flush make identical packing decisions.
    fn prepare_row(
        &mut self,
        tags: &[(u32, std::sync::Arc<str>)],
        options: &ColumnarSeriesFormat,
        table_id: u32,
        key_len: usize,
    ) -> Result<Option<EncodedBlock>> {
        let bytes = key_len + size_of::<[u64; 4]>() + tags.len() * size_of::<Option<String>>();
        let pending = if !self.counts.is_empty()
            && (self.table_id != table_id
                || self.counts.len() >= options.block_rows
                || self.decoded_bytes.saturating_add(bytes) > BLOCK_BYTE_BUDGET)
        {
            Some(self.encode(tags, options)?)
        } else {
            None
        };
        self.table_id = table_id;
        self.decoded_bytes += bytes;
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
        // Keep the same on-disk order, independent of label arrival order.
        self.active.sort_unstable();
        for &index in &self.active {
            let name = &tags[index].1;
            let column = self.columns[index]
                .as_ref()
                .ok_or_else(|| invalid("missing active column dictionary"))?;
            let Some((min, max)) = column.bounds() else {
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
        self.tsids.clear();
        self.counts.clear();
        self.mins.clear();
        self.maxs.clear();
        self.decoded_bytes = 0;
        // Avoid retaining the sum of unrelated high-cardinality tables' peaks.
        for index in self.active.drain(..) {
            let slot = &mut self.columns[index];
            let column = slot
                .as_mut()
                .ok_or_else(|| invalid("missing active column dictionary"))?;
            let capacity = column.capacity_bytes();
            if self.retained_bytes + capacity > BLOCK_BYTE_BUDGET {
                *slot = None;
            } else {
                column.clear();
                self.retained_bytes += column.capacity_bytes();
            }
        }
        Ok((block, chunks))
    }
}

#[test]
fn narthex_active_ordinals_are_sorted_and_reset() {
    let mut b = SeriesBlock {
        columns: (0..3720).map(|_| None).collect(),
        ..Default::default()
    };
    let tags: Vec<_> = (0..3720)
        .map(|i| (i, std::sync::Arc::<str>::from(format!("t{i}"))))
        .collect();
    for i in [2, 8, 2] {
        b.column(3719).append(0, "tail");
        b.column(i).append(0, "x");
        b.column(i).append(1, "y");
        assert_eq!(b.active, vec![3719, i]);
        for k in [7, 9] {
            b.push(
                k,
                SeriesStats {
                    count: 1,
                    min: 1,
                    max: 2,
                },
            );
        }
        let (block, _) = b.encode(&tags, &ColumnarSeriesFormat::default()).unwrap();
        assert_eq!(
            block
                .columns
                .iter()
                .filter_map(|c| c.ordinal)
                .collect::<Vec<_>>(),
            vec![i as u32, 3719]
        );
        assert!(b.active.is_empty());
        assert_eq!(
            b.retained_bytes,
            b.columns
                .iter()
                .flatten()
                .map(|c| c.capacity_bytes())
                .sum::<usize>()
        );
    }
}
