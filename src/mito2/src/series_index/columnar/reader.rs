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

//! Lazy range reads with per-stream traversal and dictionary predicate evaluation.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

use common_recordbatch::filter::SimpleFilterEvaluator;
use datatypes::arrow::array::{ArrayRef, StringArray, UInt32Array, UInt64Array};
use datatypes::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datatypes::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datatypes::value::{Value, ValueRef};
use futures::TryStreamExt;
use futures::stream::BoxStream;
use mito_codec::row_converter::{SparseOffsetsCache, SparsePrimaryKeyCodec};
use object_store::ObjectStore;
use snafu::ResultExt;

use crate::cache::columnar::{
    self as metadata_cache, MetadataCache, MetadataIdentity, MetadataPart, ObjectReader, PartArea,
};
use crate::error::{NewRecordBatchSnafu, OpenDalSnafu, RecordBatchSnafu, Result};
use crate::metrics::ColumnarReadMetrics;
use crate::series_index::artifact::ArtifactFormat;
use crate::series_index::columnar::codec::{self, Dictionary};
use crate::series_index::columnar::metadata::{self, Block, Column, Page, PageReference, Trailer};
use crate::series_index::columnar::{
    MANIFEST_LIMIT, Manifest, VERSION, invalid, require, unsupported,
};
use crate::series_index::format::{FormatReader, SeriesReadRequest};
use crate::series_index::identity::{ExactSeriesKey, IdentityEncoding};
use crate::series_index::{MetricSeriesId, ROW_COUNT_COLUMN, TABLE_ID_COLUMN, TSID_COLUMN};
use crate::sst::file::{FileFormat, FileHandle};
use crate::sst::location;

pub(crate) struct ColumnarReader {
    store: ObjectStore,
    manifest: Arc<Manifest>,
    schema: SchemaRef,
    cache: Option<MetadataCache>,
    handle: FileHandle,
}
impl ColumnarReader {
    /// Present newly added labels as absent. Block descriptors still use the on-disk schema.
    pub(crate) fn adapt_tags(
        &mut self,
        metadata: &store_api::metadata::RegionMetadata,
    ) -> Result<()> {
        let mut fields = self.schema.fields().to_vec();
        for column in metadata.primary_key_columns().skip(2) {
            if self
                .schema
                .field_with_name(&column.column_schema.name)
                .is_ok()
            {
                continue;
            }
            require(
                column.column_schema.is_nullable()
                    && column.column_schema.default_constraint().is_none(),
                "missing series tag must be nullable without a default",
            )?;
            fields.push(Arc::new(crate::sst::with_field_id(
                Field::new(&column.column_schema.name, DataType::Utf8, true),
                column.column_id,
            )));
        }
        self.schema = Arc::new(Schema::new(fields));
        crate::series_index::format::validate_series_schema(&self.schema, metadata)
    }

    pub(crate) async fn open_cached(
        store: ObjectStore,
        handle: FileHandle,
        region_dir: &str,
        cache: Option<MetadataCache>,
    ) -> Result<Self> {
        let identity = MetadataIdentity::SeriesManifest(handle.meta_ref().file_id);
        let loader_store = store.clone();
        let loader_handle = handle.clone();
        let loader_cache = cache.clone();
        let region_dir = region_dir.to_owned();
        let descriptor = metadata_cache::load(
            cache.as_ref(),
            identity,
            |(manifest, schema): &(Arc<Manifest>, SchemaRef)| {
                manifest.retained_size()
                    + 8 * std::mem::size_of::<usize>()
                    + std::mem::size_of::<datatypes::arrow::datatypes::Schema>()
                    + schema
                        .fields()
                        .iter()
                        .map(|field| field.size() + std::mem::size_of::<usize>())
                        .sum::<usize>()
            },
            move || async move {
                let reader = Self::open_descriptor(
                    loader_store,
                    loader_handle,
                    &region_dir,
                    loader_cache.as_ref(),
                )
                .await?;
                Ok((reader.manifest, reader.schema))
            },
        )
        .await?;
        Ok(Self {
            store,
            handle,
            manifest: descriptor.0.clone(),
            schema: descriptor.1.clone(),
            cache,
        })
    }

    #[cfg(test)]
    pub(crate) async fn open(
        store: ObjectStore,
        handle: FileHandle,
        region_dir: &str,
    ) -> Result<Self> {
        Self::open_descriptor(store, handle, region_dir, None).await
    }

    async fn open_descriptor(
        store: ObjectStore,
        handle: FileHandle,
        region_dir: &str,
        cache: Option<&MetadataCache>,
    ) -> Result<Self> {
        let file = handle.meta_ref();
        let FileFormat::NarthexSeriesIndex(index) = &file.format else {
            return Err(invalid("expected Narthex series file"));
        };
        let prefix = location::narthex_file_dir(region_dir, file.file_id);
        let path = location::narthex_manifest_path(&prefix);
        let length = index.manifest_size;
        require(
            length <= MANIFEST_LIMIT as u64,
            "series manifest exceeds size limit",
        )?;
        let object = ObjectReader::open(
            cache,
            Some(&handle),
            crate::cache::file_cache::FileType::Series(None),
            &store,
            &path,
            length,
        )
        .await?;
        let bytes = object.read(0..length).await.context(OpenDalSnafu)?;
        // A manifest that the current format cannot read predates exact identity or is
        // corrupt; either way it must never be reused.
        let mut manifest: Manifest = serde_json::from_slice(&bytes).map_err(|error| {
            invalid(format!(
                "series manifest is not readable; rebuild the index: {error}"
            ))
        })?;
        manifest.prefix = prefix;
        if manifest.version != VERSION {
            return Err(unsupported("series manifest version"));
        }
        // Old artifacts can be structurally valid and perfectly ordered, so identity
        // encoding is the only thing that keeps their lost labels out of reads.
        if manifest.identity_encoding != IdentityEncoding::CURRENT_SERIES_INDEX {
            return Err(unsupported(
                "series manifest identity encoding; rebuild the series index",
            ));
        }
        require(
            manifest.format == ArtifactFormat::ColumnarSeries
                && manifest.region_id == file.region_id.as_u64()
                && manifest.generation == file.file_id,
            "series manifest identity mismatch",
        )?;
        require(
            manifest.coverage == super::SeriesCoverage::from_file(file),
            "series manifest coverage mismatch",
        )?;
        let mut names = HashSet::from([
            TABLE_ID_COLUMN.to_owned(),
            TSID_COLUMN.to_owned(),
            ROW_COUNT_COLUMN.to_owned(),
        ]);
        let mut ids = HashSet::new();
        for tag in &manifest.tags {
            require(
                names.insert(tag.name.clone()) && ids.insert(tag.column_id),
                "duplicate series tag name/id",
            )?;
        }
        require(
            manifest.files.len() == index.parts.len(),
            "series part count mismatch",
        )?;
        let mut file_size = length;
        let mut previous = None;
        for (ordinal, part) in manifest.files.iter().enumerate() {
            require(
                ordinal as u64 == u64::from(part.part_id)
                    && part.first <= part.last
                    && part.num_series > 0
                    && part.file_size >= metadata::HEADER_SIZE + metadata::TRAILER_SIZE,
                "invalid series part entry",
            )?;
            if let Some(last) = previous {
                // Coarse bounds may touch when two colliding series straddle a part.
                require(last <= part.first, "unordered series parts")?;
            }
            previous = Some(part.last);
            require(
                index.parts[ordinal].file_size == part.file_size,
                "series part length mismatch",
            )?;
            file_size = file_size
                .checked_add(part.file_size)
                .ok_or_else(|| invalid("series artifact length overflow"))?;
        }
        require(file_size == file.file_size, "series artifact size mismatch")?;
        Ok(Self {
            store,
            schema: manifest.schema(),
            cache: None,
            manifest: Arc::new(manifest),
            handle,
        })
    }
}

impl FormatReader for ColumnarReader {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn read(&self, request: SeriesReadRequest) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let schema = self.schema();
        let mut projection = Vec::new();
        for name in &request.projection {
            projection.push(
                schema
                    .index_of(name)
                    .map_err(|_| invalid(format!("unknown series projection {name}")))?,
            );
        }
        for filter in &request.filters {
            schema
                .index_of(filter.column_name())
                .map_err(|_| invalid(format!("unknown series filter {}", filter.column_name())))?;
        }
        let projected = Arc::new(
            schema
                .project(&projection)
                .map_err(|e| invalid(format!("series projection: {e}")))?,
        );
        let request = Arc::new(request);
        let mut pages = self.leaf_pages(request.clone());
        Ok(Box::pin(async_stream::try_stream! {
            let mut metrics = ColumnarReadMetrics::default();
            while let Some((area, page)) = pages.try_next().await? {
                for block in page.blocks()? {
                    if !matches_range(block.first_id(), block.last_id(), &request)
                        || !matches_statistics(block, &request.filters)
                    {
                        continue;
                    }
                    *metrics.counts.entry("series_blocks_read").or_default() += 1;
                    *metrics.counts.entry("series_rows_examined").or_default() += u64::from(block.rows);
                    if let Some(mut output) = read_block(&area, block, &request, projected.clone(), &mut metrics).await? {
                        loop {
                            let started = Instant::now();
                            let batch = output.next_batch()?;
                            metrics.add_elapsed("columnar_series_materialize", started.elapsed());
                            let Some(batch) = batch else { break; };
                            *metrics.counts.entry("series_rows_output").or_default() += batch.num_rows() as u64;
                            yield batch;
                        }
                    }
                }
            }
        }))
    }
}

impl ColumnarReader {
    /// Stream every exact sparse key and its stored row count in file order.
    pub(crate) fn read_full_keys(&self) -> BoxStream<'static, Result<(ExactSeriesKey, u64)>> {
        let mut pages = self.leaf_pages(Default::default());
        let manifest = self.manifest.clone();
        Box::pin(async_stream::try_stream! {
            let tag_ids: HashMap<_, _> = manifest.tags.iter()
                .map(|tag| (tag.name.as_str(), tag.column_id))
                .collect();
            let mut metrics = ColumnarReadMetrics::default();
            let codec = SparsePrimaryKeyCodec::schemaless();
            let mut offsets = SparseOffsetsCache::new();
            let mut encoded = Vec::new();
            while let Some((area, page)) = pages.try_next().await? {
                for block in page.blocks()? {
                    let tsids = read_integers(&area, block, TSID_COLUMN, &mut metrics).await?;
                    let counts = read_integers(&area, block, ROW_COUNT_COLUMN, &mut metrics).await?;
                    // Block metadata lists only physically present tag chunks.
                    let mut tags = Vec::new();
                    for column in &block.columns {
                        if let Some(&id) = tag_ids.get(column.name.as_str()) {
                            let decoded = load_column_chunk(&area, column, block, &mut metrics).await?;
                            let Decoded::Strings(dictionary) = decoded else {
                                Err(invalid("expected a series tag dictionary"))?
                            };
                            tags.push((column.name.as_str(), id, dictionary));
                        }
                    }
                    tags.sort_unstable_by_key(|(name, _, _)| *name);
                    for (row, (tsid, count)) in tsids.into_iter().zip(counts).enumerate() {
                        encoded.clear();
                        codec.encode_internal(block.table_id, tsid, &mut encoded)
                            .map_err(|error| invalid(error.to_string()))?;
                        let labels = tags.iter().filter_map(|(_, id, dict)| {
                            let value = dict.values[dict.codes[row] as usize].as_deref()?;
                            Some((*id, ValueRef::String(value)))
                        });
                        codec.encode_to_vec(labels, &mut encoded)
                            .map_err(|error| invalid(error.to_string()))?;
                        yield (ExactSeriesKey::from_sparse_key(&encoded, &mut offsets)?, count);
                    }
                }
            }
        })
    }

    /// Traverse pinned, validated metadata pages in SST order for both readers.
    fn leaf_pages(
        &self,
        request: Arc<SeriesReadRequest>,
    ) -> BoxStream<'static, Result<(PartArea, Arc<Page>)>> {
        let cache = self.cache.clone();
        let manifest = self.manifest.clone();
        let store = self.store.clone();
        let handle = self.handle.clone();
        let names: Arc<[String]> = [TSID_COLUMN, ROW_COUNT_COLUMN]
            .into_iter()
            .map(str::to_owned)
            .chain(manifest.tags.iter().map(|tag| tag.name.clone()))
            .collect();
        Box::pin(async_stream::try_stream! {
            let mut metrics = ColumnarReadMetrics::default();
            // Resolve this handle's location even when the descriptor was cached from another store.
            for part in &manifest.files {
                if !matches_range(part.first, part.last, &request) { continue; }
                *metrics.counts.entry("series_parts").or_default() += 1;
                let timer = metrics.timer("columnar_series_metadata_wall");
                let path = manifest.part_path(part.part_id);
                let size = part.file_size;
                let object = MetadataPart { samples_location: None, generation: manifest.generation, part_id: part.part_id };
                let reader = ObjectReader::open(cache.as_ref(), Some(&handle), crate::cache::file_cache::FileType::Series(Some(part.part_id)), &store, &path, size).await?;
                let framing_reader = reader.clone();
                let expected = (part.first, part.last);
                let trailer = metadata_cache::load(cache.as_ref(), MetadataIdentity::SeriesTrailer(object.clone()), |_| std::mem::size_of::<Trailer>(), move || async move {
                    let framing = framing_reader.fetch(vec![0..metadata::HEADER_SIZE, size-metadata::TRAILER_SIZE..size]).await.context(OpenDalSnafu)?;
                    require(
                        framing.len() == 2
                            && framing[0].len() as u64 == metadata::HEADER_SIZE
                            && framing[1].len() as u64 == metadata::TRAILER_SIZE,
                        "series framing length mismatch",
                    )?;
                    metadata::validate_header(&framing[0])?;
                    let trailer = Trailer::decode(&framing[1], size)?;
                    require((trailer.root.first, trailer.root.last) == expected, "series part/root bounds mismatch")?;
                    Ok(trailer)
                }).await?;
                let area = PartArea::new(reader.clone(), cache.clone(), object.clone(), metadata::HEADER_SIZE..trailer.payload_end);
                let root = load_metadata_page(cache.as_ref(), &reader, object.clone(), &trailer.root, trailer.depth, trailer.payload_end, &names).await?;
                drop(timer);
                let (mut active, children) = match root.as_ref() {
                    Page::Leaf(_) => (Some(root.clone()), Vec::new()),
                    Page::Internal(children) => (None, children.clone()),
                };
                let mut child_iter = children.into_iter();
                let mut observed_rows = 0u64;
                let mut previous_payload_end = metadata::HEADER_SIZE;
                loop {
                    let page = if let Some(page) = active.take() { page } else {
                        let Some(child) = child_iter.next() else { break; };
                        if !matches_range(child.first, child.last, &request) { continue; }
                        let timer = metrics.timer("columnar_series_metadata_wall");
                        let page = load_metadata_page(cache.as_ref(), &reader, object.clone(), &child, 1, trailer.payload_end, &names).await?;
                        drop(timer);
                        page
                    };
                    for block in page.blocks()? {
                        *metrics.counts.entry("series_blocks_considered").or_default() += 1;
                        observed_rows = observed_rows.checked_add(u64::from(block.rows)).ok_or_else(|| invalid("series part row count overflow"))?;
                        for column in &block.columns {
                            column.payload.validate(previous_payload_end, trailer.payload_end, false)?;
                            previous_payload_end = column.payload.end()?;
                        }
                    }
                    yield (area.clone(), page);
                }
                if request.ids.is_none() && request.table_id.is_none() {
                    require(observed_rows == part.num_series, "series part row count mismatch")?;
                }
            }
        })
    }
}

fn matches_range(first: MetricSeriesId, last: MetricSeriesId, request: &SeriesReadRequest) -> bool {
    let (mut first, mut last) = (first, last);
    if let Some(table) = request.table_id {
        first = first.max(MetricSeriesId {
            table_id: table,
            tsid: 0,
        });
        last = last.min(MetricSeriesId {
            table_id: table,
            tsid: u64::MAX,
        });
        if first > last {
            return false;
        }
    }
    request
        .ids
        .as_ref()
        .is_none_or(|ids| ids.range(first..=last).next().is_some())
}

fn matches_statistics(block: &Block, filters: &[SimpleFilterEvaluator]) -> bool {
    for filter in filters {
        if !filter.is_eq() {
            continue;
        }
        if let Some(Value::String(value)) = filter.literal_value()
            && let Some((min, max)) = block
                .columns
                .iter()
                .find(|c| c.name == filter.column_name())
                .and_then(|c| c.bounds.as_ref())
            && (value.as_utf8() < min.as_str() || value.as_utf8() > max.as_str())
        {
            return false;
        }
    }
    true
}

/// Reuses validated immutable metadata; traversal remains local to each stream.
async fn load_metadata_page(
    cache: Option<&MetadataCache>,
    reader: &ObjectReader,
    part: MetadataPart,
    reference: &PageReference,
    depth: u32,
    payload_end: u64,
    names: &Arc<[String]>,
) -> Result<Arc<Page>> {
    let reader = reader.clone();
    let reference = *reference;
    let names = names.clone();
    metadata_cache::load(
        cache,
        MetadataIdentity::SeriesPage {
            part,
            reference,
            depth,
        },
        Page::retained_size,
        move || async move {
            if reference.payload.encoding != 1 {
                return Err(unsupported(format!(
                    "series metadata encoding {}",
                    reference.payload.encoding
                )));
            }
            let bytes = reader
                .read(reference.payload.offset..reference.payload.end()?)
                .await
                .context(OpenDalSnafu)?;
            let decoded = reference.payload.unpack(&bytes)?;
            Page::decode(&decoded, &reference, depth, payload_end, &names)
        },
    )
    .await
}

#[derive(Debug)]
pub(crate) enum Decoded {
    Integers(Vec<u64>),
    Strings(Dictionary),
    Table(u32, usize),
    Null(usize),
}
impl Decoded {
    fn retained_size(&self) -> usize {
        let data = match self {
            Self::Integers(values) => values.capacity() * size_of::<u64>(),
            Self::Strings(dictionary) => {
                dictionary.codes.capacity() * size_of::<u32>()
                    + dictionary.values.capacity() * size_of::<Option<String>>()
                    + dictionary
                        .values
                        .iter()
                        .flatten()
                        .map(String::capacity)
                        .sum::<usize>()
            }
            Self::Table(..) | Self::Null(_) => 0,
        };
        size_of::<Self>() + data
    }

    fn value_bytes(&self, index: usize) -> usize {
        match self {
            Self::Integers(_) => 8,
            Self::Table(_, _) => 4,
            Self::Null(_) => 5,
            Self::Strings(dict) => {
                dict.values[dict.codes[index] as usize]
                    .as_ref()
                    .map_or(0, String::len)
                    + 5
            }
        }
    }

    fn array(&self, selected: &[usize]) -> ArrayRef {
        match self {
            Self::Integers(values) => Arc::new(UInt64Array::from_iter_values(
                selected.iter().map(|&i| values[i]),
            )),
            Self::Strings(dict) => Arc::new(StringArray::from_iter(
                selected
                    .iter()
                    .map(|&i| dict.values[dict.codes[i] as usize].as_deref()),
            )),
            Self::Table(value, _) => Arc::new(UInt32Array::from(vec![*value; selected.len()])),
            Self::Null(_) => Arc::new(StringArray::from(vec![None::<&str>; selected.len()])),
        }
    }
    fn filter(&self, filter: &SimpleFilterEvaluator, selected: &mut Vec<usize>) -> Result<()> {
        if let Self::Strings(dict) = self {
            let values: ArrayRef = Arc::new(StringArray::from_iter(
                dict.values.iter().map(|v| v.as_deref()),
            ));
            let mask = filter.evaluate_array(&values).context(RecordBatchSnafu)?;
            selected.retain(|&i| mask.value(dict.codes[i] as usize));
        } else {
            let length = match self {
                Self::Integers(v) => v.len(),
                Self::Null(n) | Self::Table(_, n) => *n,
                Self::Strings(_) => 0,
            };
            let values = self.array(&(0..length).collect::<Vec<_>>());
            let mask = filter.evaluate_array(&values).context(RecordBatchSnafu)?;
            selected.retain(|&i| mask.value(i));
        }
        Ok(())
    }
}

async fn load_column_chunk(
    area: &PartArea,
    column: &Column,
    block: &Block,
    metrics: &mut ColumnarReadMetrics,
) -> Result<Decoded> {
    decode_column_chunk(
        area,
        column,
        block.rows as usize,
        block.first,
        block.last,
        metrics,
    )
    .await
}

async fn decode_column_chunk(
    area: &PartArea,
    column: &Column,
    rows: usize,
    first: u64,
    last: u64,
    metrics: &mut ColumnarReadMetrics,
) -> Result<Decoded> {
    let timer = metrics.timer("columnar_series_fetch_wall");
    let range = column.payload.offset..column.payload.end()?;
    let (bytes, reads, fetched) = if let Some((mut bytes, stats)) = area
        .cached_ranges(std::slice::from_ref(&range), None)
        .await?
    {
        (
            bytes.pop().unwrap(),
            u64::from(stats.loaded_bytes > 0),
            stats.loaded_bytes,
        )
    } else {
        let bytes = area.reader.read(range).await.context(OpenDalSnafu)?;
        let fetched = bytes.len() as u64;
        (bytes, 1, fetched)
    };
    drop(timer);
    *metrics.counts.entry("series_column_reads").or_default() += reads;
    *metrics.bytes.entry("series_payload_fetched").or_default() += fetched;
    let timer = metrics.timer("columnar_series_decode");
    let decoded = decode_column_bytes(column, rows, first, last, &bytes);
    drop(timer);
    decoded
}

fn decode_column_bytes(
    column: &Column,
    rows: usize,
    first: u64,
    last: u64,
    bytes: &[u8],
) -> Result<Decoded> {
    let integer = column.name == TSID_COLUMN || column.name == ROW_COUNT_COLUMN;
    let expected = if integer {
        codec::INTEGER
    } else {
        codec::DICTIONARY
    };
    if column.payload.encoding != expected {
        return Err(unsupported(format!(
            "series column encoding {} for {}",
            column.payload.encoding, column.name
        )));
    }
    let bytes = column.payload.unpack(bytes)?;
    if integer {
        let values = codec::decode_integers(&bytes, rows)?;
        if column.name == TSID_COLUMN {
            // Rows are ordered by exact key, so their coarse TSIDs are non-decreasing:
            // a distinct series may repeat its partner's TSID.
            require(
                values.first() == Some(&first)
                    && values.last() == Some(&last)
                    && values.windows(2).all(|v| v[0] <= v[1]),
                "invalid series TSID ordering/bounds",
            )?;
        } else {
            require(values.iter().all(|&v| v > 0), "zero series row count")?;
        }
        Ok(Decoded::Integers(values))
    } else {
        let dictionary = codec::decode_dictionary(&bytes, rows)?;
        require(
            dictionary.codes.iter().filter(|&&code| code == 0).count()
                == column.null_count as usize,
            "series dictionary null count mismatch",
        )?;
        let min = dictionary
            .codes
            .iter()
            .filter_map(|&code| dictionary.values[code as usize].as_ref())
            .min();
        let max = dictionary
            .codes
            .iter()
            .filter_map(|&code| dictionary.values[code as usize].as_ref())
            .max();
        require(
            column.bounds.as_ref().map(|(a, b)| (a, b)) == min.zip(max),
            "series dictionary bounds mismatch",
        )?;
        Ok(Decoded::Strings(dictionary))
    }
}

async fn read_integers(
    area: &PartArea,
    block: &Block,
    name: &str,
    metrics: &mut ColumnarReadMetrics,
) -> Result<Vec<u64>> {
    match get_column(area, block, name, metrics).await? {
        Decoded::Integers(values) => Ok(values),
        _ => Err(invalid(format!("missing integer column {name}"))),
    }
}

async fn get_column(
    area: &PartArea,
    block: &Block,
    name: &str,
    metrics: &mut ColumnarReadMetrics,
) -> Result<Decoded> {
    if name == TABLE_ID_COLUMN {
        return Ok(Decoded::Table(block.table_id, block.rows as usize));
    }
    match block.columns.iter().find(|c| c.name == name) {
        Some(column) => load_column_chunk(area, column, block, metrics).await,
        None => Ok(Decoded::Null(block.rows as usize)),
    }
}

pub(crate) type DecodedProjection = HashMap<String, Arc<Decoded>>;

async fn get_query_column(
    area: &PartArea,
    block: &Block,
    name: &str,
    metrics: &mut ColumnarReadMetrics,
) -> Result<Arc<Decoded>> {
    if let Some(column) = block.columns.iter().find(|column| column.name == name)
        && let Some((cache, key)) = area.series_column(column.payload.offset)
    {
        let area = area.clone();
        let column = column.clone();
        let (rows, first, last) = (block.rows as usize, block.first, block.last);
        return metadata_cache::load(
            Some(cache),
            key,
            Decoded::retained_size,
            move || async move {
                let mut metrics = ColumnarReadMetrics::default();
                decode_column_chunk(&area, &column, rows, first, last, &mut metrics).await
            },
        )
        .await;
    }
    get_column(area, block, name, metrics).await.map(Arc::new)
}

const SERIES_PROJECTION_CHUNKS: usize = 64;
const SERIES_PROJECTION_BYTES: u64 = 512 * 1024;

/// Fetches the projected chunks of one selected block together. Filter columns are
/// still evaluated before this I/O, so a nonmatching block reads no projected tags.
async fn prefetch_projection(
    area: &PartArea,
    block: &Block,
    projection: &[String],
    decoded: &mut HashMap<String, Arc<Decoded>>,
    metrics: &mut ColumnarReadMetrics,
) -> Result<()> {
    let mut columns = Vec::new();
    let mut ranges = Vec::new();
    let mut bytes = 0_u64;
    for column in &block.columns {
        if decoded.contains_key(&column.name)
            || !projection.contains(&column.name)
            || column.name == TABLE_ID_COLUMN
        {
            continue;
        }
        let range = column.payload.offset..column.payload.end()?;
        bytes += range.end - range.start;
        if bytes > SERIES_PROJECTION_BYTES || columns.len() == SERIES_PROJECTION_CHUNKS {
            break;
        }
        columns.push(column);
        ranges.push(range);
    }
    if columns.len() <= 1 {
        return Ok(());
    }
    let timer = metrics.timer("columnar_series_fetch_wall");
    let (payloads, read_count, fetched) = match area.cached_ranges(&ranges, None).await? {
        Some((payloads, stats)) => (
            payloads,
            u64::from(stats.loaded_bytes > 0),
            stats.loaded_bytes,
        ),
        None => {
            let payloads = area.reader.fetch(ranges).await.context(OpenDalSnafu)?;
            let fetched = payloads.iter().map(|bytes| bytes.len() as u64).sum();
            (payloads, 1, fetched)
        }
    };
    drop(timer);
    require(
        payloads.len() == columns.len(),
        "series projection range count mismatch",
    )?;
    *metrics.counts.entry("series_column_reads").or_default() += read_count;
    *metrics.bytes.entry("series_payload_fetched").or_default() += fetched;
    *metrics
        .counts
        .entry("series_projection_columns")
        .or_default() += columns.len() as u64;
    let timer = metrics.timer("columnar_series_decode");
    for (column, payload) in columns.into_iter().zip(payloads) {
        let decoded_column = decode_column_bytes(
            column,
            block.rows as usize,
            block.first,
            block.last,
            &payload,
        )?;
        decoded.insert(column.name.clone(), Arc::new(decoded_column));
    }
    drop(timer);
    Ok(())
}

/// A complete projection is reusable across predicates because it contains the
/// original immutable dictionaries and codes, before row selection.
async fn cached_block_projection(
    area: &PartArea,
    block: &Block,
    projection: &[String],
    decoded: &mut HashMap<String, Arc<Decoded>>,
) -> Result<bool> {
    // Discovery projects the TSID and all tags, leaving row counts to their
    // own cache entry. This fixed set is independent of the caller's filters.
    let columns = || {
        block
            .columns
            .iter()
            .filter(|column| column.name != ROW_COUNT_COLUMN && column.name != TABLE_ID_COLUMN)
    };
    let Some(first) = columns().next() else {
        return Ok(false);
    };
    let count = columns().count();
    if !(2..=SERIES_PROJECTION_CHUNKS).contains(&count)
        || columns().map(|c| u64::from(c.payload.stored)).sum::<u64>() > SERIES_PROJECTION_BYTES
        || columns().map(|c| u64::from(c.payload.decoded)).sum::<u64>() > 4 * 1024 * 1024
        || !columns().all(|column| projection.contains(&column.name))
    {
        return Ok(false);
    }
    let Some((cache, identity)) = area.series_block(first.payload.offset) else {
        return Ok(false);
    };
    let seed: DecodedProjection = columns()
        .filter_map(|column| {
            decoded
                .get(&column.name)
                .map(|value| (column.name.clone(), value.clone()))
        })
        .collect();
    let area = area.clone();
    let mut block = block.clone();
    block
        .columns
        .retain(|column| column.name != ROW_COUNT_COLUMN && column.name != TABLE_ID_COLUMN);
    let loaded = metadata_cache::load(
        Some(cache),
        identity,
        |columns: &DecodedProjection| {
            let entries = columns.capacity() * size_of::<(String, Arc<Decoded>)>();
            entries
                + columns
                    .iter()
                    .map(|(name, column)| {
                        name.capacity() + column.retained_size() + 2 * size_of::<usize>()
                    })
                    .sum::<usize>()
        },
        move || async move {
            let projection = block
                .columns
                .iter()
                .map(|column| column.name.clone())
                .collect::<Vec<_>>();
            let mut decoded = seed;
            let mut metrics = ColumnarReadMetrics::default();
            prefetch_projection(&area, &block, &projection, &mut decoded, &mut metrics).await?;
            for column in &block.columns {
                if !decoded.contains_key(&column.name) {
                    let value = load_column_chunk(&area, column, &block, &mut metrics).await?;
                    decoded.insert(column.name.clone(), Arc::new(value));
                }
            }
            Ok(decoded)
        },
    )
    .await?;
    decoded.extend(
        loaded
            .iter()
            .map(|(name, values)| (name.clone(), values.clone())),
    );
    Ok(true)
}

async fn read_block(
    area: &PartArea,
    block: &Block,
    request: &SeriesReadRequest,
    schema: SchemaRef,
    metrics: &mut ColumnarReadMetrics,
) -> Result<Option<ProjectedBlock>> {
    let mut decoded = HashMap::new();
    let mut selected: Vec<_> = (0..block.rows as usize).collect();
    if let Some(ids) = &request.ids {
        let column = get_query_column(area, block, TSID_COLUMN, metrics).await?;
        if let Decoded::Integers(values) = column.as_ref() {
            selected.retain(|&i| {
                ids.contains(&MetricSeriesId {
                    table_id: block.table_id,
                    tsid: values[i],
                })
            });
        }
        decoded.insert(TSID_COLUMN.to_owned(), column);
    }
    // A complete block mask can be reused without hashing an arbitrary ID selection.
    let prefilter = if request.ids.is_none()
        && !request.filters.is_empty()
        && request.filters.len() == request.filter_exprs.len()
    {
        block
            .columns
            .first()
            .and_then(|column| area.prefilter(column.payload.offset, &request.filter_exprs))
    } else {
        None
    };
    if let Some(mask) = prefilter
        .as_ref()
        .and_then(|(cache, key)| cache.get_prefilter_result(key))
    {
        selected.retain(|&row| mask.value(row));
    } else {
        for filter in &request.filters {
            if selected.is_empty() {
                break;
            }
            let name = filter.column_name();
            if !decoded.contains_key(name) {
                *metrics.counts.entry("series_filter_columns").or_default() += 1;
                decoded.insert(
                    name.to_owned(),
                    get_query_column(area, block, name, metrics).await?,
                );
            }
            let started = Instant::now();
            decoded
                .get(name)
                .ok_or_else(|| invalid("missing decoded filter column"))?
                .filter(filter, &mut selected)?;
            metrics.add_elapsed("columnar_series_filter", started.elapsed());
        }
        if let Some((cache, key)) = prefilter {
            let mut mask = datatypes::arrow::array::BooleanBufferBuilder::new(block.rows as usize);
            mask.append_n(block.rows as usize, false);
            for &row in &selected {
                mask.set_bit(row, true);
            }
            cache.put_prefilter_result(key, Arc::new(mask.finish()));
        }
    }
    if selected.is_empty() {
        return Ok(None);
    }
    let used = cached_block_projection(area, block, &request.projection, &mut decoded).await?;
    *metrics.counts.entry("series_block_projection").or_default() += u64::from(used);
    let mut columns = Vec::with_capacity(request.projection.len());
    for name in &request.projection {
        if !decoded.contains_key(name) {
            *metrics
                .counts
                .entry("series_projection_columns")
                .or_default() += 1;
            decoded.insert(
                name.clone(),
                get_query_column(area, block, name, metrics).await?,
            );
        }
        columns.push(
            decoded
                .get(name)
                .ok_or_else(|| invalid("missing decoded output column"))?
                .clone(),
        );
    }
    Ok(Some(ProjectedBlock {
        columns,
        selected,
        schema,
        position: 0,
    }))
}

/// Dictionary expansion can be much larger than the stored chunk. Bound each
/// materialized batch, allowing one oversized row, without expanding the block.
struct ProjectedBlock {
    columns: Vec<Arc<Decoded>>,
    selected: Vec<usize>,
    schema: SchemaRef,
    position: usize,
}
impl ProjectedBlock {
    fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        const TARGET_BYTES: usize = 8 * 1024 * 1024;
        if self.position == self.selected.len() {
            return Ok(None);
        }
        let start = self.position;
        let mut bytes = 0usize;
        while self.position < self.selected.len() {
            let index = self.selected[self.position];
            let row_bytes = self.columns.iter().fold(0usize, |sum, column| {
                sum.saturating_add(column.value_bytes(index))
            });
            if self.position > start && bytes.saturating_add(row_bytes) > TARGET_BYTES {
                break;
            }
            bytes = bytes.saturating_add(row_bytes);
            self.position += 1;
        }
        let selected = &self.selected[start..self.position];
        let arrays = self
            .columns
            .iter()
            .map(|column| column.array(selected))
            .collect();
        Ok(Some(
            RecordBatch::try_new_with_options(
                self.schema.clone(),
                arrays,
                &RecordBatchOptions::new().with_row_count(Some(selected.len())),
            )
            .context(NewRecordBatchSnafu)?,
        ))
    }
}
