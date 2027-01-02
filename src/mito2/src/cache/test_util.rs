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

//! Utilities for testing cache.

#[cfg(feature = "enterprise")]
use std::collections::HashMap;
#[cfg(feature = "enterprise")]
use std::ops::Range;
use std::sync::Arc;
#[cfg(feature = "enterprise")]
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
#[cfg(feature = "enterprise")]
use tokio_util::sync::CancellationToken;

use bytes::Bytes;
use datatypes::arrow::array::{ArrayRef, Int64Array};
use datatypes::arrow::record_batch::RecordBatch;
#[cfg(feature = "enterprise")]
use futures::StreamExt;
use object_store::ObjectStore;
use object_store::layers::mock;
use object_store::services::Fs;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::file::metadata::{KeyValue, ParquetMetaData};
use parquet::file::properties::WriterProperties;
use parquet::file::statistics::Statistics;
use store_api::metadata::RegionMetadataRef;

use crate::cache::columnar::{DecodedValue, MetadataIdentity};
#[cfg(feature = "enterprise")]
use crate::cache::remote_cache::{
    BoxBytesStream, BoxWriteFrameStream, CacheObject, CacheSlice, ObjectKind, RemoteCache,
    RemoteObjectInfo, WriteFrame,
};
use crate::cache::{CacheManager, DecodedMeta, SstDecodedMetaKey};
use crate::sst::file::RegionFileId;
use crate::sst::parquet::PARQUET_METADATA_KEY;
use crate::test_util::sst_util::sst_region_metadata;

/// Holds storage reads until every concurrent caller has been polled.
pub(crate) struct GatedStorageReader {
    pub(crate) inner: mock::oio::Reader,
    pub(crate) gate: Arc<tokio::sync::Semaphore>,
    pub(crate) reads: Arc<AtomicUsize>,
}

impl mock::oio::Read for GatedStorageReader {
    async fn open(
        &self,
        range: mock::BytesRange,
    ) -> object_store::Result<(mock::RpRead, Box<dyn mock::oio::ReadStreamDyn>)> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        self.gate.acquire().await.unwrap().forget();
        self.inner.open(range).await
    }

    async fn read(
        &self,
        range: mock::BytesRange,
    ) -> object_store::Result<(mock::RpRead, object_store::Buffer)> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        self.gate.acquire().await.unwrap().forget();
        self.inner.read(range).await
    }
}

/// Returns a parquet meta data.
pub(crate) fn parquet_meta() -> Arc<ParquetMetaData> {
    let file_data = parquet_file_data();
    let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(file_data)).unwrap();
    builder.metadata().clone()
}

/// Returns parquet metadata for an SST parquet file and its decoded region metadata.
pub(crate) fn sst_parquet_meta() -> (Arc<ParquetMetaData>, RegionMetadataRef) {
    let region_metadata = Arc::new(sst_region_metadata());
    let file_data = parquet_file_data_with_region_metadata(&region_metadata);
    let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(file_data)).unwrap();
    (builder.metadata().clone(), region_metadata)
}

/// Returns parquet metadata for an SST parquet file with custom region metadata.
pub(crate) fn sst_parquet_meta_with_region_metadata(
    region_metadata: RegionMetadataRef,
) -> Arc<ParquetMetaData> {
    let file_data = parquet_file_data_with_region_metadata(&region_metadata);
    let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(file_data)).unwrap();
    builder.metadata().clone()
}

/// Write a test parquet file to a buffer
fn parquet_file_data() -> Vec<u8> {
    parquet_file_data_inner(None)
}

pub(crate) fn parquet_file_data_with_region_metadata(
    region_metadata: &RegionMetadataRef,
) -> Vec<u8> {
    let json = region_metadata.to_json().unwrap();
    let key_value = KeyValue::new(PARQUET_METADATA_KEY.to_string(), json);
    parquet_file_data_inner(Some(vec![key_value]))
}

fn parquet_file_data_inner(key_value_metadata: Option<Vec<KeyValue>>) -> Vec<u8> {
    let col = Arc::new(Int64Array::from_iter_values([1, 2, 3])) as ArrayRef;
    let to_write = RecordBatch::try_from_iter([("col", col)]).unwrap();

    let mut buffer = Vec::new();
    let props = WriterProperties::builder()
        .set_key_value_metadata(key_value_metadata)
        .build();
    let mut writer = ArrowWriter::try_new(&mut buffer, to_write.schema(), Some(props)).unwrap();
    writer.write(&to_write).unwrap();
    writer.close().unwrap();

    buffer
}

pub(crate) fn new_fs_store(path: &str) -> ObjectStore {
    let builder = Fs::default();
    ObjectStore::new(builder.root(path)).unwrap()
}

pub(crate) fn assert_parquet_metadata_equal(x: Arc<ParquetMetaData>, y: Arc<ParquetMetaData>) {
    // Normalize the statistics in parquet metadata because the flag "min_max_backwards_compatible"
    // is not persisted across parquet metadata writer and reader.
    fn normalize_statistics(metadata: ParquetMetaData) -> ParquetMetaData {
        let unset_min_max_backwards_compatible_flag = |stats: Statistics| -> Statistics {
            match stats {
                Statistics::Boolean(stats) => {
                    Statistics::Boolean(stats.with_backwards_compatible_min_max(false))
                }
                Statistics::Int32(stats) => {
                    Statistics::Int32(stats.with_backwards_compatible_min_max(false))
                }
                Statistics::Int64(stats) => {
                    Statistics::Int64(stats.with_backwards_compatible_min_max(false))
                }
                Statistics::Int96(stats) => {
                    Statistics::Int96(stats.with_backwards_compatible_min_max(false))
                }
                Statistics::Float(stats) => {
                    Statistics::Float(stats.with_backwards_compatible_min_max(false))
                }
                Statistics::Double(stats) => {
                    Statistics::Double(stats.with_backwards_compatible_min_max(false))
                }
                Statistics::ByteArray(stats) => {
                    Statistics::ByteArray(stats.with_backwards_compatible_min_max(false))
                }
                Statistics::FixedLenByteArray(stats) => {
                    Statistics::FixedLenByteArray(stats.with_backwards_compatible_min_max(false))
                }
            }
        };

        let mut metadata_builder = metadata.into_builder();
        for rg in metadata_builder.take_row_groups() {
            let mut rg_builder = rg.into_builder();
            for col in rg_builder.take_columns() {
                let stats = col
                    .statistics()
                    .cloned()
                    .map(unset_min_max_backwards_compatible_flag);
                let mut col_builder = col
                    .into_builder()
                    .clear_statistics()
                    .clear_page_encoding_stats();
                if let Some(stats) = stats {
                    col_builder = col_builder.set_statistics(stats);
                }
                rg_builder = rg_builder.add_column_metadata(col_builder.build().unwrap());
            }
            metadata_builder = metadata_builder.add_row_group(rg_builder.build().unwrap());
        }
        metadata_builder.build()
    }

    let x = normalize_statistics(Arc::unwrap_or_clone(x));
    let y = normalize_statistics(Arc::unwrap_or_clone(y));
    assert_eq!(x, y);
}

/// A file-only range key shared by cache and SST-lifecycle regression tests.
pub(crate) fn range_cache_key(
    files: &[store_api::storage::FileId],
) -> crate::read::range_cache::RangeScanCacheKey {
    use crate::read::range_cache::{RangeScanCacheKey, ScanRequestFingerprintBuilder};
    use crate::read::read_columns::ReadColumns;

    RangeScanCacheKey {
        region_id: store_api::storage::RegionId::new(1, 1),
        row_groups: files.iter().map(|file| (*file, 0)).collect(),
        scan: ScanRequestFingerprintBuilder {
            read_columns: ReadColumns::new(std::iter::empty()),
            read_column_types: vec![],
            filters: vec![],
            time_filters: vec![],
            series_row_selector: None,
            append_mode: false,
            filter_deleted: true,
            merge_mode: crate::region::options::MergeMode::LastRow,
            sequence_range: None,
            partition_expr_version: 0,
        }
        .build(),
    }
}

/// A remote cache that keeps objects in memory and records write streams.
#[cfg(feature = "enterprise")]
pub(crate) struct InMemoryRemoteCache {
    objects: Mutex<HashMap<(Option<String>, String), Bytes>>,
    /// Frames of every write stream, in arrival order.
    streams: Mutex<Vec<Vec<WriteFrame>>>,
    /// Only slices inside this range can hit. `None` simulates an unavailable cache.
    readable: Mutex<Option<Range<u64>>>,
    /// Identity of every object a read asked about.
    queries: Mutex<Vec<RemoteObjectInfo>>,
    /// Every batch read, with the slices and their purposes.
    reads: Mutex<Vec<RemoteRead>>,
    /// Slices the cache answered with bytes.
    hits: AtomicUsize,
    /// When set, the next write stream waits for it before taking any frame.
    hold: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    /// Write streams that have not returned yet.
    inflight: Arc<AtomicUsize>,
    /// Write streams the writer opened, counted before any task was spawned.
    opened_streams: AtomicUsize,
    /// Opened write streams whose forwarding task has ended.
    settled_streams: AtomicUsize,
    /// Engine-side terminal bypass outcomes recorded against this cache instance.
    bypass_outcomes: Mutex<Vec<(&'static str, &'static str)>>,
    /// Cancellation a test requests as soon as the next write stream opens.
    cancel_on_open: Mutex<Option<CancellationToken>>,
}

/// One batch read the cache was asked to answer.
#[cfg(feature = "enterprise")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RemoteRead {
    pub(crate) object: RemoteObjectInfo,
    pub(crate) slices: Vec<CacheSlice>,
}

#[cfg(feature = "enterprise")]
impl Default for InMemoryRemoteCache {
    fn default() -> Self {
        Self {
            objects: Mutex::new(HashMap::new()),
            streams: Mutex::new(Vec::new()),
            readable: Mutex::new(Some(0..u64::MAX)),
            queries: Mutex::new(Vec::new()),
            reads: Mutex::new(Vec::new()),
            hits: AtomicUsize::new(0),
            hold: Mutex::new(None),
            inflight: Arc::new(AtomicUsize::new(0)),
            opened_streams: AtomicUsize::new(0),
            settled_streams: AtomicUsize::new(0),
            bypass_outcomes: Mutex::new(Vec::new()),
            cancel_on_open: Mutex::new(None),
        }
    }
}

#[cfg(feature = "enterprise")]
impl InMemoryRemoteCache {
    /// Simulates a cache that holds only part of an object.
    pub(crate) fn limit_reads_to(&self, range: Range<u64>) {
        *self.readable.lock().unwrap() = Some(range);
    }

    /// Disables reads to exercise the object-store fallback.
    pub(crate) fn stop_answering(&self) {
        *self.readable.lock().unwrap() = None;
    }

    /// Inserts an object as if a previous writer had published it.
    pub(crate) fn insert(&self, obj: &RemoteObjectInfo, bytes: Bytes) {
        self.objects
            .lock()
            .unwrap()
            .insert((obj.storage_name.clone(), obj.path.clone()), bytes);
    }

    /// Returns the published bytes of an object.
    pub(crate) fn object(&self, obj: &RemoteObjectInfo) -> Option<Bytes> {
        self.objects
            .lock()
            .unwrap()
            .get(&(obj.storage_name.clone(), obj.path.clone()))
            .cloned()
    }

    /// Returns the frames of every opened write stream.
    pub(crate) fn streams(&self) -> Vec<Vec<WriteFrame>> {
        self.streams.lock().unwrap().clone()
    }

    /// Drops the recorded frames, releasing the bytes they still hold.
    pub(crate) fn clear_streams(&self) {
        self.streams.lock().unwrap().clear();
    }

    /// Holds the next write stream until the returned sender fires.
    ///
    /// A held stream takes no frame, so a test can fill the writer's queue
    /// without depending on task scheduling.
    pub(crate) fn hold_puts(&self) -> tokio::sync::oneshot::Sender<()> {
        let (sender, receiver) = tokio::sync::oneshot::channel();
        *self.hold.lock().unwrap() = Some(receiver);
        sender
    }

    /// Requests `cancellation` when the next write stream opens, before it can take a frame.
    ///
    /// A stream is counted as opened on the writer's thread, so a test can stop an upload
    /// deterministically after its stream exists and before it queues a `Finish`.
    pub(crate) fn cancel_when_a_stream_opens(&self, cancellation: CancellationToken) {
        *self.cancel_on_open.lock().unwrap() = Some(cancellation);
    }

    /// Returns every published object with its path.
    pub(crate) fn published(&self) -> Vec<(String, Bytes)> {
        self.objects
            .lock()
            .unwrap()
            .iter()
            .map(|((_, path), bytes)| (path.clone(), bytes.clone()))
            .collect()
    }

    /// Returns the identity of the objects reads asked about.
    pub(crate) fn queries(&self) -> Vec<RemoteObjectInfo> {
        self.queries.lock().unwrap().clone()
    }

    /// Returns every batch read with the slices it requested.
    pub(crate) fn reads(&self) -> Vec<RemoteRead> {
        self.reads.lock().unwrap().clone()
    }

    /// Returns how many slices the cache answered with bytes.
    pub(crate) fn hits(&self) -> usize {
        self.hits.load(Ordering::Relaxed)
    }

    /// Returns and clears all engine-side bypass outcomes recorded against this cache.
    pub(crate) fn take_bypass_outcomes(&self) -> Vec<(&'static str, &'static str)> {
        std::mem::take(&mut *self.bypass_outcomes.lock().unwrap())
    }

    /// Returns how many write streams have not returned yet.
    pub(crate) fn inflight(&self) -> usize {
        self.inflight.load(Ordering::Relaxed)
    }

    /// Returns how many write streams the writer opened.
    pub(crate) fn opened_streams(&self) -> usize {
        self.opened_streams.load(Ordering::Relaxed)
    }

    /// Returns how many of the opened write streams have ended.
    pub(crate) fn settled_streams(&self) -> usize {
        self.settled_streams.load(Ordering::Relaxed)
    }

    /// Waits until at least `streams` write streams have completed.
    pub(crate) async fn wait_streams(&self, streams: usize) -> Vec<Vec<WriteFrame>> {
        self.wait_until(
            || self.streams().len() >= streams,
            "a completed write stream",
        )
        .await;
        self.streams()
    }

    /// Waits until no write stream is running, so recorded frames are final.
    pub(crate) async fn wait_idle(&self) {
        self.wait_until(|| self.inflight() == 0, "the write streams to return")
            .await;
    }

    /// Waits until at least `count` objects have been published.
    pub(crate) async fn wait_published(&self, count: usize) {
        self.wait_until(|| self.published().len() >= count, "an object publication")
            .await;
    }

    /// Asserts that nothing was published.
    ///
    /// `opened` is counted synchronously on the writer's thread before its task is
    /// spawned, while `settled` is counted at the end of that task. A task that has
    /// not been polled yet therefore keeps the two counts apart, so waiting for them
    /// to meet cannot observe a stream that could still publish.
    pub(crate) async fn assert_nothing_published(&self) {
        self.wait_until(
            || self.settled_streams() == self.opened_streams(),
            "every opened write stream to end",
        )
        .await;
        assert!(self.published().is_empty(), "nothing may be published");
    }

    async fn wait_until(&self, ready: impl Fn() -> bool, what: &str) {
        for _ in 0..500 {
            if ready() {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        panic!("timed out waiting for {what}");
    }

    fn read(&self, obj: &CacheObject<'_>, slice: &CacheSlice) -> Option<Bytes> {
        let readable = self.readable.lock().unwrap().clone()?;
        let key = (obj.storage_name.map(str::to_string), obj.path.to_string());
        let bytes = self.objects.lock().unwrap().get(&key)?.clone();
        let range = match slice {
            CacheSlice::Metadata(range) | CacheSlice::Data(range) => range.clone(),
            CacheSlice::Index(range) => Some(range.clone()),
        }
        .unwrap_or(0..bytes.len() as u64);
        if range.start < readable.start
            || range.end > readable.end
            || range.end > bytes.len() as u64
        {
            return None;
        }
        Some(bytes.slice(range.start as usize..range.end as usize))
    }

    fn slice_of(bytes: &Bytes, range: &Option<Range<u64>>) -> Bytes {
        match range {
            None => bytes.clone(),
            Some(range) => bytes.slice(range.start as usize..range.end as usize),
        }
    }

    fn insert_by_object(&self, obj: &CacheObject<'_>, bytes: Bytes) {
        self.objects.lock().unwrap().insert(
            (obj.storage_name.map(str::to_string), obj.path.to_string()),
            bytes,
        );
    }
}

/// Counts a write stream as running until the receiver future ends.
#[cfg(feature = "enterprise")]
struct Inflight(Arc<AtomicUsize>);

#[cfg(feature = "enterprise")]
impl Drop for Inflight {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

#[cfg(feature = "enterprise")]
#[async_trait::async_trait]
impl RemoteCache for InMemoryRemoteCache {
    async fn get(&self, obj: &CacheObject<'_>, slice: &CacheSlice) -> Option<Bytes> {
        self.read(obj, slice)
    }

    async fn get_batch(
        &self,
        obj: &CacheObject<'_>,
        slices: &[CacheSlice],
        _prefetch: &[CacheSlice],
    ) -> Vec<Option<Bytes>> {
        let object = RemoteObjectInfo {
            storage_name: obj.storage_name.map(str::to_string),
            path: obj.path.to_string(),
            file_size: obj.file_size,
            physical_region_id: obj.physical_region_id,
            time_window_start: obj.time_window_start,
            logical_region_id: obj.logical_region_id,
            object_kind: obj.object_kind,
        };
        self.queries.lock().unwrap().push(object.clone());
        self.reads.lock().unwrap().push(RemoteRead {
            object,
            slices: slices.to_vec(),
        });
        slices
            .iter()
            .map(|slice| {
                let bytes = self.read(obj, slice);
                if bytes.is_some() {
                    self.hits.fetch_add(1, Ordering::Relaxed);
                }
                bytes
            })
            .collect()
    }

    async fn get_stream(
        &self,
        obj: &CacheObject<'_>,
        slice: &CacheSlice,
    ) -> Option<BoxBytesStream> {
        let bytes = self.read(obj, slice)?;
        if bytes.is_empty() {
            return Some(futures::stream::empty().boxed());
        }
        Some(futures::stream::once(async move { Ok(bytes) }).boxed())
    }

    async fn put(&self, obj: &CacheObject<'_>, slice: &CacheSlice, value: Bytes) {
        let CacheSlice::Data(range) = slice else {
            return;
        };
        let key = (obj.storage_name.map(str::to_string), obj.path.to_string());
        let mut objects = self.objects.lock().unwrap();
        let entry = objects.entry(key).or_default();
        // Tests fill whole objects; a partial fill of a known object keeps the
        // bytes it already holds.
        if entry.is_empty() {
            *entry = Self::slice_of(&value, range);
        }
    }

    async fn put_object(&self, obj: &CacheObject<'_>, mut frames: BoxWriteFrameStream) {
        self.inflight.fetch_add(1, Ordering::Relaxed);
        let _inflight = Inflight(self.inflight.clone());
        // Take the receiver before awaiting so the guard does not cross it.
        let hold = self.hold.lock().unwrap().take();
        if let Some(hold) = hold {
            let _ = hold.await;
        }
        let mut recorded = Vec::new();
        let mut bytes = Vec::new();
        let mut finished = false;
        while let Some(frame) = frames.next().await {
            match &frame {
                WriteFrame::Chunk(chunk) => bytes.extend_from_slice(chunk),
                WriteFrame::Finish { file_size, .. } => {
                    finished = *file_size == bytes.len() as u64;
                }
            }
            recorded.push(frame);
        }
        // A stream without a valid Finish is abandoned, like a real receiver.
        if finished {
            self.insert_by_object(obj, Bytes::from(bytes));
        }
        // Recorded last, so a test that waits for the stream also sees the
        // published object.
        self.streams.lock().unwrap().push(recorded);
    }

    fn note_write_stream_opened(&self, _object: &CacheObject<'_>) {
        self.opened_streams.fetch_add(1, Ordering::Relaxed);
        // Taken before any frame moves, so the owner stops before the stream can finish.
        if let Some(cancellation) = self.cancel_on_open.lock().unwrap().take() {
            cancellation.cancel();
        }
    }

    fn note_write_stream_closed(&self, _object: &CacheObject<'_>) {
        self.settled_streams.fetch_add(1, Ordering::Relaxed);
    }

    fn note_bypass_outcome(&self, object_kind: &'static str, outcome: &'static str) {
        self.bypass_outcomes
            .lock()
            .unwrap()
            .push((object_kind, outcome));
    }
}

/// Returns the size a stream finished with, if it queued a `Finish` frame.
#[cfg(feature = "enterprise")]
pub(crate) fn finished_size(stream: &[WriteFrame]) -> Option<u64> {
    stream.iter().find_map(|frame| match frame {
        WriteFrame::Finish {
            file_size,
            layout_slices,
        } => {
            assert!(
                layout_slices.is_empty(),
                "the bypass sends no layout hints yet"
            );
            Some(*file_size)
        }
        WriteFrame::Chunk(_) => None,
    })
}

/// Returns an object identity for tests.
#[cfg(feature = "enterprise")]
pub(crate) fn test_remote_object(path: &str, file_size: u64) -> RemoteObjectInfo {
    RemoteObjectInfo {
        storage_name: None,
        path: path.to_string(),
        file_size,
        physical_region_id: store_api::storage::RegionId::new(1024, 1),
        time_window_start: 60,
        logical_region_id: Some(store_api::storage::RegionId::new(1024, 2)),
        object_kind: ObjectKind::Parquet,
    }
}

/// Returns the identity of one Narthex part for tests.
#[cfg(feature = "enterprise")]
pub(crate) fn test_narthex_object(
    path: &str,
    file_size: u64,
    object_kind: ObjectKind,
) -> RemoteObjectInfo {
    RemoteObjectInfo {
        object_kind,
        ..test_remote_object(path, file_size)
    }
}

fn samples_tails_key(file_id: RegionFileId) -> SstDecodedMetaKey {
    SstDecodedMetaKey::Narthex(MetadataIdentity::SamplesTails(file_id))
}

/// Caches a decoded metadata entry of a Narthex file.
pub(crate) async fn put_narthex_meta(manager: &CacheManager, file_id: RegionFileId) {
    let value = DecodedMeta::Narthex(DecodedValue::empty_directory(10)).into();
    let cache = manager.sst_decoded_meta_cache.as_ref().unwrap();
    cache.insert(samples_tails_key(file_id), value).await;
}

/// Returns whether the entry of [`put_narthex_meta`] is still cached.
pub(crate) async fn has_narthex_meta(manager: &CacheManager, file_id: RegionFileId) -> bool {
    let cache = manager.sst_decoded_meta_cache.as_ref().unwrap();
    cache.get(&samples_tails_key(file_id)).await.is_some()
}
