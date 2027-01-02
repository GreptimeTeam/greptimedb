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

use std::io;
use std::ops::Range;
use std::pin::Pin;
use std::task::{Context, Poll};

use async_trait::async_trait;
use bytes::{BufMut, Bytes};
use common_base::range_read::{Metadata, RangeReader, SizeAwareRangeReader};
use futures::{AsyncRead, AsyncSeek, AsyncWrite};
use object_store::{FuturesAsyncWriter, ObjectStore};
use pin_project::pin_project;
use prometheus::IntCounter;
use snafu::ResultExt;

#[cfg(feature = "enterprise")]
use crate::cache::remote_cache::RemoteReadTarget;
use crate::error::{OpenDalSnafu, Result};
use crate::sst::byte_range;

/// A wrapper around [`ObjectStore`] that adds instrumentation for monitoring
/// metrics such as bytes read, bytes written, and the number of seek operations.
///
/// TODO: Consider refactor InstrumentedStore to use async in trait instead of AsyncRead.
#[derive(Clone)]
pub(crate) struct InstrumentedStore {
    /// The underlying object store.
    object_store: ObjectStore,
    write_buffer: IndexWriteBuffer,
}

/// Upload policy of the Puffin index writer opened by [`InstrumentedStore::writer`].
///
/// Each variant selects a different object-store writer, not only a buffer size.
#[derive(Clone, Copy, Default)]
pub(crate) enum IndexWriteBuffer {
    /// Opens the store's default writer: no explicit chunk size or concurrency,
    /// so the backend's own limits apply.
    #[default]
    Default,
    /// Requests exact parts of the given size, clamped to the backend's limits,
    /// with the store's default concurrency.
    Chunk(usize),
}

impl From<Option<usize>> for IndexWriteBuffer {
    fn from(bytes: Option<usize>) -> Self {
        bytes
            .filter(|&size| size > 0)
            .map_or(Self::Default, Self::Chunk)
    }
}

impl InstrumentedStore {
    /// Create a new `InstrumentedStore`.
    pub fn new(object_store: ObjectStore) -> Self {
        Self {
            object_store,
            write_buffer: IndexWriteBuffer::Default,
        }
    }

    pub fn store(&self) -> &ObjectStore {
        &self.object_store
    }

    /// Set the size of the write buffer.
    pub fn with_write_buffer_size(self, write_buffer_size: Option<usize>) -> Self {
        self.with_write_buffer(write_buffer_size.into())
    }

    pub(crate) fn with_write_buffer(mut self, write_buffer: IndexWriteBuffer) -> Self {
        self.write_buffer = write_buffer;
        self
    }

    /// Returns an [`InstrumentedRangeReader`] for the given path.
    /// Metrics like the number of bytes read are recorded using the provided `IntCounter`.
    pub async fn range_reader<'a>(
        &self,
        path: &str,
        read_byte_count: &'a IntCounter,
        read_count: &'a IntCounter,
    ) -> Result<InstrumentedRangeReader<'a>> {
        Ok(InstrumentedRangeReader {
            store: self.object_store.clone(),
            path: path.to_string(),
            read_byte_count,
            read_count,
            file_size_hint: None,
            #[cfg(feature = "enterprise")]
            remote: None,
        })
    }

    /// Returns an [`InstrumentedAsyncRead`] for the given path.
    /// Metrics like the number of bytes read, read and seek operations
    /// are recorded using the provided `IntCounter`s.
    pub async fn reader<'a>(
        &self,
        path: &str,
        read_byte_count: &'a IntCounter,
        read_count: &'a IntCounter,
        seek_count: &'a IntCounter,
    ) -> Result<InstrumentedAsyncRead<'a, object_store::FuturesAsyncReader>> {
        let meta = self.object_store.stat(path).await.context(OpenDalSnafu)?;
        let reader = self
            .object_store
            .reader(path)
            .await
            .context(OpenDalSnafu)?
            .into_futures_async_read(0..meta.content_length())
            .await
            .context(OpenDalSnafu)?;
        Ok(InstrumentedAsyncRead::new(
            reader,
            read_byte_count,
            read_count,
            seek_count,
        ))
    }

    /// Returns an [`InstrumentedAsyncWrite`] for the given path.
    /// Metrics like the number of bytes written, write and flush operations
    /// are recorded using the provided `IntCounter`s.
    pub async fn writer<'a>(
        &self,
        path: &str,
        write_byte_count: &'a IntCounter,
        write_count: &'a IntCounter,
        flush_count: &'a IntCounter,
    ) -> Result<InstrumentedAsyncWrite<'a, IndexObjectWriter>> {
        let writer = match self.write_buffer {
            IndexWriteBuffer::Default => self.object_store.writer(path).await,
            IndexWriteBuffer::Chunk(bytes) => {
                self.object_store.writer_with(path).chunk(bytes).await
            }
        }
        .context(OpenDalSnafu)?;
        let writer = writer.into_futures_async_write();
        Ok(InstrumentedAsyncWrite::new(
            writer,
            write_byte_count,
            write_count,
            flush_count,
        ))
    }

    /// Proxies to [`ObjectStore::list`].
    pub async fn list(&self, path: &str) -> Result<Vec<object_store::Entry>> {
        let list = self.object_store.list(path).await.context(OpenDalSnafu)?;
        Ok(list)
    }

    /// Recursively deletes all objects under the given path.
    pub async fn remove_all(&self, path: &str) -> Result<()> {
        self.object_store
            .delete_with(path)
            .recursive(true)
            .await
            .context(OpenDalSnafu)
    }
}

/// A wrapper around [`AsyncRead`] that adds instrumentation for monitoring
#[pin_project]
pub struct InstrumentedAsyncRead<'a, R> {
    #[pin]
    inner: R,
    read_byte_count: CounterGuard<'a>,
    read_count: CounterGuard<'a>,
    seek_count: CounterGuard<'a>,
}

impl<'a, R> InstrumentedAsyncRead<'a, R> {
    /// Create a new `InstrumentedAsyncRead`.
    fn new(
        inner: R,
        read_byte_count: &'a IntCounter,
        read_count: &'a IntCounter,
        seek_count: &'a IntCounter,
    ) -> Self {
        Self {
            inner,
            read_byte_count: CounterGuard::new(read_byte_count),
            read_count: CounterGuard::new(read_count),
            seek_count: CounterGuard::new(seek_count),
        }
    }
}

impl<R: AsyncRead + Unpin + Send> AsyncRead for InstrumentedAsyncRead<'_, R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        let poll = self.as_mut().project().inner.poll_read(cx, buf);
        if let Poll::Ready(Ok(n)) = &poll {
            self.read_count.inc_by(1);
            self.read_byte_count.inc_by(*n);
        }
        poll
    }
}

impl<R: AsyncSeek + Unpin + Send> AsyncSeek for InstrumentedAsyncRead<'_, R> {
    fn poll_seek(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        pos: io::SeekFrom,
    ) -> Poll<io::Result<u64>> {
        let poll = self.as_mut().project().inner.poll_seek(cx, pos);
        if let Poll::Ready(Ok(_)) = &poll {
            self.seek_count.inc_by(1);
        }
        poll
    }
}

/// The [`AsyncWrite`] sink of a Puffin index file.
pub type IndexObjectWriter = FuturesAsyncWriter;

/// A wrapper around [`AsyncWrite`] that adds instrumentation for monitoring
#[pin_project]
pub struct InstrumentedAsyncWrite<'a, W> {
    #[pin]
    inner: W,
    write_byte_count: CounterGuard<'a>,
    write_count: CounterGuard<'a>,
    flush_count: CounterGuard<'a>,
}

impl<'a, W> InstrumentedAsyncWrite<'a, W> {
    /// Create a new `InstrumentedAsyncWrite`.
    fn new(
        inner: W,
        write_byte_count: &'a IntCounter,
        write_count: &'a IntCounter,
        flush_count: &'a IntCounter,
    ) -> Self {
        Self {
            inner,
            write_byte_count: CounterGuard::new(write_byte_count),
            write_count: CounterGuard::new(write_count),
            flush_count: CounterGuard::new(flush_count),
        }
    }
}

impl<W: AsyncWrite + Unpin + Send> AsyncWrite for InstrumentedAsyncWrite<'_, W> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let poll = self.as_mut().project().inner.poll_write(cx, buf);
        if let Poll::Ready(Ok(n)) = &poll {
            self.write_count.inc_by(1);
            self.write_byte_count.inc_by(*n);
        }
        poll
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let poll = self.as_mut().project().inner.poll_flush(cx);
        if let Poll::Ready(Ok(())) = &poll {
            self.flush_count.inc_by(1);
        }
        poll
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.project().inner.poll_close(cx)
    }
}

/// Implements `RangeReader` for `ObjectStore` and record metrics.
pub struct InstrumentedRangeReader<'a> {
    store: ObjectStore,
    path: String,
    read_byte_count: &'a IntCounter,
    read_count: &'a IntCounter,
    file_size_hint: Option<u64>,
    #[cfg(feature = "enterprise")]
    remote: Option<Box<RemoteReadTarget>>,
}

#[cfg(feature = "enterprise")]
impl InstrumentedRangeReader<'_> {
    pub(super) fn with_remote_index(mut self, target: RemoteReadTarget) -> Self {
        self.file_size_hint = Some(target.object.file_size);
        self.remote = Some(Box::new(target));
        self
    }
}

impl SizeAwareRangeReader for InstrumentedRangeReader<'_> {
    fn with_file_size_hint(&mut self, file_size_hint: u64) {
        self.file_size_hint = Some(file_size_hint);
    }
}

#[async_trait]
impl RangeReader for InstrumentedRangeReader<'_> {
    async fn metadata(&self) -> io::Result<Metadata> {
        match self.file_size_hint {
            Some(file_size_hint) => Ok(Metadata {
                content_length: file_size_hint,
            }),
            None => {
                let stat = self.store.stat(&self.path).await?;
                Ok(Metadata {
                    content_length: stat.content_length(),
                })
            }
        }
    }

    async fn read(&self, range: Range<u64>) -> io::Result<Bytes> {
        #[cfg(feature = "enterprise")]
        if let Some(target) = &self.remote
            && let Some(bytes) = target
                .read_index_ranges(std::slice::from_ref(&range))
                .await
                .pop()
                .flatten()
        {
            return Ok(bytes);
        }
        let buf = self.store.reader(&self.path).await?.read(range).await?;
        self.read_byte_count.inc_by(buf.len() as _);
        self.read_count.inc_by(1);
        Ok(buf.to_bytes())
    }

    async fn read_into(&self, range: Range<u64>, buf: &mut (impl BufMut + Send)) -> io::Result<()> {
        #[cfg(feature = "enterprise")]
        if self.remote.is_some() {
            buf.put(self.read(range).await?);
            return Ok(());
        }
        let reader = self.store.reader(&self.path).await?;
        let size = reader.read_into(buf, range).await?;
        self.read_byte_count.inc_by(size as _);
        self.read_count.inc_by(1);
        Ok(())
    }

    async fn read_vec(&self, ranges: &[Range<u64>]) -> io::Result<Vec<Bytes>> {
        #[cfg(feature = "enterprise")]
        if let Some(target) = &self.remote {
            let mut slots = target.read_index_ranges(ranges).await;
            let missing = ranges
                .iter()
                .zip(&slots)
                .filter(|(_, slot)| slot.is_none())
                .map(|(range, _)| range.clone())
                .collect::<Vec<_>>();
            if !missing.is_empty() {
                let fetched = self.read_origin_ranges(&missing).await?;
                for (slot, bytes) in slots.iter_mut().filter(|slot| slot.is_none()).zip(fetched) {
                    *slot = Some(bytes);
                }
            }
            return slots
                .into_iter()
                .collect::<Option<Vec<_>>>()
                .ok_or_else(|| {
                    io::Error::new(io::ErrorKind::UnexpectedEof, "missing Puffin range")
                });
        }
        self.read_origin_ranges(ranges).await
    }
}

impl InstrumentedRangeReader<'_> {
    async fn read_origin_ranges(&self, ranges: &[Range<u64>]) -> io::Result<Vec<Bytes>> {
        // OpenDAL merges ranges less than 1 MiB apart by default without bounding the merged
        // length, so sparse page reads could fetch most of the file. Only merge adjacent
        // ranges, and fetch the rest in parallel like parquet reads do.
        // TODO: decide whether to merge across small gaps based on object store latency,
        // bytes read and query latency.
        let bufs = byte_range::fetch(&self.store, &self.path, ranges, 0).await?;
        let total_size: usize = bufs.iter().map(Bytes::len).sum();
        self.read_byte_count.inc_by(total_size as _);
        self.read_count.inc_by(1);
        Ok(bufs)
    }
}

/// A guard that increments a counter when dropped.
struct CounterGuard<'a> {
    count: usize,
    counter: &'a IntCounter,
}

impl<'a> CounterGuard<'a> {
    /// Create a new `CounterGuard`.
    fn new(counter: &'a IntCounter) -> Self {
        Self { count: 0, counter }
    }

    /// Increment the counter by `n`.
    fn inc_by(&mut self, n: usize) {
        self.count += n;
    }
}

impl Drop for CounterGuard<'_> {
    fn drop(&mut self) {
        if self.count > 0 {
            self.counter.inc_by(self.count as _);
        }
    }
}

#[cfg(test)]
mod tests {
    use futures::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
    use object_store::services::Memory;

    use super::*;
    use crate::test_util::sst_util;

    #[cfg(feature = "enterprise")]
    #[tokio::test]
    async fn puffin_ranges_preserve_order_and_only_fetch_misses_from_storage() {
        use crate::cache::remote_cache::{CacheSlice, ObjectKind};
        use crate::cache::test_util::{InMemoryRemoteCache, test_remote_object};
        use std::sync::Arc;

        let store = ObjectStore::new(Memory::default()).unwrap();
        store.write("index", "abcdefgh").await.unwrap();
        let store = InstrumentedStore::new(store);
        let bytes = IntCounter::new("read_bytes", "read bytes").unwrap();
        let count = IntCounter::new("reads", "reads").unwrap();
        let cache = Arc::new(InMemoryRemoteCache::default());
        let mut object = test_remote_object("index", 8);
        object.object_kind = ObjectKind::Puffin;
        cache.insert(&object, Bytes::from_static(b"abcdefgh"));
        cache.limit_reads_to(2..8);
        let reader = store
            .range_reader("index", &bytes, &count)
            .await
            .unwrap()
            .with_remote_index(RemoteReadTarget {
                cache: cache.clone(),
                object,
            });
        let ranges = [6..8, 0..2, 2..4, 6..8];
        let data = reader.read_vec(&ranges).await.unwrap();
        assert_eq!(data, ["gh", "ab", "cd", "gh"].map(Bytes::from));
        assert_eq!(cache.reads()[0].slices, ranges.map(CacheSlice::Index));
        let mut dst = Vec::new();
        reader.read_into(4..6, &mut dst).await.unwrap();
        assert_eq!(dst, b"ef");
        assert_eq!((count.get(), bytes.get()), (1, 2));
        cache.stop_answering();
        assert_eq!(reader.read(6..8).await.unwrap(), "gh");
        assert_eq!((count.get(), bytes.get()), (2, 4));
    }

    #[tokio::test]
    async fn test_index_range_reads_only_merge_adjacent_ranges() {
        let (store, reads) = sst_util::record_reads(ObjectStore::new(Memory::default()).unwrap());
        store.write("index", "abcdefgh").await.unwrap();
        let store = InstrumentedStore::new(store);
        let bytes = IntCounter::new("read_bytes", "read bytes").unwrap();
        let count = IntCounter::new("reads", "reads").unwrap();
        let reader = store.range_reader("index", &bytes, &count).await.unwrap();

        let data = reader.read_vec(&[6..8, 0..2, 2..4]).await.unwrap();
        assert_eq!(
            data,
            [
                Bytes::from_static(b"gh"),
                Bytes::from_static(b"ab"),
                Bytes::from_static(b"cd")
            ]
        );
        assert_eq!((count.get(), bytes.get()), (1, 6));
        let mut ranges = reads
            .take()
            .into_iter()
            .map(|(_, range)| (range.offset(), range.size().unwrap()))
            .collect::<Vec<_>>();
        ranges.sort_unstable();
        assert_eq!(ranges, [(0, 4), (6, 2)]);
    }

    #[tokio::test]
    async fn test_instrumented_store_read_write() {
        let instrumented_store =
            InstrumentedStore::new(ObjectStore::new(Memory::default()).unwrap());

        let read_byte_count = IntCounter::new("read_byte_count", "read_byte_count").unwrap();
        let read_count = IntCounter::new("read_count", "read_count").unwrap();
        let seek_count = IntCounter::new("seek_count", "seek_count").unwrap();
        let write_byte_count = IntCounter::new("write_byte_count", "write_byte_count").unwrap();
        let write_count = IntCounter::new("write_count", "write_count").unwrap();
        let flush_count = IntCounter::new("flush_count", "flush_count").unwrap();

        let mut writer = instrumented_store
            .writer("my_file", &write_byte_count, &write_count, &flush_count)
            .await
            .unwrap();
        writer.write_all(b"hello").await.unwrap();
        writer.flush().await.unwrap();
        writer.close().await.unwrap();
        drop(writer);

        let mut reader = instrumented_store
            .reader("my_file", &read_byte_count, &read_count, &seek_count)
            .await
            .unwrap();
        let mut buf = vec![0; 5];
        reader.read_exact(&mut buf).await.unwrap();
        reader.seek(io::SeekFrom::Start(0)).await.unwrap();
        reader.read_exact(&mut buf).await.unwrap();
        drop(reader);

        assert_eq!(read_byte_count.get(), 10);
        assert_eq!(read_count.get(), 2);
        assert_eq!(seek_count.get(), 1);
        assert_eq!(write_byte_count.get(), 5);
        assert_eq!(write_count.get(), 1);
        assert_eq!(flush_count.get(), 1);
    }
}
