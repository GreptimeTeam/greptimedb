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

use std::future::Future;
use std::io;
use std::ops::Range;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll, ready};

use async_trait::async_trait;
use bytes::{Buf, BufMut, Bytes};
use futures::AsyncRead;
use tokio::io::{AsyncReadExt as _, AsyncSeekExt as _};
use tokio::sync::Mutex;

/// `Metadata` contains the metadata of a source.
pub struct Metadata {
    /// The length of the source in bytes.
    pub content_length: u64,
}

/// `SizeAwareRangeReader` is a `RangeReader` that supports setting a file size hint.
pub trait SizeAwareRangeReader: RangeReader {
    /// Sets the file size hint for the reader.
    ///
    /// It's used to optimize the reading process by reducing the number of remote requests.
    fn with_file_size_hint(&mut self, file_size_hint: u64);
}

/// `RangeReader` reads a range of bytes from a source.
#[async_trait]
pub trait RangeReader: Sync + Send + Unpin {
    /// Returns the metadata of the source.
    async fn metadata(&self) -> io::Result<Metadata>;

    /// Reads the bytes in the given range.
    async fn read(&self, range: Range<u64>) -> io::Result<Bytes>;

    /// Reads the bytes in the given range into the buffer.
    ///
    /// Handles the buffer based on its capacity:
    /// - If the buffer is insufficient to hold the bytes, it will either:
    ///   - Allocate additional space (e.g., for `Vec<u8>`)
    ///   - Panic (e.g., for `&mut [u8]`)
    async fn read_into(&self, range: Range<u64>, buf: &mut (impl BufMut + Send)) -> io::Result<()> {
        let bytes = self.read(range).await?;
        buf.put_slice(&bytes);
        Ok(())
    }

    /// Reads the bytes in the given ranges.
    async fn read_vec(&self, ranges: &[Range<u64>]) -> io::Result<Vec<Bytes>> {
        let mut result = Vec::with_capacity(ranges.len());
        for range in ranges {
            result.push(self.read(range.clone()).await?);
        }
        Ok(result)
    }
}

#[async_trait]
impl<R: ?Sized + RangeReader> RangeReader for &R {
    async fn metadata(&self) -> io::Result<Metadata> {
        (*self).metadata().await
    }

    async fn read(&self, range: Range<u64>) -> io::Result<Bytes> {
        (*self).read(range).await
    }

    async fn read_into(&self, range: Range<u64>, buf: &mut (impl BufMut + Send)) -> io::Result<()> {
        (*self).read_into(range, buf).await
    }

    async fn read_vec(&self, ranges: &[Range<u64>]) -> io::Result<Vec<Bytes>> {
        (*self).read_vec(ranges).await
    }
}

/// `AsyncReadAdapter` adapts a `RangeReader` to an `AsyncRead`.
pub struct AsyncReadAdapter<R> {
    /// Shared with the in-flight read.
    inner: Arc<R>,

    /// The current position from the view of the reader.
    position: u64,

    /// The unread part of the last range returned by the reader.
    buffer: Bytes,

    /// The length of the content.
    content_length: u64,

    /// The future for reading the next bytes.
    read_fut: Option<Pin<Box<dyn Future<Output = io::Result<Bytes>> + Send>>>,
}

impl<R: RangeReader + 'static> AsyncReadAdapter<R> {
    pub async fn new(inner: R) -> io::Result<Self> {
        let metadata = inner.metadata().await?;
        Ok(AsyncReadAdapter {
            inner: Arc::new(inner),
            position: 0,
            buffer: Bytes::new(),
            content_length: metadata.content_length,
            read_fut: None,
        })
    }
}

/// The maximum size per read for the inner reader in `AsyncReadAdapter`.
const MAX_SIZE_PER_READ: usize = 8 * 1024 * 1024; // 8MB

impl<R: RangeReader + 'static> AsyncRead for AsyncReadAdapter<R> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if buf.is_empty() || this.position >= this.content_length {
            return Poll::Ready(Ok(0));
        }

        if this.buffer.is_empty() {
            let fut = this.read_fut.get_or_insert_with(|| {
                let size = (this.content_length - this.position).min(MAX_SIZE_PER_READ as u64);
                let range = this.position..this.position + size;
                let inner = this.inner.clone();
                Box::pin(async move { inner.read(range).await })
            });
            let result = ready!(fut.as_mut().poll(cx));
            this.read_fut = None;
            this.buffer = result?;
        }

        let to_read = this.buffer.len().min(buf.len());
        this.buffer.copy_to_slice(&mut buf[..to_read]);
        if this.buffer.is_empty() {
            // An exhausted Bytes still holds the backing allocation.
            this.buffer = Bytes::new();
        }
        this.position += to_read as u64;
        Poll::Ready(Ok(to_read))
    }
}

#[async_trait]
impl RangeReader for Vec<u8> {
    async fn metadata(&self) -> io::Result<Metadata> {
        Ok(Metadata {
            content_length: self.len() as u64,
        })
    }

    async fn read(&self, range: Range<u64>) -> io::Result<Bytes> {
        let bytes = Bytes::copy_from_slice(&self[range.start as usize..range.end as usize]);
        Ok(bytes)
    }
}

// TODO(weny): considers replacing `tokio::fs::File` with opendal reader.
/// `FileReader` is a `RangeReader` for reading a file.
pub struct FileReader {
    content_length: u64,
    position: AtomicU64,
    file: Mutex<tokio::fs::File>,
}

impl FileReader {
    /// Creates a new `FileReader` for the file at the given path.
    pub async fn new(path: impl AsRef<Path>) -> io::Result<Self> {
        let file = tokio::fs::File::open(path).await?;
        let metadata = file.metadata().await?;
        Ok(FileReader {
            content_length: metadata.len(),
            position: AtomicU64::new(0),
            file: Mutex::new(file),
        })
    }
}

impl SizeAwareRangeReader for FileReader {
    fn with_file_size_hint(&mut self, _file_size_hint: u64) {
        // do nothing
    }
}

#[async_trait]
impl RangeReader for FileReader {
    async fn metadata(&self) -> io::Result<Metadata> {
        Ok(Metadata {
            content_length: self.content_length,
        })
    }

    async fn read(&self, mut range: Range<u64>) -> io::Result<Bytes> {
        let mut file = self.file.lock().await;

        if range.start != self.position.load(Ordering::Relaxed) {
            file.seek(io::SeekFrom::Start(range.start)).await?;
            self.position.store(range.start, Ordering::Relaxed);
        }

        range.end = range.end.min(self.content_length);
        if range.end <= self.position.load(Ordering::Relaxed) {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "Start of range is out of bounds",
            ));
        }

        let mut buf = vec![0; (range.end - range.start) as usize];

        file.read_exact(&mut buf).await?;
        self.position.store(range.end, Ordering::Relaxed);

        Ok(Bytes::from(buf))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;

    use common_test_util::temp_dir::create_named_temp_file;
    use futures::io::AsyncReadExt as _;

    use super::*;

    #[tokio::test]
    async fn test_async_read_adapter() {
        let data = b"hello world";
        let reader = Vec::from(data);
        let mut adapter = AsyncReadAdapter::new(reader).await.unwrap();

        let mut buf = Vec::new();
        adapter.read_to_end(&mut buf).await.unwrap();
        assert_eq!(buf, data);
    }

    #[tokio::test]
    async fn test_async_read_adapter_retry_after_error() {
        struct FailOnceReader(AtomicBool);

        #[async_trait]
        impl RangeReader for FailOnceReader {
            async fn metadata(&self) -> io::Result<Metadata> {
                Ok(Metadata { content_length: 3 })
            }

            async fn read(&self, range: Range<u64>) -> io::Result<Bytes> {
                assert_eq!(range, 0..3);
                if !self.0.swap(true, Ordering::Relaxed) {
                    tokio::task::yield_now().await;
                    return Err(io::ErrorKind::TimedOut.into());
                }
                Ok(Bytes::from_static(b"abc"))
            }
        }

        let reader = FailOnceReader(AtomicBool::new(false));
        let mut adapter = AsyncReadAdapter::new(reader).await.unwrap();
        let mut buf = [0; 3];

        // An empty read must not start the first range request.
        assert_eq!(adapter.read(&mut []).await.unwrap(), 0);
        let err = adapter.read(&mut buf).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        assert_eq!(adapter.read(&mut buf).await.unwrap(), 3);
        assert_eq!(&buf, b"abc");
    }

    #[tokio::test]
    async fn test_async_read_adapter_partial_reads() {
        let mut adapter = AsyncReadAdapter::new(b"abcdefg".to_vec()).await.unwrap();
        let mut buf = [0; 3];
        assert_eq!(adapter.read(&mut buf).await.unwrap(), 3);
        assert_eq!(&buf, b"abc");

        // Consuming another chunk should leave the unread tail in place.
        let tail = adapter.buffer[3..].as_ptr();
        assert_eq!(adapter.read(&mut buf).await.unwrap(), 3);
        assert_eq!(&buf, b"def");
        assert_eq!(adapter.buffer.as_ptr(), tail);

        assert_eq!(adapter.read(&mut buf).await.unwrap(), 1);
        assert_eq!(buf[0], b'g');
        assert_eq!(adapter.read(&mut buf).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn test_async_read_adapter_large() {
        let data = (0..20 * 1024 * 1024).map(|i| i as u8).collect::<Vec<u8>>();
        let mut adapter = AsyncReadAdapter::new(data.clone()).await.unwrap();

        let mut buf = Vec::new();
        adapter.read_to_end(&mut buf).await.unwrap();
        assert_eq!(buf, data);
    }

    #[tokio::test]
    async fn test_file_reader() {
        let file = create_named_temp_file();
        let path = file.path();
        let data = b"hello world";
        tokio::fs::write(path, data).await.unwrap();

        let reader = FileReader::new(path).await.unwrap();
        let metadata = reader.metadata().await.unwrap();
        assert_eq!(metadata.content_length, data.len() as u64);

        let bytes = reader.read(0..metadata.content_length).await.unwrap();
        assert_eq!(&*bytes, data);

        let bytes = reader.read(0..5).await.unwrap();
        assert_eq!(&*bytes, &data[..5]);
    }
}
