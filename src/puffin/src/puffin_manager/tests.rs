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

use std::collections::HashMap;
use std::sync::Arc;

use common_base::range_read::RangeReader;
use common_test_util::temp_dir::{TempDir, create_temp_dir};
use tokio::io::AsyncReadExt as _;

use crate::blob_metadata::CompressionCodec;
use crate::puffin_manager::file_accessor::MockFileAccessor;
use crate::puffin_manager::fs_puffin_manager::FsPuffinManager;
use crate::puffin_manager::stager::BoundedStager;
use crate::puffin_manager::{PuffinManager, PuffinReader, PuffinWriter, PutOptions};

async fn new_bounded_stager(prefix: &str, capacity: u64) -> (TempDir, Arc<BoundedStager<String>>) {
    let staging_dir = create_temp_dir(prefix);
    let path = staging_dir.path().to_path_buf();
    (
        staging_dir,
        Arc::new(
            BoundedStager::new(path, capacity, None, None)
                .await
                .unwrap(),
        ),
    )
}

#[tokio::test]
async fn test_put_get_file() {
    let capicities = [1, 16, u64::MAX];
    let compression_codecs = [None, Some(CompressionCodec::Zstd)];

    for capacity in capicities {
        for compression_codec in compression_codecs {
            let (_staging_dir, stager) = new_bounded_stager("test_put_get_file_", capacity).await;
            let file_accessor = Arc::new(MockFileAccessor::new("test_put_get_file_"));

            let puffin_manager = FsPuffinManager::new(stager.clone(), file_accessor.clone());

            let puffin_file_name = "puffin_file".to_string();
            let mut writer = puffin_manager.writer(&puffin_file_name).await.unwrap();

            let key = "blob_a";
            let raw_data = "Hello, world!".as_bytes();
            put_blob(key, raw_data, compression_codec, &mut writer).await;

            writer.finish().await.unwrap();

            let reader = puffin_manager.reader(&puffin_file_name).await.unwrap();
            check_blob(
                &puffin_file_name,
                key,
                raw_data,
                &stager,
                &reader,
                compression_codec.is_some(),
            )
            .await;

            // renew cache manager
            let (_staging_dir, stager) = new_bounded_stager("test_put_get_file_", capacity).await;
            let puffin_manager = FsPuffinManager::new(stager.clone(), file_accessor);

            let reader = puffin_manager.reader(&puffin_file_name).await.unwrap();
            check_blob(
                &puffin_file_name,
                key,
                raw_data,
                &stager,
                &reader,
                compression_codec.is_some(),
            )
            .await;
        }
    }
}

#[tokio::test]
async fn test_put_get_files() {
    let capicities = [1, 16, u64::MAX];
    let compression_codecs = [None, Some(CompressionCodec::Zstd)];

    for capacity in capicities {
        for compression_codec in compression_codecs {
            let (_staging_dir, stager) = new_bounded_stager("test_put_get_files_", capacity).await;
            let file_accessor = Arc::new(MockFileAccessor::new("test_put_get_files_"));

            let puffin_manager = FsPuffinManager::new(stager.clone(), file_accessor.clone());

            let puffin_file_name = "puffin_file".to_string();
            let mut writer = puffin_manager.writer(&puffin_file_name).await.unwrap();

            let blobs = [
                ("blob_a", "Hello, world!".as_bytes()),
                ("blob_b", "Hello, Rust!".as_bytes()),
                ("blob_c", "你好，世界！".as_bytes()),
            ]
            .into_iter()
            .collect::<HashMap<_, _>>();

            for (key, raw_data) in &blobs {
                put_blob(key, raw_data, compression_codec, &mut writer).await;
            }

            writer.finish().await.unwrap();

            let reader = puffin_manager.reader(&puffin_file_name).await.unwrap();
            for (key, raw_data) in &blobs {
                check_blob(
                    &puffin_file_name,
                    key,
                    raw_data,
                    &stager,
                    &reader,
                    compression_codec.is_some(),
                )
                .await;
            }

            // renew cache manager
            let (_staging_dir, stager) = new_bounded_stager("test_put_get_files_", capacity).await;
            let puffin_manager = FsPuffinManager::new(stager.clone(), file_accessor);
            let reader = puffin_manager.reader(&puffin_file_name).await.unwrap();
            for (key, raw_data) in &blobs {
                check_blob(
                    &puffin_file_name,
                    key,
                    raw_data,
                    &stager,
                    &reader,
                    compression_codec.is_some(),
                )
                .await;
            }
        }
    }
}

#[tokio::test]
async fn test_put_get_dir() {
    let capicities = [1, 64, u64::MAX];

    let compression_codecs = [None, Some(CompressionCodec::Zstd)];

    for capacity in capicities {
        for compression_codec in compression_codecs {
            let (_staging_dir, stager) = new_bounded_stager("test_put_get_dir_", capacity).await;
            let file_accessor = Arc::new(MockFileAccessor::new("test_put_get_dir_"));

            let puffin_manager = FsPuffinManager::new(stager.clone(), file_accessor.clone());

            let puffin_file_name = "puffin_file".to_string();
            let mut writer = puffin_manager.writer(&puffin_file_name).await.unwrap();

            let key = "dir_a";

            let files_in_dir = vec![
                ("file_a", "Hello, world!".as_bytes()),
                ("file_b", "Hello, Rust!".as_bytes()),
                ("file_c", "你好，世界！".as_bytes()),
                ("subdir/file_d", "Hello, Puffin!".as_bytes()),
                ("subdir/subsubdir/file_e", "¡Hola mundo!".as_bytes()),
            ];

            put_dir(key, &files_in_dir, compression_codec, &mut writer).await;

            writer.finish().await.unwrap();

            let reader = puffin_manager.reader(&puffin_file_name).await.unwrap();
            check_dir(&puffin_file_name, key, &files_in_dir, &stager, &reader).await;

            // renew cache manager
            let (_staging_dir, stager) = new_bounded_stager("test_put_get_dir_", capacity).await;
            let puffin_manager = FsPuffinManager::new(stager.clone(), file_accessor);

            let reader = puffin_manager.reader(&puffin_file_name).await.unwrap();
            check_dir(&puffin_file_name, key, &files_in_dir, &stager, &reader).await;
        }
    }
}

#[tokio::test]
async fn test_put_get_mix_file_dir() {
    let capicities = [1, 64, u64::MAX];
    let compression_codecs = [None, Some(CompressionCodec::Zstd)];

    for capacity in capicities {
        for compression_codec in compression_codecs {
            let (_staging_dir, stager) =
                new_bounded_stager("test_put_get_mix_file_dir_", capacity).await;
            let file_accessor = Arc::new(MockFileAccessor::new("test_put_get_mix_file_dir_"));

            let puffin_manager = FsPuffinManager::new(stager.clone(), file_accessor.clone());

            let puffin_file_name = "puffin_file".to_string();
            let mut writer = puffin_manager.writer(&puffin_file_name).await.unwrap();

            let blobs = [
                ("blob_a", "Hello, world!".as_bytes()),
                ("blob_b", "Hello, Rust!".as_bytes()),
                ("blob_c", "你好，世界！".as_bytes()),
            ]
            .into_iter()
            .collect::<HashMap<_, _>>();

            let dir_key = "dir_a";
            let files_in_dir = [
                ("file_a", "Hello, world!".as_bytes()),
                ("file_b", "Hello, Rust!".as_bytes()),
                ("file_c", "你好，世界！".as_bytes()),
                ("subdir/file_d", "Hello, Puffin!".as_bytes()),
                ("subdir/subsubdir/file_e", "¡Hola mundo!".as_bytes()),
            ];

            for (key, raw_data) in &blobs {
                put_blob(key, raw_data, compression_codec, &mut writer).await;
            }
            put_dir(dir_key, &files_in_dir, compression_codec, &mut writer).await;

            writer.finish().await.unwrap();

            let reader = puffin_manager.reader(&puffin_file_name).await.unwrap();
            for (key, raw_data) in &blobs {
                check_blob(
                    &puffin_file_name,
                    key,
                    raw_data,
                    &stager,
                    &reader,
                    compression_codec.is_some(),
                )
                .await;
            }
            check_dir(&puffin_file_name, dir_key, &files_in_dir, &stager, &reader).await;

            // renew cache manager
            let (_staging_dir, stager) =
                new_bounded_stager("test_put_get_mix_file_dir_", capacity).await;
            let puffin_manager = FsPuffinManager::new(stager.clone(), file_accessor);

            let reader = puffin_manager.reader(&puffin_file_name).await.unwrap();
            for (key, raw_data) in &blobs {
                check_blob(
                    &puffin_file_name,
                    key,
                    raw_data,
                    &stager,
                    &reader,
                    compression_codec.is_some(),
                )
                .await;
            }
            check_dir(&puffin_file_name, dir_key, &files_in_dir, &stager, &reader).await;
        }
    }
}

async fn put_blob(
    key: &str,
    raw_data: &[u8],
    compression_codec: Option<CompressionCodec>,
    puffin_writer: &mut impl PuffinWriter,
) {
    puffin_writer
        .put_blob(
            key,
            raw_data,
            PutOptions {
                compression: compression_codec,
            },
            HashMap::from_iter([("test_key".to_string(), "test_value".to_string())]),
        )
        .await
        .unwrap();
}

async fn check_blob(
    puffin_file_name: &str,
    key: &str,
    raw_data: &[u8],
    stager: &BoundedStager<String>,
    puffin_reader: &impl PuffinReader,
    compressed: bool,
) {
    let blob = puffin_reader.blob(key).await.unwrap();

    let blob_metadata = blob.metadata();
    assert_eq!(
        blob_metadata.properties,
        HashMap::from_iter([("test_key".to_string(), "test_value".to_string())])
    );

    let reader = blob.reader().await.unwrap();
    let meta = reader.metadata().await.unwrap();
    let bs = reader.read(0..meta.content_length).await.unwrap();
    assert_eq!(&*bs, raw_data);

    if !compressed {
        // If the blob is not compressed, it won't be exist in the stager.
        return;
    }

    let mut staged_file = stager.must_get_file(puffin_file_name, key).await;
    let mut buf = Vec::new();
    staged_file.read_to_end(&mut buf).await.unwrap();
    assert_eq!(buf, raw_data);
}

async fn put_dir(
    key: &str,
    files_in_dir: &[(&str, &[u8])],
    compression_codec: Option<CompressionCodec>,
    puffin_writer: &mut impl PuffinWriter,
) {
    let dir = create_temp_dir("dir_in_puffin_");
    for (file_key, raw_data) in files_in_dir.iter() {
        let file_path = if cfg!(windows) {
            dir.path().join(file_key.replace('/', "\\"))
        } else {
            dir.path().join(file_key)
        };
        std::fs::create_dir_all(file_path.parent().unwrap()).unwrap();
        std::fs::write(&file_path, raw_data).unwrap();
    }

    puffin_writer
        .put_dir(
            key,
            dir.path().to_path_buf(),
            PutOptions {
                compression: compression_codec,
            },
            HashMap::from_iter([("test_key".to_string(), "test_value".to_string())]),
        )
        .await
        .unwrap();
}

async fn check_dir(
    puffin_file_name: &str,
    key: &str,
    files_in_dir: &[(&str, &[u8])],
    stager: &BoundedStager<String>,
    puffin_reader: &impl PuffinReader,
) {
    let (res_dir, _metrics) = puffin_reader.dir(key).await.unwrap();
    let metadata = res_dir.metadata();
    assert_eq!(
        metadata.properties,
        HashMap::from_iter([("test_key".to_string(), "test_value".to_string())])
    );
    for (file_name, raw_data) in files_in_dir {
        let file_path = if cfg!(windows) {
            res_dir.path().join(file_name.replace('/', "\\"))
        } else {
            res_dir.path().join(file_name)
        };
        let buf = std::fs::read(file_path).unwrap();
        assert_eq!(buf, *raw_data);
    }

    let staged_dir = stager.must_get_dir(puffin_file_name, key).await;
    for (file_name, raw_data) in files_in_dir {
        let file_path = if cfg!(windows) {
            staged_dir.as_path().join(file_name.replace('/', "\\"))
        } else {
            staged_dir.as_path().join(file_name)
        };
        let buf = std::fs::read(file_path).unwrap();
        assert_eq!(buf, *raw_data);
    }
}

#[tokio::test]
async fn test_metadata_cache_shared_by_independent_readers() {
    use common_cache::metrics::{CacheMetrics, OperationMetrics};
    use prometheus::{Histogram, HistogramOpts, IntCounter, IntGauge, Opts};

    use crate::puffin_manager::cache::PuffinMetadataCache;

    let operation = |name: &str| OperationMetrics {
        started: IntCounter::new(format!("{name}_started"), "test").unwrap(),
        succeeded: IntCounter::new(format!("{name}_succeeded"), "test").unwrap(),
        failed: IntCounter::new(format!("{name}_failed"), "test").unwrap(),
        cancelled: IntCounter::new(format!("{name}_cancelled"), "test").unwrap(),
        active: IntGauge::new(format!("{name}_active"), "test").unwrap(),
        elapsed: Histogram::with_opts(HistogramOpts::new(format!("{name}_seconds"), "test"))
            .unwrap(),
    };
    let metrics = Arc::new(CacheMetrics {
        requests: operation("requests"),
        loads: operation("loads"),
    });
    let bytes = common_cache::metrics::CacheSizeMetrics::new(
        Opts::new("metadata_bytes", "test"),
        &["type"],
    )
    .unwrap();
    let cache =
        Arc::new(PuffinMetadataCache::new(1024 * 1024, &bytes).with_load_metrics(metrics.clone()));
    let (_dir, stager) = new_bounded_stager("shared_metadata", 1024).await;
    let accessor = Arc::new(MockFileAccessor::new("shared_metadata"));
    let manager =
        FsPuffinManager::new(stager, accessor).with_puffin_metadata_cache(Some(cache.clone()));
    let file = "file".to_string();
    let mut writer = manager.writer(&file).await.unwrap();
    put_blob("blob", b"payload", None, &mut writer).await;
    writer.finish().await.unwrap();

    let requests = (0..8).map(|_| async {
        manager
            .reader(&file)
            .await
            .unwrap()
            .metadata()
            .await
            .unwrap()
    });
    let values = futures::future::join_all(requests).await;
    assert!(values.iter().all(|value| Arc::ptr_eq(value, &values[0])));
    assert_eq!(8, metrics.requests.succeeded.get());
    assert_eq!(1, metrics.loads.succeeded.get());
    assert_eq!(0, metrics.loads.active.get());
    assert_eq!(1, values[0].blobs.len());
    assert_eq!("blob", values[0].blobs[0].blob_type);

    cache.remove(&manager.file_key(&file)).await;
    let reloaded = manager
        .reader(&file)
        .await
        .unwrap()
        .metadata()
        .await
        .unwrap();
    assert_eq!(values[0].as_ref(), reloaded.as_ref());
    assert!(!Arc::ptr_eq(&values[0], &reloaded));
    assert_eq!(2, metrics.loads.succeeded.get());
}

// After warming the metadata cache, reject footer reads while allowing blob reads.
struct FooterGuardAccessor {
    inner: MockFileAccessor,
    blob_end: Arc<std::sync::atomic::AtomicU64>,
    reads: Arc<std::sync::atomic::AtomicUsize>,
}

struct FooterGuardReader {
    inner: common_base::range_read::FileReader,
    blob_end: Arc<std::sync::atomic::AtomicU64>,
    reads: Arc<std::sync::atomic::AtomicUsize>,
}

#[async_trait::async_trait]
impl crate::puffin_manager::file_accessor::PuffinFileAccessor for FooterGuardAccessor {
    type Reader = FooterGuardReader;
    type Writer =
        <MockFileAccessor as crate::puffin_manager::file_accessor::PuffinFileAccessor>::Writer;
    type FileHandle = String;

    fn file_key(
        &self,
        handle: &Self::FileHandle,
    ) -> crate::puffin_manager::file_key::PuffinFileKey<Self::FileHandle> {
        self.inner.file_key(handle)
    }

    async fn reader(&self, handle: &String) -> crate::error::Result<Self::Reader> {
        Ok(FooterGuardReader {
            inner: self.inner.reader(handle).await?,
            blob_end: self.blob_end.clone(),
            reads: self.reads.clone(),
        })
    }

    async fn writer(&self, handle: &String) -> crate::error::Result<Self::Writer> {
        self.inner.writer(handle).await
    }
}

#[async_trait::async_trait]
impl RangeReader for FooterGuardReader {
    async fn metadata(&self) -> std::io::Result<common_base::range_read::Metadata> {
        self.inner.metadata().await
    }

    async fn read(&self, range: std::ops::Range<u64>) -> std::io::Result<bytes::Bytes> {
        self.reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if range.end > self.blob_end.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(std::io::Error::other(
                "unexpected footer read after cache warmup",
            ));
        }
        self.inner.read(range).await
    }
}

impl common_base::range_read::SizeAwareRangeReader for FooterGuardReader {
    fn with_file_size_hint(&mut self, size: u64) {
        self.inner.with_file_size_hint(size);
    }
}

#[tokio::test]
async fn test_cached_metadata_used_when_staging_directory() {
    use std::sync::atomic::{AtomicU64, Ordering};

    use prometheus::Opts;

    use crate::puffin_manager::cache::PuffinMetadataCache;

    let bytes = common_cache::metrics::CacheSizeMetrics::new(
        Opts::new("directory_metadata_bytes", "test"),
        &["type"],
    )
    .unwrap();
    let cache = Arc::new(PuffinMetadataCache::new(1024 * 1024, &bytes));
    let (_dir, stager) = new_bounded_stager("cached_directory", 1024 * 1024).await;
    let blob_end = Arc::new(AtomicU64::new(u64::MAX));
    let accessor = Arc::new(FooterGuardAccessor {
        inner: MockFileAccessor::new("cached_directory"),
        blob_end: blob_end.clone(),
        reads: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
    });
    let manager =
        FsPuffinManager::new(stager.clone(), accessor).with_puffin_metadata_cache(Some(cache));
    let file = "directory".to_string();
    let mut writer = manager.writer(&file).await.unwrap();
    let files: &[(&str, &[u8])] = &[("a.txt", b"hello"), ("b.txt", b"world")];
    put_dir("dir", files, None, &mut writer).await;
    writer.finish().await.unwrap();
    let metadata = manager
        .reader(&file)
        .await
        .unwrap()
        .metadata()
        .await
        .unwrap();
    blob_end.store(
        metadata
            .blobs
            .iter()
            .map(|blob| u64::try_from(blob.offset + blob.length).unwrap())
            .max()
            .unwrap(),
        Ordering::Relaxed,
    );
    let reader = manager.reader(&file).await.unwrap();
    check_dir(&file, "dir", files, &stager, &reader).await;
}

#[tokio::test]
async fn test_cached_metadata_avoids_footer_reads_for_many_blobs() {
    use std::sync::atomic::{AtomicU64, Ordering};

    use prometheus::Opts;

    use crate::puffin_manager::cache::PuffinMetadataCache;

    let bytes = common_cache::metrics::CacheSizeMetrics::new(
        Opts::new("many_blob_metadata_bytes", "test"),
        &["type"],
    )
    .unwrap();
    let cache = Arc::new(PuffinMetadataCache::new(1024 * 1024, &bytes));
    let (_dir, stager) = new_bounded_stager("cached_many_blobs", 1024 * 1024).await;
    let blob_end = Arc::new(AtomicU64::new(u64::MAX));
    let accessor = Arc::new(FooterGuardAccessor {
        inner: MockFileAccessor::new("cached_many_blobs"),
        blob_end: blob_end.clone(),
        reads: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
    });
    let manager = FsPuffinManager::new(stager.clone(), accessor.clone())
        .with_puffin_metadata_cache(Some(cache));
    let uncached_manager = FsPuffinManager::new(stager.clone(), accessor);
    let file = "many_blobs".to_string();
    let payload = b"identical column sketch payload";
    let mut writer = manager.writer(&file).await.unwrap();
    for column in 0..64 {
        put_blob(&format!("sketch.v1.{column}"), payload, None, &mut writer).await;
    }
    writer.finish().await.unwrap();
    let reader = manager.reader(&file).await.unwrap();
    let metadata = reader.metadata().await.unwrap();
    assert_eq!(64, metadata.blobs.len());
    blob_end.store(
        metadata
            .blobs
            .iter()
            .map(|blob| u64::try_from(blob.offset + blob.length).unwrap())
            .max()
            .unwrap(),
        Ordering::Relaxed,
    );

    // Any footer range read now fails, so all 64 lookups must reuse the cache.
    for column in 0..64 {
        check_blob(
            &file,
            &format!("sketch.v1.{column}"),
            payload,
            &stager,
            &reader,
            false,
        )
        .await;
    }

    // Same file and payload: removing only the cache must trip the footer guard.
    let uncached_reader = uncached_manager.reader(&file).await.unwrap();
    let error = match uncached_reader.blob("sketch.v1.0").await {
        Ok(_) => panic!("uncached lookup unexpectedly avoided the footer"),
        Err(error) => error,
    };
    assert!(format!("{error:?}").contains("unexpected footer read after cache warmup"));
}

async fn check_reader_local_metadata_reuse_without_global_cache(blob_count: usize) {
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

    let (_dir, stager) = new_bounded_stager("reader_local_metadata", 1024 * 1024).await;
    let reads = Arc::new(AtomicUsize::new(0));
    let accessor = Arc::new(FooterGuardAccessor {
        inner: MockFileAccessor::new("reader_local_metadata"),
        blob_end: Arc::new(AtomicU64::new(u64::MAX)),
        reads: reads.clone(),
    });
    let manager = FsPuffinManager::new(stager, accessor);
    let file = "many_blobs".to_string();
    let mut writer = manager.writer(&file).await.unwrap();
    for column in 0..blob_count {
        put_blob(&format!("column.{column}"), b"payload", None, &mut writer).await;
    }
    writer.finish().await.unwrap();

    let reader = manager.reader(&file).await.unwrap();
    let metadata = futures::future::join_all((0..8).map(|_| reader.metadata())).await;
    let first = metadata[0].as_ref().unwrap();
    for value in &metadata {
        assert!(Arc::ptr_eq(first, value.as_ref().unwrap()));
    }
    let cold_reads = reads.swap(0, Ordering::Relaxed);
    assert!(cold_reads > 0);

    let index = first.index_blob_keys();
    // Metadata inspection and uncompressed lookup must reuse one footer.
    for column in 0..blob_count {
        let key = format!("column.{column}");
        let metadata = reader.blob_metadata(&key).await.unwrap().unwrap();
        assert_eq!(index.get(&key).unwrap().unwrap(), &metadata);
        assert_eq!(7, metadata.length);
        assert_eq!(None, metadata.compression_codec);
        reader.blob(&key).await.unwrap();
    }
    assert!(reader.blob_metadata("missing").await.unwrap().is_none());
    assert_eq!(0, reads.swap(0, Ordering::Relaxed));

    // Same file, keys and disabled global cache; change only reader reuse.
    for column in 0..blob_count {
        manager
            .reader(&file)
            .await
            .unwrap()
            .blob(&format!("column.{column}"))
            .await
            .unwrap();
    }
    assert_eq!(blob_count * cold_reads, reads.load(Ordering::Relaxed));
}

#[tokio::test]
async fn test_reader_local_metadata_failure_is_retryable() {
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

    let (_dir, stager) = new_bounded_stager("reader_local_retry", 1024 * 1024).await;
    let reads = Arc::new(AtomicUsize::new(0));
    let blob_end = Arc::new(AtomicU64::new(0));
    let accessor = Arc::new(FooterGuardAccessor {
        inner: MockFileAccessor::new("reader_local_retry"),
        blob_end: blob_end.clone(),
        reads: reads.clone(),
    });
    let manager = FsPuffinManager::new(stager, accessor);
    let file = "retry".to_string();
    let mut writer = manager.writer(&file).await.unwrap();
    put_blob("key", b"payload", None, &mut writer).await;
    writer.finish().await.unwrap();
    let reader = manager.reader(&file).await.unwrap();
    assert!(reader.metadata().await.is_err());
    blob_end.store(u64::MAX, Ordering::Relaxed);
    let metadata = reader.metadata().await.unwrap();
    blob_end.store(0, Ordering::Relaxed);
    reads.store(0, Ordering::Relaxed);
    assert!(Arc::ptr_eq(&metadata, &reader.metadata().await.unwrap()));
    reader.blob("key").await.unwrap();
    assert!(reader.blob("missing").await.is_err());
    assert_eq!(0, reads.load(Ordering::Relaxed));
}

#[tokio::test]
async fn test_reader_local_metadata_reuse_without_global_cache() {
    for blob_count in [64, 1024] {
        check_reader_local_metadata_reuse_without_global_cache(blob_count).await;
    }
}

#[tokio::test]
async fn test_blob_metadata_rejects_duplicate_keys() {
    use crate::file_format::writer::{AsyncWriter, Blob, PuffinFileWriter};
    use crate::puffin_manager::file_accessor::PuffinFileAccessor;

    let (_dir, stager) = new_bounded_stager("duplicate_blob_metadata", 1024).await;
    let accessor = Arc::new(MockFileAccessor::new("duplicate_blob_metadata"));
    let file = "duplicates".to_string();
    // External files can contain duplicate keys, unlike FsPuffinWriter output.
    let mut writer = PuffinFileWriter::new(accessor.writer(&file).await.unwrap());
    for payload in [b"first".as_slice(), b"second".as_slice()] {
        writer
            .add_blob(Blob {
                blob_type: "duplicate".to_string(),
                compressed_data: payload,
                compression_codec: None,
                properties: HashMap::from_iter([(
                    "test_key".to_string(),
                    "test_value".to_string(),
                )]),
            })
            .await
            .unwrap();
    }
    writer.finish().await.unwrap();
    drop(writer);
    let manager = FsPuffinManager::new(stager.clone(), accessor);
    let reader = manager.reader(&file).await.unwrap();
    let error = reader.blob_metadata("duplicate").await.unwrap_err();
    assert!(matches!(error, crate::error::Error::AmbiguousBlob { .. }));
    let error = reader
        .read_uncompressed_blobs(&["duplicate"], 100)
        .await
        .unwrap_err();
    assert!(matches!(error, crate::error::Error::AmbiguousBlob { .. }));
    assert!(reader.blob_metadata("missing").await.unwrap().is_none());
    let footer = reader.metadata().await.unwrap();
    let keys = footer.index_blob_keys();
    assert!(matches!(
        keys.get("duplicate"),
        Err(crate::error::Error::AmbiguousBlob { .. })
    ));
    assert!(keys.get("missing").unwrap().is_none());
    check_blob(&file, "duplicate", b"first", &stager, &reader, false).await;
}

/// Reads 1024 adjacent windows from one local Puffin file. Each variant reads the same
/// payloads in the same order. Rotate the order to distribute cache warm-up effects.
#[tokio::test]
#[ignore = "many-window Puffin lookup and range-read ablation"]
#[expect(clippy::print_stdout, reason = "Benchmark emits raw timings")]
async fn benchmark_many_window_blob_reads() {
    use crate::file_format::reader::AsyncReader;
    use crate::puffin_manager::file_accessor::PuffinFileAccessor;
    use std::time::Instant;

    const WINDOWS: usize = 1024;
    const SIZE: usize = 256;
    let (_dir, stager) = new_bounded_stager("window_reads", 1024 * 1024).await;
    let accessor = Arc::new(MockFileAccessor::new("window_reads"));
    let manager = FsPuffinManager::new(stager, accessor.clone());
    let file = "windows".to_string();
    let mut writer = manager.writer(&file).await.unwrap();
    let keys: Vec<_> = (0..WINDOWS).map(|w| format!("sketch.hll.{w}")).collect();
    for (i, key) in keys.iter().enumerate() {
        put_blob(key, &[i as u8; SIZE], None, &mut writer).await;
    }
    writer.finish().await.unwrap();
    for round in 0..5 {
        for variant in 0..4 {
            let mode = (round + variant) % 4;
            let reader = manager.reader(&file).await.unwrap();
            let footer = reader.metadata().await.unwrap();
            let start = Instant::now();
            let mut checksum = 0_u64;
            let index = (mode > 0).then(|| footer.index_blob_keys());
            let raw = accessor.reader(&file).await.unwrap();
            let mut shared = reader.puffin_reader().await.unwrap();
            let batch = if mode == 3 { 16 } else { 1 };
            for chunk in keys.chunks(batch) {
                if mode == 0 {
                    let meta = reader.blob_metadata(&chunk[0]).await.unwrap().unwrap();
                    let guard = reader.blob(&chunk[0]).await.unwrap();
                    let blob = guard.reader().await.unwrap();
                    checksum += u64::from(blob.read(0..meta.length as u64).await.unwrap()[0]);
                } else {
                    let index = index.as_ref().unwrap();
                    let first = index.get(&chunk[0]).unwrap().unwrap();
                    if mode == 1 {
                        let mut single = reader.puffin_reader().await.unwrap();
                        let blob = single.blob_reader(first).unwrap();
                        checksum += u64::from(blob.read(0..SIZE as u64).await.unwrap()[0]);
                    } else if mode == 2 {
                        let blob = shared.blob_reader(first).unwrap();
                        checksum += u64::from(blob.read(0..SIZE as u64).await.unwrap()[0]);
                    } else {
                        for (i, key) in chunk.iter().enumerate() {
                            let meta = index.get(key).unwrap().unwrap();
                            assert_eq!(meta.offset, first.offset + (i * SIZE) as i64);
                            assert_eq!(meta.length, SIZE as i64);
                        }
                        let offset = first.offset as u64;
                        let bytes = raw
                            .read(offset..offset + (SIZE * chunk.len()) as u64)
                            .await
                            .unwrap();
                        checksum += bytes
                            .as_chunks::<SIZE>()
                            .0
                            .iter()
                            .map(|b| u64::from(b[0]))
                            .sum::<u64>();
                    }
                }
            }
            assert_eq!(
                checksum,
                (0..WINDOWS).map(|i| u64::from(i as u8)).sum::<u64>()
            );
            println!(
                "round={round} mode={mode} elapsed_us={}",
                start.elapsed().as_micros()
            );
        }
    }
}

#[tokio::test]
async fn test_bounded_blob_batch() {
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

    let (_dir, stager) = new_bounded_stager("bounded_blob_batch", 1024 * 1024).await;
    let reads = Arc::new(AtomicUsize::new(0));
    let accessor = Arc::new(FooterGuardAccessor {
        inner: MockFileAccessor::new("bounded_blob_batch"),
        blob_end: Arc::new(AtomicU64::new(u64::MAX)),
        reads: reads.clone(),
    });
    let manager = FsPuffinManager::new(stager, accessor);
    let file = "batch".to_string();
    let mut writer = manager.writer(&file).await.unwrap();
    for (key, data, compression) in [
        ("a", b"first".as_slice(), None),
        ("b", b"second".as_slice(), None),
        (
            "compressed",
            b"compressed".as_slice(),
            Some(CompressionCodec::Zstd),
        ),
    ] {
        put_blob(key, data, compression, &mut writer).await;
    }
    writer.finish().await.unwrap();
    let reader = manager.reader(&file).await.unwrap();
    reader.metadata().await.unwrap();
    reads.store(0, Ordering::Relaxed);
    for (keys, budget) in [
        (vec!["a", "b"], 10),
        (vec!["a", "missing"], 100),
        (vec!["a", "compressed"], 100),
    ] {
        assert!(reader.read_uncompressed_blobs(&keys, budget).await.is_err());
        assert_eq!(reads.load(Ordering::Relaxed), 0);
    }
    assert!(
        reader
            .read_uncompressed_blobs(&[], 0)
            .await
            .unwrap()
            .is_empty()
    );
    let result = reader
        .read_uncompressed_blobs(&["b", "a", "a"], 16)
        .await
        .unwrap();
    let actual: Vec<_> = result
        .iter()
        .map(|(meta, bytes)| (meta.blob_type.as_str(), bytes.as_ref()))
        .collect();
    assert_eq!(
        actual,
        vec![
            ("b", b"second".as_slice()),
            ("a", b"first".as_slice()),
            ("a", b"first".as_slice())
        ]
    );
}
