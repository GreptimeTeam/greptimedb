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
use std::ops::Range;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use common_base::range_read::{Metadata, RangeReader};
use common_test_util::temp_dir::{TempDir, create_temp_dir};
use futures::io::Cursor;
use futures::{AsyncReadExt as _, AsyncWriteExt as _};

use super::*;
use crate::blob_metadata::{BlobMetadata, CompressionCodec};
use crate::file_format::MAGIC;
use crate::file_format::reader::PuffinFileReader;
use crate::file_format::writer::{AsyncWriter, Blob, PuffinFileWriter};
use crate::file_metadata::FileMetadata;
use crate::puffin_manager::file_accessor::{MockFileAccessor, PuffinFileAccessor};
use crate::puffin_manager::fs_puffin_manager::FsPuffinManager;
use crate::puffin_manager::stager::BoundedStager;
use crate::puffin_manager::{PuffinManager, PuffinReader, PuffinWriter, PutOptions};

type TestManager = FsPuffinManager<Arc<BoundedStager<String>>, Arc<MockFileAccessor>>;

async fn new_manager(prefix: &str) -> (TempDir, TestManager) {
    let staging_dir = create_temp_dir(prefix);
    let stager: Arc<BoundedStager<String>> = Arc::new(
        BoundedStager::new(staging_dir.path().to_path_buf(), 1024 * 1024, None, None)
            .await
            .unwrap(),
    );
    let accessor = Arc::new(MockFileAccessor::new(prefix));
    (staging_dir, FsPuffinManager::new(stager, accessor))
}

async fn write_raw_file(manager: &TestManager, handle: &str, bytes: &[u8]) {
    let handle = handle.to_string();
    let accessor: &MockFileAccessor = manager.file_accessor().as_ref();
    let mut writer = accessor.writer(&handle).await.unwrap();
    writer.write_all(bytes).await.unwrap();
    writer.close().await.unwrap();
}

fn encode_puffin(blobs: Vec<BlobMetadata>, data: &[u8]) -> Vec<u8> {
    let metadata = FileMetadata {
        blobs,
        properties: HashMap::new(),
    };
    let payload = serde_json::to_vec(&metadata).unwrap();
    let payload_size = i32::try_from(payload.len()).unwrap();
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&MAGIC);
    bytes.extend_from_slice(data);
    bytes.extend_from_slice(&MAGIC);
    bytes.extend_from_slice(&payload);
    bytes.extend_from_slice(&payload_size.to_le_bytes());
    bytes.extend_from_slice(&0u32.to_le_bytes());
    bytes.extend_from_slice(&MAGIC);
    bytes
}

async fn read_raw_blob(manager: &TestManager, handle: &str, blob: &BlobMetadata) -> Vec<u8> {
    let handle = handle.to_string();
    let accessor: &MockFileAccessor = manager.file_accessor().as_ref();
    let reader = accessor.reader(&handle).await.unwrap();
    let blob_reader = PuffinFileReader::new(reader).into_blob_reader(blob);
    let length = u64::try_from(blob.length).unwrap();
    blob_reader.read(0..length).await.unwrap().to_vec()
}

async fn read_blob_content(manager: &TestManager, handle: &str, key: &str) -> Vec<u8> {
    let handle = handle.to_string();
    let reader = manager.reader(&handle).await.unwrap();
    let blob = reader.blob(key).await.unwrap();
    let blob_reader = blob.reader().await.unwrap();
    let metadata = blob_reader.metadata().await.unwrap();
    blob_reader
        .read(0..metadata.content_length)
        .await
        .unwrap()
        .to_vec()
}

#[tokio::test]
async fn test_copy_blobs_from_preserves_raw_blobs_and_metadata() {
    let (_staging_dir, manager) = new_manager("copy_blobs_preserve").await;
    let source_handle = "source.puffin".to_string();
    let target_handle = "target.puffin".to_string();

    let accessor: &MockFileAccessor = manager.file_accessor().as_ref();
    let mut source_writer = PuffinFileWriter::new(accessor.writer(&source_handle).await.unwrap());
    let properties = HashMap::from([("source-key".to_string(), "source-value".to_string())]);
    let lz4_payload: &[u8] = b"raw lz4 bytes";
    let lz4_metadata = BlobMetadata {
        blob_type: "lz4-raw".to_string(),
        input_fields: vec![1, 2, 3],
        snapshot_id: 42,
        sequence_number: 7,
        offset: 0,
        length: lz4_payload.len() as i64,
        compression_codec: Some(CompressionCodec::Lz4),
        properties: properties.clone(),
    };
    source_writer
        .add_raw_blob(
            &lz4_metadata,
            lz4_payload.len() as u64,
            Cursor::new(lz4_payload),
        )
        .await
        .unwrap();
    let plain_payload: &[u8] = b"plain data";
    source_writer
        .add_blob(Blob {
            blob_type: "plain".to_string(),
            compressed_data: Cursor::new(plain_payload),
            compression_codec: None,
            properties: HashMap::from([("plain".to_string(), "yes".to_string())]),
        })
        .await
        .unwrap();
    source_writer.finish().await.unwrap();

    let source_reader = manager.reader(&source_handle).await.unwrap();
    let source_metadata = source_reader.metadata().await.unwrap();
    let expected_bytes = source_metadata
        .blobs
        .iter()
        .map(|blob| u64::try_from(blob.length).unwrap())
        .sum::<u64>();

    let mut target_writer = manager.writer(&target_handle).await.unwrap();
    let written = target_writer
        .copy_blobs_from(&source_handle, manager.file_accessor().as_ref())
        .await
        .unwrap();
    assert_eq!(written, expected_bytes);
    target_writer.finish().await.unwrap();

    let target_reader = manager.reader(&target_handle).await.unwrap();
    let target_metadata = target_reader.metadata().await.unwrap();
    assert_eq!(source_metadata.blobs.len(), 2);
    assert_eq!(target_metadata.blobs.len(), 2);
    for (source_blob, target_blob) in source_metadata.blobs.iter().zip(&target_metadata.blobs) {
        assert_eq!(source_blob.blob_type, target_blob.blob_type);
        assert_eq!(source_blob.input_fields, target_blob.input_fields);
        assert_eq!(source_blob.snapshot_id, target_blob.snapshot_id);
        assert_eq!(source_blob.sequence_number, target_blob.sequence_number);
        assert_eq!(source_blob.compression_codec, target_blob.compression_codec);
        assert_eq!(source_blob.properties, target_blob.properties);
        assert_eq!(source_blob.length, target_blob.length);
        assert_eq!(
            read_raw_blob(&manager, &source_handle, source_blob).await,
            read_raw_blob(&manager, &target_handle, target_blob).await
        );
    }
}

#[tokio::test]
async fn test_copy_blobs_from_skips_existing_keys_and_is_retry_safe() {
    let (_staging_dir, manager) = new_manager("copy_blobs_skip").await;
    let source_handle = "source.puffin".to_string();
    let target_handle = "target.puffin".to_string();
    let source_properties = HashMap::from([("from".to_string(), "source".to_string())]);

    let mut source_writer = manager.writer(&source_handle).await.unwrap();
    source_writer
        .put_blob(
            "shared",
            Cursor::new(b"old-shared".as_slice()),
            PutOptions::default(),
            source_properties.clone(),
        )
        .await
        .unwrap();
    source_writer
        .put_blob(
            "old-only",
            Cursor::new(b"old-only-data".as_slice()),
            PutOptions {
                compression: Some(CompressionCodec::Zstd),
            },
            source_properties.clone(),
        )
        .await
        .unwrap();
    source_writer.finish().await.unwrap();

    let source_reader = manager.reader(&source_handle).await.unwrap();
    let source_metadata = source_reader.metadata().await.unwrap();
    let old_only = source_metadata
        .blobs
        .iter()
        .find(|blob| blob.blob_type == "old-only")
        .unwrap()
        .clone();

    let mut target_writer = manager.writer(&target_handle).await.unwrap();
    target_writer
        .put_blob(
            "shared",
            Cursor::new(b"new-shared".as_slice()),
            PutOptions::default(),
            HashMap::new(),
        )
        .await
        .unwrap();
    target_writer
        .put_blob(
            "new-only",
            Cursor::new(b"new-only".as_slice()),
            PutOptions::default(),
            HashMap::new(),
        )
        .await
        .unwrap();

    let copied = target_writer
        .copy_blobs_from(&source_handle, manager.file_accessor().as_ref())
        .await
        .unwrap();
    assert_eq!(copied, u64::try_from(old_only.length).unwrap());

    let copied_again = target_writer
        .copy_blobs_from(&source_handle, manager.file_accessor().as_ref())
        .await
        .unwrap();
    assert_eq!(copied_again, 0);
    target_writer.finish().await.unwrap();

    let target_reader = manager.reader(&target_handle).await.unwrap();
    let target_metadata = target_reader.metadata().await.unwrap();
    let keys = target_metadata
        .blobs
        .iter()
        .map(|blob| blob.blob_type.as_str())
        .collect::<Vec<_>>();
    assert_eq!(keys, vec!["shared", "new-only", "old-only"]);

    let target_old_only = target_metadata
        .blobs
        .iter()
        .find(|blob| blob.blob_type == "old-only")
        .unwrap();
    assert_eq!(
        target_old_only.compression_codec,
        Some(CompressionCodec::Zstd)
    );
    assert_eq!(target_old_only.properties, source_properties);
    assert_eq!(target_old_only.length, old_only.length);
    assert_eq!(
        read_raw_blob(&manager, &target_handle, target_old_only).await,
        read_raw_blob(&manager, &source_handle, &old_only).await
    );
    assert_eq!(
        read_blob_content(&manager, &target_handle, "old-only").await,
        b"old-only-data".to_vec()
    );
    assert_eq!(
        read_blob_content(&manager, &target_handle, "shared").await,
        b"new-shared".to_vec()
    );
    assert_eq!(
        read_blob_content(&manager, &target_handle, "new-only").await,
        b"new-only".to_vec()
    );
}

#[tokio::test]
async fn test_copy_blobs_from_copies_first_source_duplicate() {
    let (_staging_dir, manager) = new_manager("copy_blobs_duplicate").await;
    let source_handle = "source.puffin".to_string();
    let target_handle = "target.puffin".to_string();

    let accessor: &MockFileAccessor = manager.file_accessor().as_ref();
    let mut source_writer = PuffinFileWriter::new(accessor.writer(&source_handle).await.unwrap());
    let payloads: [&[u8]; 2] = [b"first", b"second"];
    for payload in payloads {
        source_writer
            .add_blob(Blob {
                blob_type: "duplicate".to_string(),
                compressed_data: Cursor::new(payload),
                compression_codec: None,
                properties: HashMap::new(),
            })
            .await
            .unwrap();
    }
    source_writer.finish().await.unwrap();

    let mut target_writer = manager.writer(&target_handle).await.unwrap();
    let copied = target_writer
        .copy_blobs_from(&source_handle, manager.file_accessor().as_ref())
        .await
        .unwrap();
    assert_eq!(copied, b"first".len() as u64);
    target_writer.finish().await.unwrap();

    let target_reader = manager.reader(&target_handle).await.unwrap();
    let target_metadata = target_reader.metadata().await.unwrap();
    assert_eq!(target_metadata.blobs.len(), 1);
    assert_eq!(target_metadata.blobs[0].blob_type, "duplicate");
    assert_eq!(
        read_blob_content(&manager, &target_handle, "duplicate").await,
        b"first".to_vec()
    );
}

#[tokio::test]
async fn test_copy_blobs_from_rejects_invalid_source_ranges_and_fails_closed() {
    let (_staging_dir, manager) = new_manager("copy_blobs_invalid").await;
    let data = b"okdata";
    let blobs = vec![
        BlobMetadata {
            blob_type: "valid".to_string(),
            input_fields: Vec::new(),
            snapshot_id: 0,
            sequence_number: 0,
            offset: 4,
            length: data.len() as i64,
            compression_codec: None,
            properties: HashMap::new(),
        },
        BlobMetadata {
            blob_type: "invalid".to_string(),
            input_fields: Vec::new(),
            snapshot_id: 0,
            sequence_number: 0,
            offset: 4,
            length: data.len() as i64 + 1, // Overlaps the first byte of the footer.
            compression_codec: None,
            properties: HashMap::new(),
        },
    ];
    let bytes = encode_puffin(blobs, data);
    let source_handle = "invalid-source.puffin".to_string();
    write_raw_file(&manager, &source_handle, &bytes).await;

    let target_handle = "invalid-target.puffin".to_string();
    let mut target_writer = manager.writer(&target_handle).await.unwrap();
    let error = target_writer
        .copy_blobs_from(&source_handle, manager.file_accessor().as_ref())
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        crate::error::Error::InvalidBlobMetadata { .. }
    ));
    // The first blob was already written, so the writer must not finish.
    let finish_error = target_writer.finish().await.unwrap_err();
    assert!(matches!(
        finish_error,
        crate::error::Error::WriterFailed { .. }
    ));
    let reader = manager.reader(&target_handle).await.unwrap();
    assert!(reader.metadata().await.is_err());
}

#[tokio::test]
async fn test_add_raw_blob_length_mismatch_poisons_writer() {
    let mut output = Cursor::new(Vec::new());
    let mut writer = PuffinFileWriter::new(&mut output);
    let metadata = BlobMetadata {
        blob_type: "short".to_string(),
        input_fields: Vec::new(),
        snapshot_id: 0,
        sequence_number: 0,
        offset: 0,
        length: 10,
        compression_codec: None,
        properties: HashMap::new(),
    };
    let error = writer
        .add_raw_blob(&metadata, 10, Cursor::new(b"short".as_slice()))
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        crate::error::Error::UnexpectedBlobLength { .. }
    ));
    let finish_error = writer.finish().await.unwrap_err();
    assert!(matches!(
        finish_error,
        crate::error::Error::WriterFailed { .. }
    ));
}

#[derive(Clone, Copy)]
enum ReadBehavior {
    Exact,
    Overlong,
    Empty,
}

struct RecordingReader {
    data: Vec<u8>,
    reads: Arc<Mutex<Vec<Range<u64>>>>,
    behavior: ReadBehavior,
}

#[async_trait::async_trait]
impl RangeReader for RecordingReader {
    async fn metadata(&self) -> std::io::Result<Metadata> {
        Ok(Metadata {
            content_length: self.data.len() as u64,
        })
    }

    async fn read(&self, range: Range<u64>) -> std::io::Result<Bytes> {
        self.reads.lock().unwrap().push(range.clone());
        match self.behavior {
            ReadBehavior::Exact => {
                let start = usize::try_from(range.start).map_err(|_| {
                    std::io::Error::new(std::io::ErrorKind::InvalidInput, "range start")
                })?;
                let end = usize::try_from(range.end).map_err(|_| {
                    std::io::Error::new(std::io::ErrorKind::InvalidInput, "range end")
                })?;
                if start >= end || end > self.data.len() {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "range out of bounds",
                    ));
                }
                Ok(Bytes::copy_from_slice(&self.data[start..end]))
            }
            ReadBehavior::Overlong => Ok(Bytes::from(vec![1u8; 64])),
            ReadBehavior::Empty => Ok(Bytes::new()),
        }
    }
}

#[tokio::test]
async fn test_bounded_blob_reader_stays_inside_source_range() {
    let data: Vec<u8> = (0..100).collect();
    let reads = Arc::new(Mutex::new(Vec::new()));
    let reader = RecordingReader {
        data: data.clone(),
        reads: reads.clone(),
        behavior: ReadBehavior::Exact,
    };
    let mut blob = bounded_blob_reader(reader, 10, 30);
    let mut out = Vec::new();
    blob.read_to_end(&mut out).await.unwrap();
    assert_eq!(out, data[10..40].to_vec());
    let reads = reads.lock().unwrap();
    assert!(!reads.is_empty());
    for range in reads.iter() {
        assert!(range.start >= 10, "{range:?}");
        assert!(range.end <= 40, "{range:?}");
        assert!(range.start < range.end, "{range:?}");
    }
}

#[tokio::test]
async fn test_bounded_blob_reader_rejects_overlong_and_empty_reads() {
    let data = vec![0u8; 100];
    let reads = Arc::new(Mutex::new(Vec::new()));
    let reader = RecordingReader {
        data: data.clone(),
        reads: reads.clone(),
        behavior: ReadBehavior::Overlong,
    };
    let mut blob = bounded_blob_reader(reader, 10, 30);
    let mut out = Vec::new();
    let error = blob.read_to_end(&mut out).await.unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);

    let reader = RecordingReader {
        data,
        reads,
        behavior: ReadBehavior::Empty,
    };
    let mut blob = bounded_blob_reader(reader, 10, 30);
    let mut out = Vec::new();
    let error = blob.read_to_end(&mut out).await.unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof);
}
