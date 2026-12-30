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

#[cfg(test)]
mod tests;

use std::collections::{HashMap, HashSet};
use std::io;
use std::path::PathBuf;

use async_compression::futures::bufread::ZstdEncoder;
use async_trait::async_trait;
use common_base::range_read::RangeReader;
use futures::io::BufReader;
use futures::{AsyncRead, AsyncWrite, StreamExt, TryStreamExt};
use snafu::{ResultExt, ensure};
use tokio_util::compat::TokioAsyncReadCompatExt;
use uuid::Uuid;

use crate::blob_metadata::{BlobMetadata, CompressionCodec};
use crate::error::{
    DuplicateBlobSnafu, InvalidBlobMetadataSnafu, MetadataSnafu, OpenSnafu, ReadSnafu, Result,
    SerializeJsonSnafu, UnexpectedPuffinFileSizeSnafu, UnsupportedCompressionSnafu, WalkDirSnafu,
};
use crate::file_format::reader::PuffinFileFooterReader;
use crate::file_format::writer::{AsyncWriter, Blob, PuffinFileWriter};
use crate::file_format::{MAGIC_SIZE, MIN_FILE_SIZE};
use crate::puffin_manager::file_accessor::PuffinFileAccessor;
use crate::puffin_manager::fs_puffin_manager::dir_meta::{DirFileMetadata, DirMetadata};
use crate::puffin_manager::stager::Stager;
use crate::puffin_manager::{PuffinWriter, PutOptions};

/// Maximum bytes requested per source range read while copying a blob.
const MAX_BLOB_READ_SIZE: u64 = 8 * 1024 * 1024;

/// `FsPuffinWriter` is a `PuffinWriter` that writes blobs and directories to a puffin file.
pub struct FsPuffinWriter<S: Stager, W> {
    /// The name of the puffin file.
    handle: S::FileHandle,

    /// The stager.
    stager: S,

    /// The underlying `PuffinFileWriter`.
    puffin_file_writer: PuffinFileWriter<W>,

    /// Written blob keys.
    blob_keys: HashSet<String>,
}

impl<S: Stager, W> FsPuffinWriter<S, W> {
    pub(crate) fn new(handle: S::FileHandle, stager: S, writer: W) -> Self {
        Self {
            handle,
            stager,
            puffin_file_writer: PuffinFileWriter::new(writer),
            blob_keys: HashSet::new(),
        }
    }
}

#[async_trait]
impl<S, W> PuffinWriter for FsPuffinWriter<S, W>
where
    S: Stager,
    W: AsyncWrite + Unpin + Send,
{
    async fn put_blob<R>(
        &mut self,
        key: &str,
        raw_data: R,
        options: PutOptions,
        properties: HashMap<String, String>,
    ) -> Result<u64>
    where
        R: AsyncRead + Send,
    {
        self.puffin_file_writer.ensure_writable()?;
        ensure!(
            !self.blob_keys.contains(key),
            DuplicateBlobSnafu { blob: key }
        );

        let written_bytes = self
            .handle_compress(key.to_string(), raw_data, options.compression, properties)
            .await?;

        self.blob_keys.insert(key.to_string());
        Ok(written_bytes)
    }

    async fn put_dir(
        &mut self,
        key: &str,
        dir_path: PathBuf,
        options: PutOptions,
        properties: HashMap<String, String>,
    ) -> Result<u64> {
        self.puffin_file_writer.ensure_writable()?;
        ensure!(
            !self.blob_keys.contains(key),
            DuplicateBlobSnafu { blob: key }
        );

        // Walk the directory and add all files to the puffin file.
        let mut wd = async_walkdir::WalkDir::new(&dir_path).filter(|entry| async move {
            match entry.file_type().await {
                // Ignore directories.
                Ok(ft) if ft.is_dir() => async_walkdir::Filtering::Ignore,
                _ => async_walkdir::Filtering::Continue,
            }
        });

        let mut dir_size = 0;
        let mut written_bytes = 0;
        let mut files = vec![];
        while let Some(entry) = wd.next().await {
            let entry = entry.context(WalkDirSnafu)?;
            dir_size += entry.metadata().await.context(MetadataSnafu)?.len();

            let reader = tokio::fs::File::open(entry.path())
                .await
                .context(OpenSnafu)?
                .compat();

            let file_key = Uuid::new_v4().to_string();
            written_bytes += self
                .handle_compress(
                    file_key.clone(),
                    reader,
                    options.compression,
                    Default::default(),
                )
                .await?;

            let path = entry.path();
            let relative_path = path
                .strip_prefix(&dir_path)
                .expect("entry path is under dir path");

            let unified_rel_path = if cfg!(windows) {
                relative_path.to_string_lossy().replace('\\', "/")
            } else {
                relative_path.to_string_lossy().to_string()
            };

            files.push(DirFileMetadata {
                relative_path: unified_rel_path,
                key: file_key.clone(),
                blob_index: self.blob_keys.len(),
            });
            self.blob_keys.insert(file_key);
        }

        let dir_metadata = DirMetadata { files };
        let encoded = serde_json::to_vec(&dir_metadata).context(SerializeJsonSnafu)?;
        let dir_meta_blob = Blob {
            blob_type: key.to_string(),
            compressed_data: encoded.as_slice(),
            compression_codec: None,
            properties,
        };

        written_bytes += self.puffin_file_writer.add_blob(dir_meta_blob).await?;
        self.blob_keys.insert(key.to_string());

        // Move the directory into the stager.
        self.stager
            .put_dir(&self.handle, key, dir_path, dir_size)
            .await?;
        Ok(written_bytes)
    }

    fn set_footer_lz4_compressed(&mut self, lz4_compressed: bool) {
        self.puffin_file_writer
            .set_footer_lz4_compressed(lz4_compressed);
    }

    async fn finish(mut self) -> Result<u64> {
        let size = self.puffin_file_writer.finish().await?;
        Ok(size)
    }
}

impl<S, W> FsPuffinWriter<S, W>
where
    S: Stager,
    W: AsyncWrite + Unpin + Send,
{
    /// Copies every source blob whose key is not already in this writer.
    ///
    /// Blobs are streamed from `source_handle` as stored, so compression codecs are
    /// never decoded or re-encoded. Each source read stays within the footer
    /// `offset..offset + length` range. The copied footer entry preserves
    /// `compression_codec`, `properties`, `input_fields`, `snapshot_id` and
    /// `sequence_number`, while `offset` and `length` describe the new layout.
    ///
    /// Keys already written to this writer (including ones copied by a previous call)
    /// are skipped, so callers can write new blobs first and retry safely. The first
    /// occurrence wins when a source file repeats a key.
    ///
    /// Returns the number of bytes written. Any failure leaves this writer unusable,
    /// so [`PuffinWriter::finish`] cannot publish a partial copy.
    pub async fn copy_blobs_from<A>(
        &mut self,
        source_handle: &A::FileHandle,
        source: &A,
    ) -> Result<u64>
    where
        A: PuffinFileAccessor,
        A::Reader: 'static,
    {
        let result = self.copy_missing_blobs(source_handle, source).await;
        if let Err(error) = &result {
            self.puffin_file_writer
                .mark_failed(format!("failed to copy source blobs: {error}"));
        }
        result
    }

    async fn copy_missing_blobs<A>(
        &mut self,
        source_handle: &A::FileHandle,
        source: &A,
    ) -> Result<u64>
    where
        A: PuffinFileAccessor,
        A::Reader: 'static,
    {
        self.puffin_file_writer.ensure_writable()?;

        let source_reader = source.reader(source_handle).await?;
        let file_size = source_reader
            .metadata()
            .await
            .context(ReadSnafu)?
            .content_length;
        ensure!(
            file_size >= MIN_FILE_SIZE,
            UnexpectedPuffinFileSizeSnafu {
                min_file_size: MIN_FILE_SIZE,
                actual_file_size: file_size,
            }
        );
        let (metadata, data_end) = {
            let mut footer_reader = PuffinFileFooterReader::new(&source_reader, file_size);
            footer_reader.metadata_with_data_end().await?
        };

        let mut written_bytes = 0;
        for blob in &metadata.blobs {
            if self.blob_keys.contains(&blob.blob_type) {
                continue;
            }
            let key = blob.blob_type.clone();
            let (offset, length) = source_blob_range(blob, data_end)?;
            let reader = source.reader(source_handle).await?;
            let raw_data = bounded_blob_reader(reader, offset, length);
            let written = self
                .puffin_file_writer
                .add_raw_blob(blob, length, raw_data)
                .await?;
            written_bytes += written;
            self.blob_keys.insert(key);
        }
        Ok(written_bytes)
    }

    /// Compresses the raw data and writes it to the puffin file.
    async fn handle_compress(
        &mut self,
        key: String,
        raw_data: impl AsyncRead + Send,
        compression: Option<CompressionCodec>,
        properties: HashMap<String, String>,
    ) -> Result<u64> {
        match compression {
            Some(CompressionCodec::Lz4) => UnsupportedCompressionSnafu { codec: "lz4" }.fail(),
            Some(CompressionCodec::Zstd) => {
                let blob = Blob {
                    blob_type: key,
                    compressed_data: ZstdEncoder::new(BufReader::new(raw_data)),
                    compression_codec: compression,
                    properties,
                };
                self.puffin_file_writer.add_blob(blob).await
            }
            None => {
                let blob = Blob {
                    blob_type: key,
                    compressed_data: raw_data,
                    compression_codec: compression,
                    properties,
                };
                self.puffin_file_writer.add_blob(blob).await
            }
        }
    }
}

/// Validates a source blob's footer range before any raw read starts.
fn source_blob_range(metadata: &BlobMetadata, data_end: u64) -> Result<(u64, u64)> {
    let offset = match u64::try_from(metadata.offset) {
        Ok(offset) if offset >= MAGIC_SIZE => offset,
        _ => {
            return InvalidBlobMetadataSnafu {
                blob: metadata.blob_type.clone(),
                reason: format!(
                    "offset {} is before the blob region starting at {MAGIC_SIZE}",
                    metadata.offset
                ),
            }
            .fail();
        }
    };
    let length = match u64::try_from(metadata.length) {
        Ok(length) => length,
        Err(_) => {
            return InvalidBlobMetadataSnafu {
                blob: metadata.blob_type.clone(),
                reason: format!("negative length {}", metadata.length),
            }
            .fail();
        }
    };
    let Some(end) = offset.checked_add(length) else {
        return InvalidBlobMetadataSnafu {
            blob: metadata.blob_type.clone(),
            reason: format!("range at {offset} overflows with length {length}"),
        }
        .fail();
    };
    ensure!(
        end <= data_end,
        InvalidBlobMetadataSnafu {
            blob: metadata.blob_type.clone(),
            reason: format!("range {offset}..{end} exceeds the data region ending at {data_end}"),
        }
    );
    Ok((offset, length))
}

/// Copy stored bytes directly, keeping at most one range in flight.
fn bounded_blob_reader<R: RangeReader>(
    source: R,
    offset: u64,
    length: u64,
) -> impl AsyncRead + Send {
    let chunks = futures::stream::try_unfold(
        (source, offset, length),
        |(source, start, left)| async move {
            if left == 0 {
                return Ok(None);
            }
            let len = left.min(MAX_BLOB_READ_SIZE);
            let bytes = source.read(start..start + len).await?;
            let read = bytes.len() as u64;
            if read == 0 {
                return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
            }
            if read > len {
                return Err(io::Error::from(io::ErrorKind::InvalidData));
            }
            Ok(Some((bytes, (source, start + read, left - read))))
        },
    );
    Box::pin(chunks).into_async_read()
}
