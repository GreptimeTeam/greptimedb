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

//! Streaming destinations for one schema chunk of independent Parquet streams.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use object_store::{ObjectStore, Writer};
use snafu::{ResultExt, ensure};
use tokio::sync::{Mutex, OwnedSemaphorePermit};
use tokio_util::sync::CancellationToken;

use crate::error::{self, Result};
use crate::packed_snapshot::{ObjectKind, PACK_INDEX_FILE, PackIndex, PackObject, PackTable};

pub const WRITE_BYTES: usize = 8 * 1024 * 1024;
/// Upload chunk of local files, where a small chunk does not cost a request.
pub const FS_WRITE_BYTES: usize = 256 * 1024;
/// Upper bound of [`max_retained_bytes`] for every store.
pub const MAX_RETAINED_BYTES: usize = 3 * WRITE_BYTES;

/// One request owns this sink. Callers bound the tables that are open at once, since
/// each keeps up to [`max_retained_bytes`] until its append to the pack has ended.
pub type PackedWriterRef = Arc<PackedWriter>;

#[derive(Clone, Copy)]
struct UploadLimits {
    part: usize,
    object: u64,
}

impl UploadLimits {
    fn for_store(store: &ObjectStore) -> Result<Self> {
        let info = store.info();
        let caps = info.capability();
        let part = caps
            .write_multi_max_size()
            .unwrap_or(u64::MAX)
            .min(upload_chunk_bytes(store) as u64);
        ensure!(
            part > 0 && caps.write_multi_min_size().unwrap_or(0) <= part,
            error::ParquetWriterResourceSnafu {
                reason: "backend cannot accept bounded 8 MiB parts"
            }
        );
        // OpenDAL exposes part size but not part count. These are the limits of
        // its multipart implementations, including GCS's XML multipart writer.
        let parts = match info.scheme() {
            "s3" | "oss" | "gcs" => 10_000,
            "azblob" => 50_000,
            _ => u64::MAX,
        };
        let object = caps
            .write_total_max_size()
            .unwrap_or(u64::MAX)
            .min(parts.saturating_mul(part));
        Ok(Self {
            part: part as usize, // Bounded by upload_chunk_bytes above.
            object,
        })
    }
}

struct Upload {
    writer: Writer,
    store: ObjectStore,
    path: String,
    limits: UploadLimits,
    length: u64,
    conditional: bool,
    close_started: bool,
}

impl Upload {
    async fn open(store: &ObjectStore, path: String, limits: UploadLimits) -> Result<Self> {
        let conditional = store.info().capability().write_with_if_not_exists();
        if !conditional {
            ensure!(
                !store
                    .exists(&path)
                    .await
                    .context(error::ReadObjectSnafu { path: &path })?,
                error::InvalidPackedSnapshotSnafu {
                    reason: format!("output already exists: {path}")
                }
            );
        }
        let writer = store
            .writer_with(&path)
            .chunk(limits.part)
            .concurrent(1)
            .if_not_exists(conditional)
            .await
            .context(error::WriteObjectSnafu { path: &path })?;
        Ok(Self {
            writer,
            store: store.clone(),
            path,
            limits,
            length: 0,
            conditional,
            close_started: false,
        })
    }

    async fn write(&mut self, bytes: Bytes) -> Result<()> {
        ensure!(
            (bytes.len() as u64) <= self.limits.object.saturating_sub(self.length),
            error::ParquetWriterResourceSnafu {
                reason: "packed export object or multipart part-count limit exceeded"
            }
        );
        let length = self.length + bytes.len() as u64;
        let retained =
            upload_retained_bytes(&self.store, self.conditional, length, self.limits.part);
        for chunk in split_chunks(bytes, self.length, self.limits.part, retained) {
            self.writer
                .write(chunk)
                .await
                .context(error::WriteObjectSnafu { path: &self.path })?;
        }
        self.length = length;
        Ok(())
    }

    async fn write_json_array<T: serde::Serialize>(
        &mut self,
        values: &[T],
        token: &CancellationToken,
    ) -> Result<()> {
        self.write(Bytes::from_static(b"[")).await?;
        for (i, value) in values.iter().enumerate() {
            check_cancelled(Some(token))?;
            if i > 0 {
                self.write(Bytes::from_static(b",")).await?;
            }
            let bytes = serde_json::to_vec(value).map_err(|e| {
                error::InvalidPackedSnapshotSnafu {
                    reason: e.to_string(),
                }
                .build()
            })?;
            self.write(bytes.into()).await?;
        }
        self.write(Bytes::from_static(b"]")).await
    }

    async fn close(&mut self) -> Result<()> {
        self.close_started = true;
        self.writer
            .close()
            .await
            .context(error::WriteObjectSnafu { path: &self.path })?;
        Ok(())
    }

    async fn abort(mut self) -> Result<()> {
        let result = self.writer.abort().await;
        if !self.conditional
            && result.as_ref().is_err_and(|e| {
                e.kind() == object_store::ErrorKind::Unsupported
                    && (!self.close_started
                        || object_store::secure_fs::is_unsynced_overwrite_abort(e))
            })
        {
            let store = self.store.clone();
            let path = self.path.clone();
            drop(self);
            store
                .delete(&path)
                .await
                .context(error::WriteObjectSnafu { path })?;
        } else {
            result.context(error::WriteObjectSnafu { path: &self.path })?;
        }
        Ok(())
    }
}

struct PackState {
    pack: Option<Upload>,
    next_pack: usize,
}

/// Pack/index metadata is accounted separately from retained Arrow payloads.
pub struct PackedWriter {
    store: ObjectStore,
    limits: UploadLimits,
    /// When both locks are needed, [`Self::pack`] is always acquired before [`Self::index`].
    pack: Mutex<PackState>,
    index: Mutex<PackIndex>,
    /// Reserves the descriptor of the file in [`Self::pack`]. Fields drop in order, so it
    /// is released last.
    _file: Option<OwnedSemaphorePermit>,
}

impl PackedWriter {
    pub fn new(store: ObjectStore) -> Result<PackedWriterRef> {
        let limits = UploadLimits::for_store(&store)?;
        Ok(Self::with_limits(store, limits, None))
    }

    /// Like [`Self::new`], and holds `file` until the last reference to the pack is
    /// dropped. Tasks that outlive their request thus keep the permit for the file that
    /// they may still have open.
    pub fn with_file_permit(
        store: ObjectStore,
        file: OwnedSemaphorePermit,
    ) -> Result<PackedWriterRef> {
        let limits = UploadLimits::for_store(&store)?;
        Ok(Self::with_limits(store, limits, Some(file)))
    }

    fn with_limits(
        store: ObjectStore,
        limits: UploadLimits,
        file: Option<OwnedSemaphorePermit>,
    ) -> PackedWriterRef {
        Arc::new(Self {
            store,
            limits,
            pack: Mutex::new(PackState {
                pack: None,
                next_pack: 0,
            }),
            index: Mutex::new(PackIndex {
                version: 1,
                objects: vec![],
                tables: vec![],
            }),
            _file: file,
        })
    }

    async fn close_pack(&self, state: &mut PackState) -> Result<()> {
        if let Some(pack) = &mut state.pack {
            pack.close().await?;
            self.index.lock().await.objects.push(PackObject {
                path: pack.path.clone(),
                kind: ObjectKind::Pack,
                length: pack.length,
            });
            state.pack = None;
        }
        Ok(())
    }

    async fn append(
        &self,
        name: String,
        bytes: Bytes,
        rows: u64,
        token: Option<&CancellationToken>,
    ) -> Result<()> {
        let mut state = self.pack.lock().await;
        check_cancelled(token)?;
        if state
            .pack
            .as_ref()
            .is_some_and(|p| bytes.len() as u64 > self.limits.object.saturating_sub(p.length))
        {
            self.close_pack(&mut state).await?;
        }
        check_cancelled(token)?;
        if state.pack.is_none() {
            let path = format!("pack-{:06}.bin", state.next_pack);
            state.next_pack += 1;
            state.pack = Some(Upload::open(&self.store, path, self.limits).await?);
        }
        let pack = state.pack.as_mut().ok_or_else(|| {
            error::InvalidPackedSnapshotSnafu {
                reason: "missing pack writer",
            }
            .build()
        })?;
        let table = PackTable {
            table_name: name,
            object: pack.path.clone(),
            offset: pack.length,
            length: bytes.len() as u64,
            row_count: rows,
        };
        pack.write(bytes).await?;
        check_cancelled(token)?;
        self.index.lock().await.tables.push(table);
        Ok(())
    }

    /// Publish the index only after every data object has closed successfully.
    pub async fn finish(&self, token: &CancellationToken) -> Result<Vec<String>> {
        check_cancelled(Some(token))?;
        {
            let mut state = self.pack.lock().await;
            check_cancelled(Some(token))?;
            self.close_pack(&mut state).await?;
        }
        let mut index = self.index.lock().await;
        check_cancelled(Some(token))?;
        index
            .tables
            .sort_unstable_by(|a, b| a.table_name.cmp(&b.table_name));
        index.validate()?;
        let mut upload = Upload::open(&self.store, PACK_INDEX_FILE.into(), self.limits).await?;
        let result = async {
            upload
                .write(Bytes::from_static(b"{\"version\":1,\"objects\":"))
                .await?;
            upload.write_json_array(&index.objects, token).await?;
            upload.write(Bytes::from_static(b",\"tables\":")).await?;
            upload.write_json_array(&index.tables, token).await?;
            upload.write(Bytes::from_static(b"}")).await?;
            check_cancelled(Some(token))?;
            upload.close().await?;
            check_cancelled(Some(token))
        }
        .await;
        if let Err(error) = result {
            if let Err(secondary) = upload.abort().await {
                common_telemetry::warn!(secondary; "Failed to abort pack index");
            }
            return Err(error);
        }
        Ok(index
            .objects
            .iter()
            .map(|o| o.path.clone())
            .chain([PACK_INDEX_FILE.into()])
            .collect())
    }

    /// Returns the most encoded bytes that one open table of this pack retains, in its
    /// buffer or in the upload of a standalone object.
    pub fn max_retained_bytes(&self) -> usize {
        WRITE_BYTES.max(max_retained_bytes(&self.store))
    }

    /// Call only after all tables are finished or aborted.
    pub async fn abort(&self) -> Result<()> {
        let pack = self.pack.lock().await.pack.take();
        if let Some(pack) = pack {
            pack.abort().await?;
        }
        Ok(())
    }
}

/// Buffers a small stream, or spills its prefix and continues the same stream.
pub struct PackedTableWriter {
    shared: PackedWriterRef,
    name: String,
    path: String,
    buffer: Vec<u8>,
    ordinary: bool,
    standalone: Option<Upload>,
    written: Arc<AtomicU64>,
}

impl PackedTableWriter {
    /// The stream retains [`Self::buffered_bytes`] until finish/abort returns.
    pub fn new(shared: PackedWriterRef, name: String, id: u32, ordinary: bool) -> Self {
        Self {
            shared,
            name,
            path: format!("table-{id}.parquet"),
            buffer: Vec::new(),
            ordinary,
            standalone: None,
            written: Arc::default(),
        }
    }

    /// Adds the bytes this stream hands to the pack, buffered or uploaded, to `written`.
    pub fn with_written_bytes(mut self, written: Arc<AtomicU64>) -> Self {
        self.written = written;
        self
    }

    /// Parquet stream name, used as the object name when standalone and as an error label when packed.
    pub fn path(&self) -> &str {
        &self.path
    }

    /// Returns the encoded bytes this stream retains in memory until it finishes.
    pub fn buffered_bytes(&self) -> usize {
        match &self.standalone {
            Some(upload) => upload_retained_bytes(
                &upload.store,
                upload.conditional,
                upload.length,
                upload.limits.part,
            ),
            None => self.buffer.capacity(),
        }
    }

    /// Returns the most encoded bytes this stream retains from now on. Once it has an
    /// object of its own, this is only what the upload holds back.
    pub(crate) fn max_retained_bytes(&self) -> usize {
        match &self.standalone {
            Some(upload) => max_retained_bytes(&upload.store),
            None => self.shared.max_retained_bytes(),
        }
    }

    pub(crate) async fn write(&mut self, bytes: Bytes) -> Result<()> {
        let len = bytes.len() as u64;
        if self.standalone.is_none()
            && (self.ordinary || self.buffer.len().saturating_add(bytes.len()) > WRITE_BYTES)
        {
            self.standalone = Some(
                Upload::open(&self.shared.store, self.path.clone(), self.shared.limits).await?,
            );
        }
        if let Some(upload) = &mut self.standalone {
            if !self.buffer.is_empty() {
                upload
                    .write(std::mem::take(&mut self.buffer).into())
                    .await?;
            }
            upload.write(bytes).await?;
        } else {
            // Amortized growth could retain twice the bytes of every open table.
            self.buffer.reserve_exact(bytes.len());
            self.buffer.extend_from_slice(&bytes);
        }
        self.written.fetch_add(len, Ordering::Relaxed);
        Ok(())
    }

    pub(crate) async fn finish(
        &mut self,
        rows: u64,
        token: Option<&CancellationToken>,
    ) -> Result<()> {
        check_cancelled(token)?;
        if let Some(upload) = &mut self.standalone {
            upload.close().await?;
            let mut index = self.shared.index.lock().await;
            check_cancelled(token)?;
            index.objects.push(PackObject {
                path: self.path.clone(),
                kind: ObjectKind::Parquet,
                length: upload.length,
            });
            index.tables.push(PackTable {
                table_name: self.name.clone(),
                object: self.path.clone(),
                offset: 0,
                length: upload.length,
                row_count: rows,
            });
        } else {
            self.shared
                .append(
                    self.name.clone(),
                    // OpenDAL may retain each slice until the pack part fills.
                    // Release the buffer's spare capacity before queuing it.
                    Bytes::from(std::mem::take(&mut self.buffer).into_boxed_slice()),
                    rows,
                    token,
                )
                .await?;
        }
        Ok(())
    }

    pub(crate) async fn abort(&mut self) -> Result<()> {
        if let Some(upload) = self.standalone.take() {
            upload.abort().await?;
        }
        Ok(())
    }
}

/// Returns the size of the chunks in which a file is uploaded to `store`, unless the
/// store limits its parts to less.
pub(crate) fn upload_chunk_bytes(store: &ObjectStore) -> usize {
    let info = store.info();
    let min_part = info.capability().write_multi_min_size().unwrap_or(0);
    if info.scheme() == "fs" && min_part <= FS_WRITE_BYTES as u64 {
        FS_WRITE_BYTES
    } else {
        WRITE_BYTES
    }
}

/// Splits `bytes` after the first `written` bytes of an upload at `chunk_bytes`
/// boundaries.
///
/// Any proper slice that lies within the final `retained_bytes` tail that the store
/// writer may hold back in memory after this write is copied into its own buffer so a
/// retained chunk never pins a larger parent allocation.
pub(crate) fn split_chunks(
    bytes: Bytes,
    written: u64,
    chunk_bytes: usize,
    retained_bytes: usize,
) -> impl Iterator<Item = Bytes> {
    let mut start = 0;
    std::iter::from_fn(move || {
        if start == bytes.len() {
            return None;
        }
        let filled = ((written + start as u64) % chunk_bytes as u64) as usize;
        let end = bytes.len().min(start + chunk_bytes - filled);
        let chunk = bytes.slice(start..end);
        start = end;
        let is_held_back = bytes.len() - end < retained_bytes;
        if chunk.len() < bytes.len() && is_held_back {
            Some(Bytes::copy_from_slice(&chunk))
        } else {
            Some(chunk)
        }
    })
}

/// Returns the most encoded bytes that one open file retains on `store`, if it is
/// created conditionally where the store supports that.
pub fn max_retained_bytes(store: &ObjectStore) -> usize {
    let conditional = store.info().capability().write_with_if_not_exists();
    let long_upload = 2 * MAX_RETAINED_BYTES as u64;
    upload_retained_bytes(store, conditional, long_upload, upload_chunk_bytes(store))
}

/// Returns the bytes OpenDAL retains for an open upload of `length` bytes that
/// has a concurrency of one. It queues the last part until more bytes arrive,
/// and the backend holds back the parts before it: two for the resumable upload
/// that GCS uses for conditional writes, one for every other multipart writer.
///
/// This bound assumes a streaming/multipart export backend (such as `fs`, `s3`,
/// `gcs`, `azblob`, or `oss`); in-memory test backends like OpenDAL's `memory`
/// service buffer the entire object until `close` and are not bounded by this
/// estimate.
///
/// `secure_fs` reports the same scheme as OpenDAL's `fs`, so it is charged for a
/// held part although it only keeps the tail of its last write.
pub(crate) fn upload_retained_bytes(
    store: &ObjectStore,
    conditional: bool,
    length: u64,
    part: usize,
) -> usize {
    let part = part as u64;
    let queued = match length % part {
        0 => part,
        tail => tail,
    };
    let held = if conditional && store.info().scheme() == "gcs" {
        2 * part
    } else {
        part
    };
    length.min(queued + held) as usize
}

fn check_cancelled(token: Option<&CancellationToken>) -> Result<()> {
    ensure!(
        token.is_none_or(|t| !t.is_cancelled()),
        error::ParquetWriteCancelledSnafu
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use arrow::array::{ArrayRef, Int64Array, StringArray};
    use arrow::record_batch::RecordBatch;
    use futures::TryStreamExt;
    use object_store::layers::mock::{
        Metadata, MockLayerBuilder, MockWriterFactory, ObservedWriter, WriterObservations, oio,
    };
    use object_store::services;
    use object_store::test_util::{MockHttpServer, http_response};
    use parquet::arrow::ParquetRecordBatchStreamBuilder;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    use super::*;
    use crate::file_format::parquet::packed_reader::{PackReadWindows, PackedParquetReader};
    use crate::parquet_writer::{
        ParquetCreationPolicy, ParquetFileWriter, ParquetOutput, ParquetWriterLimits,
    };

    #[tokio::test]
    async fn independent_streams_empty_and_spilled_roundtrip() {
        let directory = common_test_util::temp_dir::create_temp_dir("packed-writer");
        let store = object_store::secure_fs::SecureFsRoot::open(directory.path())
            .unwrap()
            .build_operator();
        let observations = Arc::new(std::sync::Mutex::new(WriterObservations::default()));
        let factory: MockWriterFactory = Arc::new({
            let observations = observations.clone();
            move |_, _, writer| Box::new(ObservedWriter::new(writer, observations.clone()))
        });
        let store = store.layer(
            MockLayerBuilder::default()
                .writer_factory(factory)
                .build()
                .unwrap(),
        );
        let shared = PackedWriter::new(store.clone()).unwrap();
        let small = RecordBatch::try_from_iter([(
            "tag",
            Arc::new(StringArray::from(vec![Some(""), None, Some("value")])) as ArrayRef,
        )])
        .unwrap();
        let mut state = 17u64;
        let values = (0..600_000)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state as i64
            })
            .collect::<Vec<_>>();
        let random = Arc::new(Int64Array::from(values)) as ArrayRef;
        let large = RecordBatch::try_from_iter([("a", random.clone()), ("b", random)]).unwrap();
        let batches = [small.clone(), RecordBatch::new_empty(large.schema()), large];
        for (id, batch) in batches.iter().enumerate() {
            let sink =
                PackedTableWriter::new(shared.clone(), format!("table{id}"), id as u32, false);
            let mut writer = ParquetFileWriter::open_packed(
                batch.schema(),
                Some(ParquetWriterLimits {
                    row_group_rows: 8192,
                    flush_threshold_bytes: WRITE_BYTES,
                    max_row_groups: 4096,
                }),
                sink,
            )
            .unwrap();
            writer.write(batch.clone(), None).await.unwrap();
            writer.finish(None).await.unwrap();
        }
        let inventory = shared.finish(&CancellationToken::new()).await.unwrap();
        let index: PackIndex =
            serde_json::from_slice(&store.read(PACK_INDEX_FILE).await.unwrap().to_bytes()).unwrap();
        index
            .validate_membership(["table0", "table1", "table2"])
            .unwrap();
        assert_eq!(inventory.len(), 3);
        assert!(
            observations
                .lock()
                .unwrap()
                .write_sizes
                .iter()
                .all(|n| *n <= WRITE_BYTES)
        );
        assert_eq!(
            index
                .objects
                .iter()
                .filter(|o| o.kind == ObjectKind::Pack)
                .count(),
            1
        );
        assert!(
            index
                .objects
                .iter()
                .any(|o| o.kind == ObjectKind::Parquet && o.length > WRITE_BYTES as u64)
        );
        let windows = PackReadWindows::new(store.clone());
        for (entry, expected) in index.tables.iter().zip(batches) {
            let object = index
                .objects
                .iter()
                .find(|o| o.path == entry.object)
                .unwrap();
            let actual = if object.kind == ObjectKind::Pack {
                let reader = PackedParquetReader::new(
                    windows.clone(),
                    object.path.clone(),
                    object.length,
                    entry.offset,
                    entry.length,
                )
                .unwrap();
                ParquetRecordBatchStreamBuilder::new(reader)
                    .await
                    .unwrap()
                    .build()
                    .unwrap()
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap()
            } else {
                ParquetRecordBatchReaderBuilder::try_new(
                    store.read(&object.path).await.unwrap().to_bytes(),
                )
                .unwrap()
                .build()
                .unwrap()
                .collect::<std::result::Result<Vec<_>, _>>()
                .unwrap()
            };
            assert_eq!(entry.row_count, expected.num_rows() as u64);
            assert_eq!(
                arrow::compute::concat_batches(&expected.schema(), &actual).unwrap(),
                expected
            );
        }
    }

    #[tokio::test]
    async fn open_tables_retain_only_the_bytes_written() {
        let store = ObjectStore::new(object_store::services::Memory::default()).unwrap();
        let shared = PackedWriter::new(store).unwrap();
        let mut table = PackedTableWriter::new(shared, "t".into(), 0, false);
        assert_eq!(table.buffered_bytes(), 0);
        // Amortized growth would double the buffer on the second write.
        table.write(vec![0; 1000].into()).await.unwrap();
        table.write(vec![0; 1].into()).await.unwrap();
        assert_eq!(table.buffered_bytes(), 1001);
    }

    /// Counts the bytes of its allocation as live until the last reference drops.
    struct LiveBytes(Vec<u8>, Arc<AtomicU64>);

    impl LiveBytes {
        fn allocate(len: usize, live: &Arc<AtomicU64>) -> Bytes {
            live.fetch_add(len as u64, Ordering::SeqCst);
            Bytes::from_owner(Self(vec![0; len], live.clone()))
        }
    }

    impl AsRef<[u8]> for LiveBytes {
        fn as_ref(&self) -> &[u8] {
            &self.0
        }
    }

    impl Drop for LiveBytes {
        fn drop(&mut self) {
            self.1.fetch_sub(self.0.len() as u64, Ordering::SeqCst);
        }
    }

    /// Serves the multipart uploads of S3 and the resumable uploads of GCS.
    async fn upload_server() -> MockHttpServer {
        MockHttpServer::start(|head| {
            let header = |name: &str| {
                head.lines().find_map(|line| {
                    let (key, value) = line.split_once(':')?;
                    key.eq_ignore_ascii_case(name)
                        .then(|| value.trim().to_string())
                })
            };
            if head.starts_with("POST") && head.contains("uploadType=resumable") {
                let location = format!("http://{}/session", header("host").unwrap());
                http_response("200 OK", &[("location", location)], "")
            } else if let Some(range) = header("content-range") {
                let end = range.split(['-', '/']).nth(1).unwrap();
                let range = format!("bytes=0-{end}");
                http_response("308 Permanent Redirect", &[("range", range)], "")
            } else if head.starts_with("POST") {
                let body = "<InitiateMultipartUploadResult><UploadId>id</UploadId>\
                            </InitiateMultipartUploadResult>";
                http_response("200 OK", &[], body)
            } else {
                http_response("200 OK", &[("etag", "\"etag\"".into())], "")
            }
        })
        .await
    }

    #[tokio::test]
    async fn uploads_report_the_parts_their_backend_retains() {
        let server = upload_server().await;
        let endpoint = format!("http://127.0.0.1:{}", server.port);
        let directory = common_test_util::temp_dir::create_temp_dir("upload-retention");
        let gcs = ObjectStore::new(
            services::Gcs::default()
                .bucket("bucket")
                .endpoint(&endpoint)
                .skip_signature(),
        )
        .unwrap();
        let s3 = ObjectStore::new(
            services::S3::default()
                .bucket("bucket")
                .endpoint(&endpoint)
                .region("region")
                .skip_signature(),
        )
        .unwrap();
        let fs = ObjectStore::new(services::Fs::default().root(directory.path().to_str().unwrap()))
            .unwrap();
        let secure_directory = common_test_util::temp_dir::create_temp_dir("secure-retention");
        let secure_fs = object_store::secure_fs::SecureFsRoot::open(secure_directory.path())
            .unwrap()
            .build_operator();

        // Retained parts after 1, 2, 3, 4 and 5 written parts.
        for (name, store, part, creation, retained_parts) in [
            (
                "conditional gcs",
                &gcs,
                WRITE_BYTES,
                ParquetCreationPolicy::IfNotExists,
                [1, 2, 3, 3, 3],
            ),
            (
                "gcs",
                &gcs,
                WRITE_BYTES,
                ParquetCreationPolicy::Overwrite,
                [1, 2, 2, 2, 2],
            ),
            (
                "conditional s3",
                &s3,
                WRITE_BYTES,
                ParquetCreationPolicy::IfNotExists,
                [1, 2, 2, 2, 2],
            ),
            (
                "conditional fs",
                &fs,
                FS_WRITE_BYTES,
                ParquetCreationPolicy::IfNotExists,
                [1, 2, 2, 2, 2],
            ),
        ] {
            let live = Arc::new(AtomicU64::new(0));
            let mut output = ParquetOutput::open(store.clone(), "file", 1, creation)
                .await
                .unwrap();
            for parts in retained_parts {
                output
                    .write(LiveBytes::allocate(part, &live))
                    .await
                    .unwrap();
                let expected = parts * part;
                assert_eq!(output.buffered_bytes(), expected, "{name}");
                assert!(expected <= max_retained_bytes(store), "{name}");
                // The HTTP client may release a sent body after its response arrives.
                tokio::time::timeout(Duration::from_secs(10), async {
                    while live.load(Ordering::SeqCst) != expected as u64 {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                })
                .await
                .unwrap_or_else(|_| panic!("{name} retains {live:?}, not {expected}"));
            }
        }

        // Unaligned table-sized writes must detach held-back chunks on both local
        // stores and S3/GCS multipart stores so large parent allocations are freed.
        for (name, store, writes) in [
            ("fs", &fs, vec![100, WRITE_BYTES, WRITE_BYTES - 100, 1]),
            (
                "secure fs",
                &secure_fs,
                vec![100, WRITE_BYTES, WRITE_BYTES - 100, 1],
            ),
            (
                "conditional s3",
                &s3,
                vec![100, WRITE_BYTES + 100, 2 * WRITE_BYTES + 100],
            ),
            (
                "conditional gcs",
                &gcs,
                vec![100, WRITE_BYTES + 100, 3 * WRITE_BYTES + 100],
            ),
        ] {
            let live = Arc::new(AtomicU64::new(0));
            let creation = ParquetCreationPolicy::IfNotExists;
            let mut output = ParquetOutput::open(store.clone(), "large", 1, creation)
                .await
                .unwrap();
            let mut total = 0u64;
            for bytes in writes {
                total += bytes as u64;
                output
                    .write(LiveBytes::allocate(bytes, &live))
                    .await
                    .unwrap();
                assert!(
                    output.buffered_bytes() <= max_retained_bytes(store),
                    "{name}"
                );
                // Held-back chunks from any split write were copied out of their parent
                // LiveBytes allocation, so at most the small unsplit 100-byte write can
                // stay live after the HTTP client drops sent bodies.
                tokio::time::timeout(Duration::from_secs(10), async {
                    while live.load(Ordering::SeqCst) > 100 {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                })
                .await
                .unwrap_or_else(|_| {
                    panic!("{name} retains {} of {bytes}", live.load(Ordering::SeqCst))
                });
            }
            if name.ends_with("fs") {
                output.close(0, None).await.unwrap();
                let written = store.stat("large").await.unwrap().content_length();
                assert_eq!(written, total);
            }
        }

        for (store, object, packed) in [
            (&gcs, MAX_RETAINED_BYTES, MAX_RETAINED_BYTES),
            (&s3, 2 * WRITE_BYTES, 2 * WRITE_BYTES),
            (&fs, 2 * FS_WRITE_BYTES, WRITE_BYTES),
            (&secure_fs, 2 * FS_WRITE_BYTES, WRITE_BYTES),
        ] {
            assert_eq!(max_retained_bytes(store), object);
            let pack = PackedWriter::new(store.clone()).unwrap();
            assert_eq!(pack.max_retained_bytes(), packed);
        }
    }

    #[test]
    fn chunks_end_at_the_boundaries_of_the_upload() {
        let bytes = Bytes::from_iter(0..100u8);
        for (written, expected) in [
            (0, vec![32, 32, 32, 4]),
            (40, vec![24, 32, 32, 12]),
            (28, vec![4, 32, 32, 32]),
        ] {
            let chunks = split_chunks(bytes.clone(), written, 32, 64).collect::<Vec<_>>();
            let lengths = chunks.iter().map(Bytes::len).collect::<Vec<_>>();
            assert_eq!(lengths, expected);
            assert_eq!(chunks.concat(), bytes);
        }
        assert_eq!(split_chunks(Bytes::new(), 7, 32, 64).count(), 0);
    }

    #[tokio::test]
    async fn local_tables_retain_less_once_they_outgrow_the_pack() {
        let directory = common_test_util::temp_dir::create_temp_dir("packed-local");
        let store = object_store::secure_fs::SecureFsRoot::open(directory.path())
            .unwrap()
            .build_operator();
        let shared = PackedWriter::new(store.clone()).unwrap();
        let mut table = PackedTableWriter::new(shared, "t".into(), 0, false);
        // A table moves to an object of its own at the same size as on every store.
        table.write(vec![1; WRITE_BYTES].into()).await.unwrap();
        assert_eq!(table.buffered_bytes(), WRITE_BYTES);
        assert_eq!(table.max_retained_bytes(), WRITE_BYTES);
        assert!(!store.exists("table-0.parquet").await.unwrap());

        table.write(Bytes::from_static(b"x")).await.unwrap();
        assert_eq!(table.buffered_bytes(), FS_WRITE_BYTES + 1);
        assert_eq!(table.max_retained_bytes(), 2 * FS_WRITE_BYTES);
        table.finish(1, None).await.unwrap();
        let written = store.stat("table-0.parquet").await.unwrap();
        assert_eq!(written.content_length(), WRITE_BYTES as u64 + 1);
    }

    #[tokio::test]
    async fn spilled_tables_report_conditional_gcs_parts() {
        let server = upload_server().await;
        let store = ObjectStore::new(
            services::Gcs::default()
                .bucket("bucket")
                .endpoint(&format!("http://127.0.0.1:{}", server.port))
                .skip_signature(),
        )
        .unwrap();
        let shared = PackedWriter::new(store).unwrap();
        let mut table = PackedTableWriter::new(shared, "t".into(), 0, true);
        for parts in [1, 2, 3, 3] {
            table.write(vec![0; WRITE_BYTES].into()).await.unwrap();
            assert_eq!(table.buffered_bytes(), parts * WRITE_BYTES);
        }
    }

    #[tokio::test]
    async fn rolls_at_table_boundary_and_aborts_standalone_at_part_limit() {
        let directory = common_test_util::temp_dir::create_temp_dir("packed-limit");
        let observations = Arc::new(std::sync::Mutex::new(WriterObservations::default()));
        let factory: MockWriterFactory = Arc::new({
            let observations = observations.clone();
            move |_, _, writer| Box::new(ObservedWriter::new(writer, observations.clone()))
        });
        let store = object_store::secure_fs::SecureFsRoot::open(directory.path())
            .unwrap()
            .build_operator()
            .layer(
                MockLayerBuilder::default()
                    .writer_factory(factory)
                    .build()
                    .unwrap(),
            );
        // Two data parts per object; no oversized fixture is needed.
        let shared = PackedWriter::with_limits(
            store.clone(),
            UploadLimits {
                part: 512,
                object: 1024,
            },
            None,
        );
        for id in 0..3 {
            let mut table = PackedTableWriter::new(shared.clone(), format!("t{id}"), id, false);
            table.write(vec![id as u8; 600].into()).await.unwrap();
            table.finish(0, None).await.unwrap();
        }
        let mut table = PackedTableWriter::new(shared.clone(), "large".into(), 4, true);
        table.write(vec![0; 1024].into()).await.unwrap();
        assert!(matches!(
            table.write(Bytes::from_static(b"x")).await,
            Err(error::Error::ParquetWriterResource { .. })
        ));
        table.abort().await.unwrap();
        assert!(!store.exists("table-4.parquet").await.unwrap());
        shared.finish(&CancellationToken::new()).await.unwrap();
        let index: PackIndex =
            serde_json::from_slice(&store.read(PACK_INDEX_FILE).await.unwrap().to_bytes()).unwrap();
        assert_eq!(index.objects.len(), 3);
        assert!(
            index
                .tables
                .iter()
                .all(|t| t.offset == 0 && t.length == 600)
        );
        assert!(
            observations
                .lock()
                .unwrap()
                .write_sizes
                .iter()
                .all(|n| *n <= 512)
        );
    }

    struct FailClose(oio::Writer);
    impl oio::Write for FailClose {
        async fn write(&mut self, bytes: object_store::Buffer) -> object_store::Result<()> {
            self.0.write(bytes).await
        }
        async fn close(&mut self) -> object_store::Result<Metadata> {
            Err(object_store::Error::new(
                object_store::ErrorKind::Unexpected,
                "injected close failure",
            ))
        }
        async fn abort(&mut self) -> object_store::Result<()> {
            self.0.abort().await
        }
    }

    #[tokio::test]
    async fn ordinary_parquet_failure_and_cancellation_abort_shared_destination() {
        for cancel in [false, true] {
            let directory = common_test_util::temp_dir::create_temp_dir("packed-ordinary-failure");
            let store = object_store::secure_fs::SecureFsRoot::open(directory.path())
                .unwrap()
                .build_operator();
            let factory: MockWriterFactory = Arc::new(|_, _, writer| Box::new(FailClose(writer)));
            let store = store.layer(
                MockLayerBuilder::default()
                    .writer_factory(factory)
                    .build()
                    .unwrap(),
            );
            let shared = PackedWriter::new(store.clone()).unwrap();
            let packed = PackedTableWriter::new(shared.clone(), "audit".into(), 42, true);
            let batch = RecordBatch::try_from_iter([(
                "value",
                Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
            )])
            .unwrap();
            let mut writer = ParquetFileWriter::open_packed(batch.schema(), None, packed).unwrap();
            writer.write(batch, None).await.unwrap();
            let token = CancellationToken::new();
            if cancel {
                token.cancel();
            }
            let error = writer.finish(Some(&token)).await.unwrap_err();
            if cancel {
                assert!(matches!(error, error::Error::ParquetWriteCancelled { .. }));
            } else {
                assert!(matches!(
                    error,
                    error::Error::WriteObject { ref path, .. } if path == "table-42.parquet"
                ));
            }
            writer.abort().await.unwrap();
            assert!(!store.exists("table-42.parquet").await.unwrap());
            assert!(shared.index.lock().await.tables.is_empty());
            assert!(!store.exists(PACK_INDEX_FILE).await.unwrap());
        }
    }

    #[tokio::test]
    async fn close_failure_cancellation_and_collision_never_publish_index() {
        for failure in ["pack-000000.bin", PACK_INDEX_FILE, "cancel", "collision"] {
            let directory = common_test_util::temp_dir::create_temp_dir("packed-failure");
            let store = object_store::secure_fs::SecureFsRoot::open(directory.path())
                .unwrap()
                .build_operator();
            if failure == "collision" {
                store.write("pack-000000.bin", "winner").await.unwrap();
            }
            let factory: MockWriterFactory = Arc::new(move |path, _, writer| {
                if path.trim_start_matches('/') == failure {
                    Box::new(FailClose(writer))
                } else {
                    writer
                }
            });
            let store = store.layer(
                MockLayerBuilder::default()
                    .writer_factory(factory)
                    .build()
                    .unwrap(),
            );
            let shared = PackedWriter::new(store.clone()).unwrap();
            let mut table = PackedTableWriter::new(shared.clone(), "t".into(), 0, false);
            table.write(vec![0; 12].into()).await.unwrap();
            table.finish(0, None).await.unwrap();
            let token = CancellationToken::new();
            if failure == "cancel" {
                token.cancel();
            }
            assert!(shared.finish(&token).await.is_err());
            let _ = shared.abort().await;
            assert!(!store.exists(PACK_INDEX_FILE).await.unwrap());
            if failure == "collision" {
                assert_eq!(
                    store.read("pack-000000.bin").await.unwrap().to_bytes(),
                    Bytes::from_static(b"winner")
                );
            }
        }
    }

    #[derive(Clone, Copy, PartialEq)]
    enum CancelIndex {
        BeforeClose,
        AfterClose,
    }

    struct CancellingWriter {
        writer: ObservedWriter,
        token: CancellationToken,
        cancel: CancelIndex,
        arrays: usize,
    }

    impl oio::Write for CancellingWriter {
        async fn write(&mut self, bytes: object_store::Buffer) -> object_store::Result<()> {
            // The `tables` array is the second and last one, so its end follows the
            // last check before the one that guards the close.
            self.arrays += usize::from(bytes.to_bytes().as_ref() == b"]");
            if self.cancel == CancelIndex::BeforeClose && self.arrays == 2 {
                self.token.cancel();
            }
            self.writer.write(bytes).await
        }

        async fn close(&mut self) -> object_store::Result<Metadata> {
            let metadata = self.writer.close().await?;
            self.token.cancel();
            Ok(metadata)
        }

        async fn abort(&mut self) -> object_store::Result<()> {
            self.writer.abort().await
        }
    }

    #[tokio::test]
    async fn cancellation_around_index_close_removes_only_an_unpublished_index() {
        for cancel in [CancelIndex::BeforeClose, CancelIndex::AfterClose] {
            let directory = common_test_util::temp_dir::create_temp_dir("packed-index-cancel");
            let observations = Arc::new(std::sync::Mutex::new(WriterObservations::default()));
            let token = CancellationToken::new();
            let factory: MockWriterFactory = Arc::new({
                let observations = Arc::downgrade(&observations);
                let token = token.clone();
                move |path, _, writer| {
                    if path.trim_start_matches('/') != PACK_INDEX_FILE {
                        return writer;
                    }
                    Box::new(CancellingWriter {
                        writer: ObservedWriter::new(writer, observations.upgrade().unwrap()),
                        token: token.clone(),
                        cancel,
                        arrays: 0,
                    })
                }
            });
            let store = object_store::secure_fs::SecureFsRoot::open(directory.path())
                .unwrap()
                .build_operator()
                .layer(
                    MockLayerBuilder::default()
                        .writer_factory(factory)
                        .build()
                        .unwrap(),
                );
            // Parts of one byte submit the index while it is written.
            let limits = UploadLimits {
                part: 1,
                object: 1024,
            };
            let shared = PackedWriter::with_limits(store.clone(), limits, None);
            let mut table = PackedTableWriter::new(shared.clone(), "t".into(), 0, false);
            table.write(Bytes::from_static(&[7; 12])).await.unwrap();
            table.finish(1, None).await.unwrap();

            let error = shared.finish(&token).await.unwrap_err();
            assert!(
                matches!(error, error::Error::ParquetWriteCancelled { .. }),
                "{error:?}"
            );
            {
                let observations = observations.lock().unwrap();
                let calls = (observations.close_calls, observations.abort_calls);
                match cancel {
                    CancelIndex::BeforeClose => assert_eq!(calls, (0, 1)),
                    CancelIndex::AfterClose => assert_eq!(calls, (1, 0)),
                }
            }
            match cancel {
                CancelIndex::BeforeClose => assert!(!store.exists(PACK_INDEX_FILE).await.unwrap()),
                CancelIndex::AfterClose => {
                    let index = store.read(PACK_INDEX_FILE).await.unwrap().to_bytes();
                    let index: PackIndex = serde_json::from_slice(&index).unwrap();
                    index.validate_membership(["t"]).unwrap();
                }
            }

            // Neither the index writer nor a lock outlives the failed finish.
            assert_eq!(Arc::strong_count(&observations), 1);
            assert!(shared.index.try_lock().is_ok());
            shared.abort().await.unwrap();
            assert_eq!(
                store.read("pack-000000.bin").await.unwrap().to_bytes(),
                Bytes::from_static(&[7; 12])
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn upload_open_does_not_block_independent_table_writers() {
        for (paused_path, first_ordinary) in [("table-1.parquet", true), ("pack-000000.bin", false)]
        {
            let directory = common_test_util::temp_dir::create_temp_dir("packed-open-concurrency");
            let (started_tx, started_rx) = tokio::sync::oneshot::channel();
            let started_tx = std::sync::Mutex::new(Some(started_tx));
            let factory: MockWriterFactory = Arc::new(move |path, _, writer| {
                if path.trim_start_matches('/') != paused_path {
                    return writer;
                }
                let started = started_tx.lock().unwrap().take();
                if let Some(tx) = started {
                    // Dropping the sender also releases the writer if the test panics.
                    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
                    let _ = tx.send(release_tx);
                    let _ = release_rx.recv();
                }
                writer
            });
            let store = object_store::secure_fs::SecureFsRoot::open(directory.path())
                .unwrap()
                .build_operator()
                .layer(
                    MockLayerBuilder::default()
                        .writer_factory(factory)
                        .build()
                        .unwrap(),
                );
            let shared = PackedWriter::new(store.clone()).unwrap();

            let first = tokio::spawn({
                let shared = shared.clone();
                async move {
                    let mut writer =
                        PackedTableWriter::new(shared, "first".into(), 1, first_ordinary);
                    writer.write(Bytes::from_static(&[1; 12])).await.unwrap();
                    writer.finish(1, None).await.unwrap();
                }
            });
            let release = started_rx.await.unwrap();

            tokio::time::timeout(Duration::from_secs(5), async {
                let mut second = PackedTableWriter::new(shared.clone(), "second".into(), 2, true);
                second.write(Bytes::from_static(&[2; 12])).await.unwrap();
                second.finish(2, None).await.unwrap();

                if first_ordinary {
                    let mut third =
                        PackedTableWriter::new(shared.clone(), "third".into(), 3, false);
                    third.write(Bytes::from_static(&[3; 12])).await.unwrap();
                    third.finish(3, None).await.unwrap();
                }
            })
            .await
            .expect("independent table writers blocked on paused Upload::open");

            assert!(!first.is_finished());
            release.send(()).unwrap();
            first.await.unwrap();

            shared.finish(&CancellationToken::new()).await.unwrap();
            let index: PackIndex =
                serde_json::from_slice(&store.read(PACK_INDEX_FILE).await.unwrap().to_bytes())
                    .unwrap();
            if first_ordinary {
                index
                    .validate_membership(["first", "second", "third"])
                    .unwrap();
            } else {
                index.validate_membership(["first", "second"]).unwrap();
            }
        }
    }

    #[tokio::test]
    async fn cancelled_waiter_does_not_roll_active_pack() {
        let directory = common_test_util::temp_dir::create_temp_dir("packed-cancelled-waiter");
        let store = object_store::secure_fs::SecureFsRoot::open(directory.path())
            .unwrap()
            .build_operator();
        let shared = PackedWriter::with_limits(
            store.clone(),
            UploadLimits {
                part: 512,
                object: 1024,
            },
            None,
        );

        let mut t0 = PackedTableWriter::new(shared.clone(), "t0".into(), 0, false);
        t0.write(vec![0; 600].into()).await.unwrap();
        t0.finish(0, None).await.unwrap();

        let hold = shared.pack.lock().await;
        let mut cancelled = PackedTableWriter::new(shared.clone(), "cancelled".into(), 1, false);
        cancelled.write(vec![1; 600].into()).await.unwrap();
        let token = CancellationToken::new();
        let waiter = cancelled.finish(1, Some(&token));
        tokio::pin!(waiter);
        assert!(futures::poll!(&mut waiter).is_pending());

        token.cancel();
        drop(hold);
        assert!(matches!(
            waiter.await,
            Err(error::Error::ParquetWriteCancelled { .. })
        ));

        let mut t2 = PackedTableWriter::new(shared.clone(), "t2".into(), 2, false);
        t2.write(vec![2; 400].into()).await.unwrap();
        t2.finish(2, None).await.unwrap();

        shared.finish(&CancellationToken::new()).await.unwrap();
        let index: PackIndex =
            serde_json::from_slice(&store.read(PACK_INDEX_FILE).await.unwrap().to_bytes()).unwrap();
        assert_eq!(index.objects.len(), 1);
        assert_eq!(index.objects[0].length, 1000);
        index.validate_membership(["t0", "t2"]).unwrap();
    }
}
