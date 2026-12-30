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

//! Streaming index updates for an asynchronous flush.
//!
//! A flush creates one [FlushIndexes] container and shares it with all of its SST writers.
//! Each SST starts an [IndexStream] that feeds flat batches to a background task, which only
//! updates the [Indexer]. Finishing and publishing the index stay in the existing background
//! index build task, so this module never creates a Puffin file.
//!
//! An unsealed stream cancels its background build. A sealed result that is never claimed is
//! aborted as well. In both cases the abort cleans only the indexer's own temporary state:
//! intermediate files are per-creator UUID directories, and the whole-SST intermediate cleanup
//! and write-cache atomic-file cleanup are disabled until a caller successfully claims the
//! indexer. That avoids deleting intermediate files of another build of the same SST file id.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use datatypes::arrow::record_batch::RecordBatch;
use store_api::metadata::RegionMetadataRef;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};

use crate::region::options::IndexOptions;
use crate::sst::file::RegionFileId;
use crate::sst::index::Indexer;
use crate::sst::index::intermediate::IntermediateManager;

const MAX_STREAM_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone, Debug, Default)]
pub(crate) struct FlushIndexes(Option<Arc<Inner>>);

#[derive(Debug)]
struct Inner {
    metadata: RegionMetadataRef,
    options: IndexOptions,
    slots: Arc<Semaphore>,
    entries: Mutex<HashMap<RegionFileId, Pending>>,
}

struct Pending {
    /// Only seal sends success. A closed sender means a partial file or overflow.
    seal: Option<oneshot::Sender<()>>,
    result: oneshot::Receiver<Prepared>,
}

/// Until the scheduler claims this SST another build could own its directory.
/// Abort only the creators' private intermediate files, never the entire SST.
struct Prepared {
    indexer: Option<Indexer>,
    slot: Option<OwnedSemaphorePermit>,
    intermediate: Option<IntermediateManager>,
    write_cache: bool,
}

impl std::fmt::Debug for Pending {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Pending").finish_non_exhaustive()
    }
}

impl Prepared {
    async fn abort(mut self) {
        if let Some(indexer) = self.indexer.take() {
            Self::cleanup(indexer).await;
        }
    }

    async fn cleanup(mut indexer: Indexer) {
        indexer.abort().await;
    }
}

impl Drop for Prepared {
    fn drop(&mut self) {
        if let Some(indexer) = self.indexer.take() {
            let slot = self.slot.take();
            common_runtime::spawn_global(async move {
                Self::cleanup(indexer).await;
                drop(slot);
            });
        }
    }
}

impl FlushIndexes {
    pub(crate) fn new(
        metadata: RegionMetadataRef,
        options: IndexOptions,
        slots: Arc<Semaphore>,
    ) -> Self {
        Self(Some(Arc::new(Inner {
            metadata,
            options,
            slots,
            entries: Mutex::default(),
        })))
    }

    /// Whether a flush owns this write, so its batches can stream to a background build.
    pub(crate) fn is_active(&self) -> bool {
        self.0.is_some()
    }

    pub(crate) fn start(&self, indexer: &mut Indexer) -> Option<IndexStream> {
        let inner = self.0.as_ref()?;
        if indexer.region_id != inner.metadata.region_id
            || indexer.physical_region_id != indexer.region_id
            || indexer.index_version != 0
            || !indexer.requires_row_scan()
            || indexer.check_success().is_err()
        {
            return None;
        }
        let slot = inner.slots.clone().try_acquire_owned().ok()?;
        let file = RegionFileId::new(indexer.physical_region_id, indexer.file_id);
        let mut prepared = Prepared {
            // update_flat itself can abort. Disable file-wide cleanup before
            // the very first update, not just when dropping an unclaimed result.
            intermediate: indexer.intermediate_manager.take(),
            write_cache: std::mem::take(&mut indexer.write_cache_enabled),
            indexer: Some(std::mem::take(indexer)),
            slot: Some(slot),
        };
        let (tx, mut rx) = mpsc::channel::<(RecordBatch, OwnedSemaphorePermit)>(64);
        let (seal, sealed) = oneshot::channel();
        let (result_tx, result) = oneshot::channel();
        common_runtime::spawn_global(async move {
            let indexer = prepared.indexer.as_mut().unwrap();
            while let Some((batch, _charge)) = rx.recv().await {
                if result_tx.is_closed() {
                    break;
                }
                indexer.update_flat(&batch).await;
                if indexer.check_success().is_err() {
                    break;
                }
            }
            if sealed.await.is_ok()
                && indexer.check_success().is_ok()
                && !indexer.is_empty()
                && indexer.discarded().is_empty()
            {
                if let Err(unclaimed) = result_tx.send(prepared) {
                    unclaimed.abort().await;
                }
            } else {
                prepared.abort().await;
            }
        });
        Some(IndexStream {
            inner: inner.clone(),
            file,
            tx: Some(tx),
            budget: Arc::new(Semaphore::new(MAX_STREAM_BYTES)),
            pending: Some(Pending {
                seal: Some(seal),
                result,
            }),
        })
    }

    /// A queued task must not retain the other files of the same flush.
    pub(crate) fn split_off(&self, file: RegionFileId) -> Self {
        let Some(inner) = &self.0 else {
            return Self::default();
        };
        let Some(pending) = inner.entries.lock().unwrap().remove(&file) else {
            return Self::default();
        };
        Self(Some(Arc::new(Inner {
            metadata: inner.metadata.clone(),
            options: inner.options.clone(),
            slots: inner.slots.clone(),
            entries: Mutex::new(HashMap::from([(file, pending)])),
        })))
    }

    pub(crate) async fn take(
        &self,
        file: RegionFileId,
        metadata: &RegionMetadataRef,
        options: &IndexOptions,
        version: u64,
    ) -> Option<Indexer> {
        let inner = self.0.as_ref()?;
        let pending = inner.entries.lock().unwrap().remove(&file)?;
        let mut prepared = pending.result.await.ok()?;
        if version != 0 || inner.metadata != *metadata || inner.options != *options {
            prepared.abort().await;
            return None;
        }
        let mut indexer = prepared.indexer.take()?;
        indexer.intermediate_manager = prepared.intermediate.take();
        indexer.write_cache_enabled = prepared.write_cache;
        Some(indexer)
    }
}

pub(crate) struct IndexStream {
    inner: Arc<Inner>,
    file: RegionFileId,
    tx: Option<mpsc::Sender<(RecordBatch, OwnedSemaphorePermit)>>,
    budget: Arc<Semaphore>,
    pending: Option<Pending>,
}

impl IndexStream {
    /// Never stall the SST writer. A missing batch invalidates the entire stream.
    pub(crate) fn push(&mut self, batch: &RecordBatch) {
        let Some(tx) = &self.tx else {
            return;
        };
        let charge = u32::try_from(batch.get_array_memory_size())
            .ok()
            .and_then(|bytes| self.budget.clone().try_acquire_many_owned(bytes).ok());
        if let Some(charge) = charge
            && tx.try_send((batch.clone(), charge)).is_ok()
        {
            return;
        }
        self.tx.take();
        self.pending.as_mut().unwrap().seal.take();
    }

    pub(crate) fn seal(mut self) {
        if let Some(seal) = self.pending.as_mut().unwrap().seal.take() {
            let _ = seal.send(());
        }
    }
}

impl Drop for IndexStream {
    fn drop(&mut self) {
        let mut pending = self.pending.take().unwrap();
        pending.seal.take();
        self.inner
            .entries
            .lock()
            .unwrap()
            .insert(self.file, pending);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use async_trait::async_trait;
    use common_error::ext::BoxedError;
    use datatypes::arrow::array::{ArrayRef, BinaryArray};
    use datatypes::arrow::datatypes::{DataType, Field, Schema};
    use datatypes::arrow::record_batch::RecordBatch;
    use store_api::metadata::RegionMetadataRef;
    use store_api::storage::FileId;
    use tokio::sync::Semaphore;

    use super::{FlushIndexes, MAX_STREAM_BYTES};
    use crate::read::Batch;
    use crate::region::options::IndexOptions;
    use crate::sst::file::RegionFileId;
    use crate::sst::index::Indexer;
    use crate::sst::index::handler::IndexCreator;
    use crate::sst::index::intermediate::IntermediateManager;
    use crate::sst::index::kind::IndexKind;
    use crate::sst::index::puffin_manager::SstPuffinWriter;
    use crate::sst::index::{CompletedEntry, TYPE_INVERTED_INDEX};
    use crate::test_util::memtable_util::metadata_for_test;
    use crate::test_util::sst_util::new_record_batch_by_range;

    struct TestCreator {
        updated: Arc<Mutex<Vec<usize>>>,
        aborts: Arc<AtomicUsize>,
        abort_started: Option<Arc<AtomicBool>>,
        abort_gate: Option<Arc<Semaphore>>,
    }

    impl TestCreator {
        fn new(updated: Arc<Mutex<Vec<usize>>>, aborts: Arc<AtomicUsize>) -> Self {
            Self {
                updated,
                aborts,
                abort_started: None,
                abort_gate: None,
            }
        }

        fn with_abort_gate(mut self, started: Arc<AtomicBool>, gate: Arc<Semaphore>) -> Self {
            self.abort_started = Some(started);
            self.abort_gate = Some(gate);
            self
        }
    }

    #[async_trait]
    impl IndexCreator for TestCreator {
        async fn update(&mut self, _batch: &mut Batch) -> Result<(), BoxedError> {
            Ok(())
        }

        async fn update_flat(&mut self, batch: &RecordBatch) -> Result<(), BoxedError> {
            self.updated.lock().unwrap().push(batch.num_rows());
            Ok(())
        }

        async fn finish(
            &mut self,
            _writer: &mut SstPuffinWriter,
        ) -> Result<Vec<CompletedEntry>, BoxedError> {
            Ok(Vec::new())
        }

        async fn abort(&mut self) -> Result<(), BoxedError> {
            if let Some(started) = &self.abort_started {
                started.store(true, Ordering::SeqCst);
            }
            if let Some(gate) = &self.abort_gate {
                gate.acquire().await.unwrap().forget();
            }
            self.aborts.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        fn memory_usage(&self) -> usize {
            0
        }
    }

    fn test_indexer(
        metadata: &RegionMetadataRef,
        file_id: FileId,
        creator: TestCreator,
    ) -> Indexer {
        let mut indexer = Indexer {
            file_id,
            region_id: metadata.region_id,
            physical_region_id: metadata.region_id,
            index_version: 0,
            write_cache_enabled: true,
            ..Default::default()
        };
        indexer.push_creator(
            vec![IndexKind::Inverted],
            Box::new(creator),
            None,
            TYPE_INVERTED_INDEX,
        );
        indexer
    }

    fn seal_one(
        indexes: &FlushIndexes,
        metadata: &RegionMetadataRef,
        aborts: &Arc<AtomicUsize>,
    ) -> RegionFileId {
        let file_id = FileId::random();
        let creator = TestCreator::new(Arc::new(Mutex::new(Vec::new())), aborts.clone());
        let mut stream = indexes
            .start(&mut test_indexer(metadata, file_id, creator))
            .expect("start stream");
        stream.push(&new_record_batch_by_range(&["a", "b"], 0, 1));
        stream.seal();
        RegionFileId::new(metadata.region_id, file_id)
    }

    fn huge_batch() -> RecordBatch {
        let payload = vec![0u8; MAX_STREAM_BYTES + 1];
        let schema = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Binary,
            false,
        )]));
        let column: ArrayRef = Arc::new(BinaryArray::from_iter_values([payload.as_slice()]));
        RecordBatch::try_new(schema, vec![column]).unwrap()
    }

    #[tokio::test]
    async fn test_stream_updates_in_order_and_slot_follows_unclaimed_result() {
        let metadata = metadata_for_test();
        let options = IndexOptions::default();
        let slots = Arc::new(Semaphore::new(1));
        let indexes = FlushIndexes::new(metadata.clone(), options.clone(), slots.clone());
        let updated = Arc::new(Mutex::new(Vec::new()));
        let aborts = Arc::new(AtomicUsize::new(0));

        let dir = common_test_util::temp_dir::create_temp_dir("index_stream");
        let manager = IntermediateManager::init_fs(dir.path().to_string_lossy())
            .await
            .unwrap();
        let file_id = FileId::random();
        let mut indexer = test_indexer(
            &metadata,
            file_id,
            TestCreator::new(updated.clone(), aborts.clone()),
        );
        indexer.intermediate_manager = Some(manager);

        let mut stream = indexes.start(&mut indexer).expect("slot available");
        stream.push(&new_record_batch_by_range(&["a", "b"], 0, 2));
        stream.push(&new_record_batch_by_range(&["a", "b"], 0, 3));
        stream.seal();

        // The result is unclaimed, so its slot stays held.
        let mut other = test_indexer(
            &metadata,
            FileId::random(),
            TestCreator::new(Arc::new(Mutex::new(Vec::new())), aborts.clone()),
        );
        assert!(indexes.start(&mut other).is_none());

        let file = RegionFileId::new(metadata.region_id, file_id);
        let indexer = indexes
            .take(file, &metadata, &options, 0)
            .await
            .expect("claimed streamed indexer");
        assert_eq!(*updated.lock().unwrap(), vec![2, 3]);
        assert_eq!(aborts.load(Ordering::SeqCst), 0);
        assert!(indexer.intermediate_manager.is_some());
        assert!(indexer.write_cache_enabled);
        assert_eq!(slots.available_permits(), 1);

        // A claimed indexer still follows the original finish path.
        let mut indexer = indexer;
        let output = indexer.finish().await;
        assert_eq!(output.file_size, 0);
    }

    #[tokio::test]
    async fn test_take_strict_checks_abort_before_fallback() {
        let metadata = metadata_for_test();
        let options = IndexOptions::default();
        let aborts = Arc::new(AtomicUsize::new(0));

        let disabled = FlushIndexes::default();
        let file_id = FileId::random();
        let mut indexer = test_indexer(
            &metadata,
            file_id,
            TestCreator::new(Arc::default(), aborts.clone()),
        );
        assert!(disabled.start(&mut indexer).is_none());

        let indexes = FlushIndexes::new(
            metadata.clone(),
            options.clone(),
            Arc::new(Semaphore::new(4)),
        );
        let mut wrong_metadata = (*metadata).clone();
        wrong_metadata.schema_version += 1;
        let wrong_metadata = Arc::new(wrong_metadata);
        let mut wrong_options = options.clone();
        wrong_options.inverted_index.segment_row_count += 1;

        let file = seal_one(&indexes, &metadata, &aborts);
        assert!(indexes.take(file, &metadata, &options, 1).await.is_none());

        let file = seal_one(&indexes, &metadata, &aborts);
        assert!(
            indexes
                .take(file, &wrong_metadata, &options, 0)
                .await
                .is_none()
        );

        let file = seal_one(&indexes, &metadata, &aborts);
        assert!(
            indexes
                .take(file, &metadata, &wrong_options, 0)
                .await
                .is_none()
        );

        assert_eq!(aborts.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn test_push_over_limit_abandons_whole_sst() {
        let metadata = metadata_for_test();
        let options = IndexOptions::default();
        let indexes = FlushIndexes::new(
            metadata.clone(),
            options.clone(),
            Arc::new(Semaphore::new(1)),
        );
        let updated = Arc::new(Mutex::new(Vec::new()));
        let aborts = Arc::new(AtomicUsize::new(0));
        let file_id = FileId::random();

        let mut stream = indexes
            .start(&mut test_indexer(
                &metadata,
                file_id,
                TestCreator::new(updated.clone(), aborts.clone()),
            ))
            .expect("start stream");
        stream.push(&new_record_batch_by_range(&["a", "b"], 0, 2));
        let huge = huge_batch();
        assert!(huge.get_array_memory_size() > MAX_STREAM_BYTES);
        stream.push(&huge);
        // Pushes after the limit are ignored; the whole SST is abandoned.
        stream.push(&new_record_batch_by_range(&["a", "b"], 0, 1));
        stream.seal();

        let file = RegionFileId::new(metadata.region_id, file_id);
        assert!(indexes.take(file, &metadata, &options, 0).await.is_none());
        assert_eq!(aborts.load(Ordering::SeqCst), 1);
        assert!(updated.lock().unwrap().iter().all(|&rows| rows == 2));
    }

    #[tokio::test]
    async fn test_dropped_stream_and_unclaimed_result_abort_before_rescan() {
        let metadata = metadata_for_test();
        let options = IndexOptions::default();
        let slots = Arc::new(Semaphore::new(1));
        let indexes = FlushIndexes::new(metadata.clone(), options.clone(), slots.clone());
        let aborts = Arc::new(AtomicUsize::new(0));
        let abort_started = Arc::new(AtomicBool::new(false));
        let abort_gate = Arc::new(Semaphore::new(0));
        let file_id = FileId::random();
        let creator = TestCreator::new(Arc::new(Mutex::new(Vec::new())), aborts.clone())
            .with_abort_gate(abort_started.clone(), abort_gate.clone());

        let stream = indexes
            .start(&mut test_indexer(&metadata, file_id, creator))
            .expect("start stream");
        drop(stream);

        let file = RegionFileId::new(metadata.region_id, file_id);
        let take = tokio::spawn({
            let indexes = indexes.clone();
            let metadata = metadata.clone();
            let options = options.clone();
            async move { indexes.take(file, &metadata, &options, 0).await.is_some() }
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            while !abort_started.load(Ordering::SeqCst) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("abort started");

        assert!(
            !take.is_finished(),
            "take must wait for the abort to finish before a rescan"
        );
        abort_gate.add_permits(1);
        assert!(!take.await.unwrap());
        assert_eq!(aborts.load(Ordering::SeqCst), 1);
        assert_eq!(slots.available_permits(), 1);

        // Dropping the last result receiver of an unclaimed sealed stream aborts it.
        let unclaimed = FlushIndexes::new(metadata.clone(), options.clone(), slots.clone());
        let aborts = Arc::new(AtomicUsize::new(0));
        let file_id = FileId::random();
        let mut stream = unclaimed
            .start(&mut test_indexer(
                &metadata,
                file_id,
                TestCreator::new(Arc::new(Mutex::new(Vec::new())), aborts.clone()),
            ))
            .expect("start unclaimed stream");
        stream.push(&new_record_batch_by_range(&["a", "b"], 0, 1));
        stream.seal();
        let task = unclaimed.split_off(RegionFileId::new(metadata.region_id, file_id));
        drop(task);
        tokio::time::timeout(Duration::from_secs(5), async {
            while aborts.load(Ordering::SeqCst) == 0 || slots.available_permits() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("unclaimed result aborted on drop");
        assert_eq!(aborts.load(Ordering::SeqCst), 1);
    }
}
