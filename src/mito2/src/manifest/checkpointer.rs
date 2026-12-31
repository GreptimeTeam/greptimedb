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

use std::fmt::Debug;
use std::io::{self, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use common_runtime::JoinHandle;
use common_telemetry::{error, info, warn};
use snafu::ResultExt;
use store_api::storage::RegionId;
use store_api::{MIN_VERSION, ManifestVersion};
#[cfg(test)]
use tokio::sync::Notify;
use tokio::sync::watch;

use crate::error::{JoinSnafu, Result};
use crate::manifest::action::{RegionCheckpoint, RegionManifest};
use crate::manifest::manager::RegionManifestOptions;
use crate::manifest::storage::ManifestObjectStore;
use crate::metrics::MANIFEST_OP_ELAPSED;
use crate::schedule::{CancellableTaskState, RequestCancelResult};
#[cfg(test)]
use crate::test_util::Gate;

/// [`Checkpointer`] is responsible for doing checkpoint for a region, in an asynchronous way.
#[derive(Debug)]
pub(crate) struct Checkpointer {
    manifest_options: RegionManifestOptions,
    inner: Arc<Inner>,
    checkpoint_task: Option<CheckpointTask>,
    #[cfg(test)]
    pending_checkpoint_wait_started: Arc<Notify>,
}

/// A spawned checkpoint task and the signal that it has ended.
#[derive(Debug)]
struct CheckpointTask {
    handle: JoinHandle<()>,
    state: CancellableTaskState,
    /// Closes when the task ends, so that it can be awaited without borrowing the checkpointer.
    done: watch::Receiver<()>,
}

#[derive(Debug)]
struct Inner {
    region_id: RegionId,
    manifest_store: ManifestObjectStore,
    last_checkpoint_version: AtomicU64,
    /// While it is set, no checkpoint begins its publication. One that was being scheduled when it
    /// was set may still be prepared.
    paused: Arc<AtomicBool>,
    #[cfg(test)]
    before_publish: Arc<Gate>,
}

/// Poll every 64 KiB to stop long encodes promptly without locking the token on every field.
const CANCEL_CHECK_INTERVAL: usize = 64 * 1024;

struct CancellableCheckpointWriter<'a> {
    buffer: Vec<u8>,
    next_cancel_check_offset: usize,
    state: &'a CancellableTaskState,
}

impl Write for CancellableCheckpointWriter<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if self.buffer.len() >= self.next_cancel_check_offset {
            if self.state.is_cancelled() {
                return Err(io::Error::other("checkpoint cancelled"));
            }
            self.next_cancel_check_offset = self.buffer.len() + CANCEL_CHECK_INTERVAL;
        }
        self.buffer.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.buffer.flush()
    }
}

impl Inner {
    async fn do_checkpoint(&self, checkpoint: RegionCheckpoint, state: CancellableTaskState) {
        let _t = MANIFEST_OP_ELAPSED
            .with_label_values(&["checkpoint"])
            .start_timer();

        let region_id = self.region_id();
        let version = checkpoint.last_version();
        let storage = self.manifest_store.checkpoint_storage();
        let encoded = Self::encode_checkpoint(checkpoint, state.clone()).await;
        if state.is_cancelled() {
            return;
        }
        let bytes = match encoded {
            Ok(bytes) => bytes,
            Err(e) => {
                error!(e; "Failed to encode checkpoint for region {}", region_id);
                return;
            }
        };
        let checkpoint = match storage.prepare_checkpoint(version, bytes).await {
            Ok(prepared) => prepared,
            Err(e) => {
                error!(e; "Failed to prepare checkpoint for region {}", region_id);
                return;
            }
        };

        #[cfg(test)]
        self.before_publish.pass().await;
        // Recovery can find the checkpoint object by LIST even before `_last_checkpoint`
        // is written. From the first write through delta cleanup, staging must wait.
        // Reads the pause last, so that it also stops a checkpoint registered while it was set.
        if !state.mark_commit_started() || self.paused.load(Ordering::Acquire) {
            return;
        }
        if let Err(e) = storage.publish_checkpoint(checkpoint).await {
            error!(e; "Failed to save checkpoint for region {}", region_id);
            return;
        }

        // Advance the in-memory checkpoint version as soon as the checkpoint file
        // is durable. If the subsequent delta cleanup fails, the on-disk state is
        // still consistent (the `_last_checkpoint` metadata points at the new
        // checkpoint) and `maybe_do_checkpoint` must not re-checkpoint the same
        // range.
        self.last_checkpoint_version
            .store(version, Ordering::Relaxed);

        // Logical retention changes when the checkpoint is published, even if cleanup fails.
        self.manifest_store.retain_manifest_size_after(version);

        if let Err(e) = self.manifest_store.delete_until(version, true).await {
            warn!(e; "Failed to delete manifest actions until version {} for region {}, leftover files will be ignored on recovery", version, region_id);
        }

        info!(
            "Checkpoint for region {} success, version: {}",
            region_id, version
        );
    }

    async fn encode_checkpoint(
        checkpoint: RegionCheckpoint,
        state: CancellableTaskState,
    ) -> Result<Vec<u8>> {
        common_runtime::spawn_blocking_global(move || {
            let mut writer = CancellableCheckpointWriter {
                buffer: Vec::new(),
                next_cancel_check_offset: 0,
                state: &state,
            };
            checkpoint.encode_to(&mut writer)?;
            Ok(writer.buffer)
        })
        .await
        .context(JoinSnafu)?
    }

    fn region_id(&self) -> RegionId {
        self.region_id
    }
}

impl Checkpointer {
    pub(crate) fn new(
        region_id: RegionId,
        manifest_options: RegionManifestOptions,
        manifest_store: ManifestObjectStore,
        last_checkpoint_version: ManifestVersion,
    ) -> Self {
        Self {
            manifest_options,
            inner: Arc::new(Inner {
                region_id,
                manifest_store,
                last_checkpoint_version: AtomicU64::new(last_checkpoint_version),
                paused: Arc::default(),
                #[cfg(test)]
                before_publish: Arc::default(),
            }),
            checkpoint_task: None,
            #[cfg(test)]
            pending_checkpoint_wait_started: Arc::new(Notify::new()),
        }
    }

    /// Returns the flag that pauses checkpoints, for its owner to set.
    pub(crate) fn paused(&self) -> Arc<AtomicBool> {
        self.inner.paused.clone()
    }

    pub(crate) fn last_checkpoint_version(&self) -> ManifestVersion {
        self.inner.last_checkpoint_version.load(Ordering::Relaxed)
    }

    /// Update the `removed_files` field in the manifest by the options in `manifest_options`.
    /// This should be called before maybe do checkpoint to update the manifest.
    pub(crate) fn update_manifest_removed_files(
        &self,
        mut manifest: RegionManifest,
    ) -> Result<RegionManifest> {
        let opt = &self.manifest_options.remove_file_options;

        manifest.removed_files.evict_old_removed_files(opt)?;

        // TODO(discord9): consider also check object store to clear removed files that are already deleted? How costly it is?

        Ok(manifest)
    }

    /// Check if it's needed to do checkpoint for the region by the checkpoint distance.
    /// If needed, and there's no currently running checkpoint task, it will start a new checkpoint
    /// task running in the background.
    pub(crate) async fn maybe_do_checkpoint(&mut self, manifest: &RegionManifest) {
        if self
            .checkpoint_task
            .as_ref()
            .is_some_and(|task| !task.handle.is_finished())
        {
            return;
        }

        // Reap a completed task before checking whether to start the next one.
        // This keeps the handle as the single source of truth for task state.
        self.wait_for_pending_checkpoint().await;

        if self.manifest_options.checkpoint_distance == 0
            || self.inner.paused.load(Ordering::Acquire)
        {
            return;
        }

        let last_checkpoint_version = self.last_checkpoint_version();
        if manifest.manifest_version - last_checkpoint_version
            < self.manifest_options.checkpoint_distance
        {
            return;
        }

        let start_version = if last_checkpoint_version == 0 {
            // Checkpoint version can't be zero by implementation.
            // So last checkpoint version is zero means no last checkpoint.
            MIN_VERSION
        } else {
            last_checkpoint_version + 1
        };
        let end_version = manifest.manifest_version;
        info!(
            "Start doing checkpoint for region {}, compacted version: [{}, {}]",
            self.inner.region_id(),
            start_version,
            end_version,
        );

        let checkpoint = RegionCheckpoint {
            last_version: end_version,
            compacted_actions: (end_version - start_version + 1) as usize,
            checkpoint: Some(manifest.clone()),
        };
        self.do_checkpoint(checkpoint);
    }

    fn do_checkpoint(&mut self, checkpoint: RegionCheckpoint) {
        let inner = self.inner.clone();
        let (done_sender, done) = watch::channel(());
        let state = CancellableTaskState::new();
        let task_state = state.clone();
        let handle = common_runtime::spawn_global(async move {
            // The sender is dropped however the task ends, which closes the channel.
            let _done_sender = done_sender;
            inner.do_checkpoint(checkpoint, task_state).await;
        });
        self.checkpoint_task = Some(CheckpointTask {
            handle,
            state,
            done,
        });
    }

    /// Returns true if cancellation fenced off publication and cleanup.
    ///
    /// Keep the handle: a stop or the next checkpoint still needs to reap the task.
    pub(crate) fn try_cancel_before_publication(&self) -> bool {
        self.checkpoint_task
            .as_ref()
            .is_some_and(|task| task.state.request_cancel() != RequestCancelResult::TooLateToCancel)
    }

    /// Returns a future that resolves once the checkpoint task running now has ended.
    ///
    /// Unlike [Self::wait_for_pending_checkpoint], which borrows the checkpointer mutably and reaps
    /// the task handle, this does neither, so the caller can await the future without holding the
    /// manifest lock.
    pub(crate) fn pending_checkpoint_completion(&self) -> impl Future<Output = ()> + Send + use<> {
        let done = self.checkpoint_task.as_ref().map(|task| task.done.clone());
        let region_id = self.inner.region_id();
        #[cfg(test)]
        let wait_started = self.pending_checkpoint_wait_started.clone();
        async move {
            // The channel is closed once the task has ended.
            let Some(mut done) = done.filter(|receiver| receiver.has_changed().is_ok()) else {
                return;
            };
            #[cfg(test)]
            wait_started.notify_one();
            info!("Waiting for the pending checkpoint of region {}", region_id);
            // Nothing is ever sent, so this returns once the task drops the sender.
            let _ = done.changed().await;
        }
    }

    /// Waits for the current checkpoint task without removing its handle first.
    ///
    /// Keeping the handle in `self` while awaiting is important. If the caller is
    /// cancelled, another lifecycle transition can still wait for the same task.
    pub(crate) async fn wait_for_pending_checkpoint(&mut self) {
        let Some(task) = self.checkpoint_task.as_mut() else {
            return;
        };

        #[cfg(test)]
        self.pending_checkpoint_wait_started.notify_one();

        let result = (&mut task.handle).await;
        // There is no cancellation point between observing completion and
        // clearing the handle.
        self.checkpoint_task = None;

        if let Err(e) = result {
            warn!(e; "Failed to join checkpoint task for region {}", self.inner.region_id());
        }
    }

    #[cfg(test)]
    pub(crate) fn before_publish(&self) -> Arc<Gate> {
        self.inner.before_publish.clone()
    }

    #[cfg(test)]
    pub(crate) fn is_doing_checkpoint(&self) -> bool {
        self.checkpoint_task
            .as_ref()
            .is_some_and(|task| !task.handle.is_finished())
    }

    #[cfg(test)]
    pub(crate) fn abort_checkpoint_task(&self) {
        self.checkpoint_task
            .as_ref()
            .expect("checkpoint task must exist")
            .handle
            .abort();
    }

    #[cfg(test)]
    pub(crate) fn pending_checkpoint_wait_started(&self) -> Arc<Notify> {
        self.pending_checkpoint_wait_started.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_checkpoint_writer_cancels_at_next_interval() {
        let state = CancellableTaskState::new();
        let mut writer = CancellableCheckpointWriter {
            buffer: Vec::new(),
            next_cancel_check_offset: 0,
            state: &state,
        };
        // Start the encode with JSON whitespace so the next poll falls inside the object.
        writer
            .write_all(&[b' '; CANCEL_CHECK_INTERVAL - 1])
            .unwrap();
        assert_eq!(RequestCancelResult::CancelIssued, state.request_cancel());
        let checkpoint = RegionCheckpoint {
            last_version: 1,
            compacted_actions: 1,
            checkpoint: None,
        };
        assert!(checkpoint.encode_to(&mut writer).is_err());
        assert_eq!(CANCEL_CHECK_INTERVAL, writer.buffer.len());
        assert!(!state.mark_commit_started());
    }
}
