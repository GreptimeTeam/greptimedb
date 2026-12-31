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

//! Owned outputs shared by immutable columnar artifacts.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use object_store::{Buffer, ObjectStore, Writer};
use snafu::{IntoError, ResultExt};

use crate::cache::file_cache::FileType;
use crate::cache::write_cache::{NarthexUpload, WriteCache};
use crate::error::{JoinSnafu, OpenDalSnafu, Result};
use crate::series_index::columnar::{invalid, require};
use crate::sst::{DEFAULT_WRITE_BUFFER_SIZE, DEFAULT_WRITE_CONCURRENCY};

/// Drop owns the live OpenDAL writer, including its private atomic-write temporary file.
pub(super) struct LiveFile {
    writer: Option<Writer>,
    store: ObjectStore,
    path: String,
}
impl Drop for LiveFile {
    fn drop(&mut self) {
        if let Some(mut writer) = self.writer.take() {
            let store = self.store.clone();
            let path = self.path.clone();
            common_runtime::spawn_compact(async move {
                if let Err(error) = writer.abort().await {
                    common_telemetry::warn!(error; "Aborting artifact output {path}");
                }
                if let Err(error) = store.delete(&path).await {
                    common_telemetry::warn!(error; "Deleting artifact output {path}");
                }
            });
        }
    }
}

pub(super) struct Outputs {
    pub(super) store: ObjectStore,
    pub(super) active: Option<LiveFile>,
    pub(super) paths: Vec<String>,
    pub(super) committed: bool,
    pub(crate) upload: Option<NarthexUpload>,
    pub(super) metrics: Option<Arc<PairWriteMetrics>>,
    #[cfg(feature = "enterprise")]
    pub(crate) remote: Option<Box<crate::cache::remote_write::RemoteParts>>,
}
impl Outputs {
    pub(crate) fn new(store: ObjectStore) -> Self {
        Self {
            store,
            active: None,
            paths: Vec::new(),
            committed: false,
            upload: None,
            metrics: None,
            #[cfg(feature = "enterprise")]
            remote: None,
        }
    }

    pub(super) async fn open(&mut self, path: String) -> Result<()> {
        let _timer = self.metrics.as_ref().map(|m| StageTimer::new(&m.open));
        require(self.active.is_none(), "artifact output already open")?;
        // Only the object-store path identifies a part, never its staging path.
        #[cfg(feature = "enterprise")]
        if let Some(remote) = &mut self.remote {
            remote.open(&path);
        }
        let path = if self.upload.is_some() {
            WriteCache::narthex_stage(&path)
        } else {
            path
        };
        self.paths.push(path.clone());
        let store = self.store.clone();
        // The task owns opening: cancellation drops the returned LiveFile and aborts it.
        self.active = Some(
            common_runtime::spawn_compact(async move {
                let writer = store
                    .writer_with(&path)
                    .chunk(DEFAULT_WRITE_BUFFER_SIZE.as_bytes() as usize)
                    .concurrent(DEFAULT_WRITE_CONCURRENCY)
                    .await
                    .context(OpenDalSnafu)?;
                Ok::<_, crate::error::Error>(LiveFile {
                    writer: Some(writer),
                    store,
                    path,
                })
            })
            .await
            .context(JoinSnafu)??,
        );
        Ok(())
    }
    pub(super) async fn write(&mut self, bytes: Buffer) -> Result<()> {
        let _timer = self.metrics.as_ref().map(|m| StageTimer::new(&m.write));
        #[cfg(feature = "enterprise")]
        if let Some(remote) = &self.remote {
            remote.write(&bytes);
        }
        self.active
            .as_mut()
            .and_then(|f| f.writer.as_mut())
            .ok_or_else(|| invalid("artifact output is not open"))?
            .write(bytes)
            .await
            .context(OpenDalSnafu)?;
        Ok(())
    }
    /// Closes the open output and uploads it when this output stages one.
    ///
    /// `expected_size` is the length the encoder announced for the part; the upload
    /// refuses a staged file of any other length.
    pub(super) async fn close(&mut self, kind: FileType, expected_size: u64) -> Result<()> {
        let _timer = self.metrics.as_ref().map(|m| StageTimer::new(&m.close));
        let file = self
            .active
            .as_mut()
            .ok_or_else(|| invalid("artifact output is not open"))?;
        file.writer
            .as_mut()
            .ok_or_else(|| invalid("artifact output is closed"))?
            .close()
            .await
            .context(OpenDalSnafu)?;
        file.writer = None;
        if let Some(upload) = &mut self.upload {
            let path = file.path.strip_prefix(WriteCache::NARTHEX_STAGE).unwrap();
            upload.upload_closed(path, kind, expected_size).await?;
        }
        self.active = None;
        Ok(())
    }
    pub(crate) async fn commit(&mut self) {
        if self.upload.is_some()
            && let Some(dir) = self
                .paths
                .last()
                .and_then(|p| crate::sst::location::parent_dir(p))
        {
            let _ = self.store.delete(dir).await;
        }
        self.committed = true;
    }

    pub(super) async fn cleanup(&mut self) -> Result<()> {
        #[cfg(feature = "enterprise")]
        self.remote.take();
        if let Some(upload) = &mut self.upload {
            upload.clean().await;
        }
        let mut first_error = None;
        if let Some(file) = self.active.as_mut()
            && let Some(writer) = file.writer.as_mut()
        {
            match writer.abort().await {
                Ok(()) => file.writer = None,
                Err(error) => first_error = Some(OpenDalSnafu.into_error(error)),
            }
        }
        self.active = None;
        for path in &self.paths {
            if let Err(error) = self.store.delete(path).await {
                first_error.get_or_insert_with(|| OpenDalSnafu.into_error(error));
            }
        }
        if first_error.is_none() {
            let dirs: std::collections::BTreeSet<_> = self
                .paths
                .iter()
                .filter_map(|path| crate::sst::location::parent_dir(path))
                .collect();
            for dir in dirs {
                if let Err(error) = self.store.delete(dir).await {
                    first_error.get_or_insert_with(|| OpenDalSnafu.into_error(error));
                }
            }
        }
        if let Some(error) = first_error {
            Err(error)
        } else {
            self.committed = true;
            Ok(())
        }
    }
}
impl Drop for Outputs {
    fn drop(&mut self) {
        if !self.committed {
            let mut owned = Self {
                store: self.store.clone(),
                active: self.active.take(),
                paths: std::mem::take(&mut self.paths),
                committed: true,
                upload: self.upload.take(),
                metrics: None,
                #[cfg(feature = "enterprise")]
                remote: None,
            };
            common_runtime::spawn_compact(async move {
                if let Err(error) = owned.cleanup().await {
                    common_telemetry::warn!(error; "Cleaning unpublished format artifact");
                }
            });
        }
    }
}

/// Inclusive wall times for a single FE sample/index pair. Sample appends
/// include nested series appends. Both writers include output I/O, so the
/// stage durations must not be added together to obtain the total.
#[derive(Default)]
pub(crate) struct PairWriteMetrics {
    samples: AtomicU64,
    series: AtomicU64,
    open: AtomicU64,
    write: AtomicU64,
    close: AtomicU64,
}

impl PairWriteMetrics {
    pub(crate) fn samples(&self) -> StageTimer<'_> {
        StageTimer::new(&self.samples)
    }

    pub(crate) fn series(&self) -> StageTimer<'_> {
        StageTimer::new(&self.series)
    }

    pub(crate) fn observe(&self, total: Duration) {
        use crate::metrics::NARTHEX_PAIR_STAGE_SECONDS;

        for (stage, nanos) in [
            ("samples", &self.samples),
            ("series", &self.series),
            ("open", &self.open),
            ("write", &self.write),
            ("close", &self.close),
        ] {
            let elapsed = Duration::from_nanos(nanos.load(Ordering::Relaxed));
            NARTHEX_PAIR_STAGE_SECONDS
                .with_label_values(&[stage])
                .observe(elapsed.as_secs_f64());
        }
        NARTHEX_PAIR_STAGE_SECONDS
            .with_label_values(&["total"])
            .observe(total.as_secs_f64());
    }
}

pub(crate) struct StageTimer<'a> {
    nanos: &'a AtomicU64,
    start: Instant,
}

impl<'a> StageTimer<'a> {
    fn new(nanos: &'a AtomicU64) -> Self {
        Self {
            nanos,
            start: Instant::now(),
        }
    }
}

impl Drop for StageTimer<'_> {
    fn drop(&mut self) {
        self.nanos
            .fetch_add(self.start.elapsed().as_nanos() as u64, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    #[tokio::test]
    async fn segmented_payload_crosses_chunk_boundary_in_order() {
        let store = ObjectStore::new(object_store::services::Memory::default()).unwrap();
        let mut outputs = Outputs::new(store.clone());
        let chunk = DEFAULT_WRITE_BUFFER_SIZE.as_bytes() as usize;
        outputs.open("series".to_string()).await.unwrap();
        outputs.write(vec![1].into()).await.unwrap();
        let columns = vec![
            Bytes::from(vec![2; chunk - 2]),
            Bytes::from_static(&[3, 4]),
            Bytes::from_static(&[5, 6]),
        ];
        outputs.write(Buffer::from(columns)).await.unwrap();
        outputs.write(vec![7].into()).await.unwrap();
        // No upload is staged here, so only the encoder length is reported.
        outputs
            .close(FileType::Series(0), (chunk + 4) as u64)
            .await
            .unwrap();
        outputs.commit().await;

        let bytes = store.read("series").await.unwrap().to_vec();
        assert_eq!(bytes[0], 1);
        assert!(bytes[1..chunk - 1].iter().all(|&b| b == 2));
        assert_eq!(&bytes[chunk - 1..], &[3, 4, 5, 6, 7]);
    }

    #[tokio::test]
    async fn pair_times_follow_the_writer_across_tasks() {
        let first = Arc::new(PairWriteMetrics::default());
        let other = PairWriteMetrics::default();
        let mut outputs =
            Outputs::new(ObjectStore::new(object_store::services::Memory::default()).unwrap());
        outputs.metrics = Some(first.clone());
        let _other_timer = other.samples();
        tokio::spawn(async move {
            outputs.open("series".into()).await.unwrap();
            outputs.write(vec![1].into()).await.unwrap();
            outputs.close(FileType::Series(0), 1).await.unwrap();
            outputs.commit().await;
        })
        .await
        .unwrap();
        assert!(first.open.load(Ordering::Relaxed) > 0);
        assert!(first.write.load(Ordering::Relaxed) > 0);
        assert!(first.close.load(Ordering::Relaxed) > 0);
        assert_eq!(first.samples.load(Ordering::Relaxed), 0);
        assert_eq!(other.write.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn samples_include_nested_series_time() {
        let pair = PairWriteMetrics::default();
        {
            let _samples = pair.samples();
            let _series = pair.series();
            std::thread::sleep(Duration::from_millis(1));
        }
        let series = pair.series.load(Ordering::Relaxed);
        assert!(series > 0);
        assert!(pair.samples.load(Ordering::Relaxed) >= series);
    }

    #[tokio::test]
    async fn failed_output_is_charged_before_propagating_the_error() {
        use crate::test_util::FailedWriter;
        use object_store::layers::mock::MockLayerBuilder;

        let layer = MockLayerBuilder::default()
            .writer_factory(Arc::new(|_, _, _| {
                Box::new(FailedWriter(object_store::ErrorKind::Unexpected))
            }))
            .build()
            .unwrap();
        let store = ObjectStore::new(object_store::services::Memory::default())
            .unwrap()
            .layer(layer);
        for fail_write in [true, false] {
            let metrics = Arc::new(PairWriteMetrics::default());
            let mut outputs = Outputs::new(store.clone());
            outputs.metrics = Some(metrics.clone());
            outputs.open(format!("series-{fail_write}")).await.unwrap();
            let result = if fail_write {
                outputs
                    .write(vec![0; DEFAULT_WRITE_BUFFER_SIZE.as_bytes() as usize + 1].into())
                    .await
            } else {
                outputs.close(FileType::Series(0), 0).await
            };
            assert!(result.is_err());
            let counter = if fail_write {
                &metrics.write
            } else {
                &metrics.close
            };
            assert!(counter.load(Ordering::Relaxed) > 0);
            outputs.cleanup().await.unwrap();
        }
    }

    #[tokio::test]
    async fn test_abort_removes_narthex_directory() {
        let root = common_test_util::temp_dir::create_temp_dir("narthex-abort");
        let store = ObjectStore::new(
            object_store::services::Fs::default().root(root.path().to_str().unwrap()),
        )
        .unwrap();
        let dir = crate::sst::location::narthex_series_index_dir(
            "region/",
            store_api::storage::FileId::random(),
        );
        let mut outputs = Outputs::new(store.clone());
        outputs.open(format!("{dir}part-0.series")).await.unwrap();
        outputs.write(vec![1, 2, 3].into()).await.unwrap();
        outputs.close(FileType::Series(0), 3).await.unwrap();
        assert!(root.path().join(&dir).is_dir());
        outputs.cleanup().await.unwrap();
        assert!(!root.path().join(&dir).exists());
    }
}
