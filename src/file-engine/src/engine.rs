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

use std::any::Any;
use std::collections::HashMap;
use std::sync::{Arc, Mutex as StdMutex, RwLock};
use std::time::Instant;

use api::region::RegionResponse;
use async_trait::async_trait;
use common_catalog::consts::FILE_ENGINE;
use common_datasource::object_store::{LocalFileAccess, RemoteStorageAccess};
use common_error::ext::BoxedError;
use common_recordbatch::SendableRecordBatchStream;
use common_telemetry::{error, info};
use object_store::ObjectStore;
use snafu::{OptionExt, ensure};
use store_api::metadata::RegionMetadataRef;
use store_api::region_engine::{
    RegionEngine, RegionRole, RegionScannerRef, RegionStatistic, RemapManifestsRequest,
    RemapManifestsResponse, SetRegionRoleStateResponse, SetRegionRoleStateSuccess,
    SettableRegionRoleState, SinglePartitionScanner, SyncRegionFromRequest, SyncRegionFromResponse,
};
use store_api::region_request::{
    AffectedRows, RegionCloseRequest, RegionCreateRequest, RegionDropRequest, RegionOpenRequest,
    RegionRequest, RegionRequirements,
};
use store_api::storage::{RegionId, ScanRequest, SequenceNumber};
use tokio::sync::{Mutex, OwnedMutexGuard, RwLock as AsyncRwLock, RwLockReadGuard};

use crate::config::EngineConfig;
use crate::error::{
    RegionNotFoundSnafu, Result as EngineResult, UnexpectedEngineSnafu, UnsupportedSnafu,
};
use crate::region::{FileRegion, FileRegionRef};

pub struct FileRegionEngine {
    inner: EngineInnerRef,
}

impl FileRegionEngine {
    pub fn new(
        _config: EngineConfig,
        object_store: ObjectStore,
        local_file_access: LocalFileAccess,
        remote_storage_access: RemoteStorageAccess,
    ) -> Self {
        Self {
            inner: Arc::new(EngineInner::new(
                object_store,
                local_file_access,
                remote_storage_access,
            )),
        }
    }

    async fn handle_query(
        &self,
        region_id: RegionId,
        request: ScanRequest,
    ) -> Result<SendableRecordBatchStream, BoxedError> {
        self.inner
            .get_region(region_id)
            .await
            .context(RegionNotFoundSnafu { region_id })
            .map_err(BoxedError::new)?
            .query(
                request,
                &self.inner.local_file_access,
                &self.inner.remote_storage_access,
            )
            .await
            .map_err(BoxedError::new)
    }
}

#[async_trait]
impl RegionEngine for FileRegionEngine {
    fn name(&self) -> &str {
        FILE_ENGINE
    }

    async fn handle_request(
        &self,
        region_id: RegionId,
        request: RegionRequest,
    ) -> Result<RegionResponse, BoxedError> {
        self.inner
            .handle_request(region_id, request)
            .await
            .map_err(BoxedError::new)
    }

    async fn handle_query(
        &self,
        region_id: RegionId,
        request: ScanRequest,
    ) -> Result<RegionScannerRef, BoxedError> {
        let stream = self.handle_query(region_id, request).await?;
        let metadata = self.get_metadata(region_id).await?;
        // We don't support enabling append mode for file engine.
        let scanner = Box::new(SinglePartitionScanner::new(stream, false, metadata, None));
        Ok(scanner)
    }

    async fn get_metadata(&self, region_id: RegionId) -> Result<RegionMetadataRef, BoxedError> {
        self.inner
            .get_region(region_id)
            .await
            .map(|r| r.metadata())
            .context(RegionNotFoundSnafu { region_id })
            .map_err(BoxedError::new)
    }

    async fn stop(&self) -> Result<(), BoxedError> {
        self.inner.stop().await.map_err(BoxedError::new)
    }

    fn region_statistic(&self, _: RegionId) -> Option<RegionStatistic> {
        None
    }

    async fn get_committed_sequence(&self, _: RegionId) -> Result<SequenceNumber, BoxedError> {
        Ok(Default::default())
    }

    fn set_region_role(&self, region_id: RegionId, role: RegionRole) -> Result<(), BoxedError> {
        self.inner
            .set_region_role(region_id, role)
            .map_err(BoxedError::new)
    }

    /// Regions of this engine take no writes, so the lease is not needed.
    fn set_region_role_with_lease(
        &self,
        region_id: RegionId,
        role: RegionRole,
        _sent_at: Instant,
        _deadline: Instant,
        _candidate_lease_id: Option<u64>,
    ) -> Result<bool, BoxedError> {
        self.set_region_role(region_id, role).map(|_| true)
    }

    async fn set_region_role_state_gracefully(
        &self,
        region_id: RegionId,
        _region_role_state: SettableRegionRoleState,
    ) -> Result<SetRegionRoleStateResponse, BoxedError> {
        let exists = self.inner.get_region(region_id).await.is_some();

        if exists {
            Ok(SetRegionRoleStateResponse::success(
                SetRegionRoleStateSuccess::file(),
            ))
        } else {
            Ok(SetRegionRoleStateResponse::NotFound)
        }
    }

    async fn sync_region(
        &self,
        _region_id: RegionId,
        _request: SyncRegionFromRequest,
    ) -> Result<SyncRegionFromResponse, BoxedError> {
        // File engine doesn't need to sync region manifest.
        Ok(SyncRegionFromResponse::NotSupported)
    }

    async fn remap_manifests(
        &self,
        _request: RemapManifestsRequest,
    ) -> Result<RemapManifestsResponse, BoxedError> {
        Err(BoxedError::new(
            UnsupportedSnafu {
                operation: "remap_manifests",
            }
            .build(),
        ))
    }

    fn role(&self, region_id: RegionId) -> Option<RegionRole> {
        self.inner.state(region_id)
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct EngineInner {
    /// All regions opened by the engine.
    ///
    /// Writing to `regions` requires the region's lock from `lock_region`, or
    /// `lifecycle` held exclusively. `region_locks` is never held while waiting
    /// for a per-region mutex.
    regions: RwLock<HashMap<RegionId, FileRegionRef>>,

    /// Only held while registering or removing a per-region lock.
    region_locks: StdMutex<HashMap<RegionId, Arc<Mutex<()>>>>,

    /// Region operations share this lock. Only stop needs exclusive access.
    ///
    /// Acquired before any region lock.
    lifecycle: AsyncRwLock<()>,

    object_store: ObjectStore,

    local_file_access: LocalFileAccess,

    remote_storage_access: RemoteStorageAccess,
}

type EngineInnerRef = Arc<EngineInner>;

struct RegionGuard<'a> {
    // Release the mutex before checking whether the registration is still in use.
    _lock: OwnedMutexGuard<()>,
    _registration: RegionRegistration<'a>,
}

/// Removes an idle lock when the operation finishes or a waiter is cancelled.
struct RegionRegistration<'a> {
    engine: &'a EngineInner,
    region_id: RegionId,
    _running: RwLockReadGuard<'a, ()>,
}

impl Drop for RegionRegistration<'_> {
    fn drop(&mut self) {
        let mut locks = self.engine.region_locks.lock().unwrap();
        // Holders and waiters each own a reference in addition to the map's.
        if let Some(lock) = locks.get(&self.region_id)
            && Arc::strong_count(lock) == 1
        {
            locks.remove(&self.region_id);
        }
    }
}

fn ensure_region_requirements(
    requirements: RegionRequirements,
    object_store: &ObjectStore,
) -> EngineResult<()> {
    if !requirements.object_storage {
        return Ok(());
    }

    ensure!(
        object_store::util::is_object_storage(object_store),
        UnsupportedSnafu {
            operation: "open region with object storage requirement on non-object storage"
        }
    );

    Ok(())
}

impl EngineInner {
    fn new(
        object_store: ObjectStore,
        local_file_access: LocalFileAccess,
        remote_storage_access: RemoteStorageAccess,
    ) -> Self {
        Self {
            regions: RwLock::new(HashMap::new()),
            region_locks: StdMutex::default(),
            lifecycle: AsyncRwLock::new(()),
            object_store,
            local_file_access,
            remote_storage_access,
        }
    }

    async fn handle_request(
        &self,
        region_id: RegionId,
        request: RegionRequest,
    ) -> EngineResult<RegionResponse> {
        let result = match request {
            RegionRequest::Create(req) => self.handle_create(region_id, req).await,
            RegionRequest::Drop(req) => self.handle_drop(region_id, req).await,
            RegionRequest::Open(req) => self.handle_open(region_id, req).await,
            RegionRequest::Close(req) => self.handle_close(region_id, req).await,
            _ => UnsupportedSnafu {
                operation: request.to_string(),
            }
            .fail(),
        };
        result.map(RegionResponse::new)
    }

    async fn lock_region(&self, region_id: RegionId) -> RegionGuard<'_> {
        let registration = RegionRegistration {
            engine: self,
            region_id,
            _running: self.lifecycle.read().await,
        };
        let mutex = {
            let mut locks = self.region_locks.lock().unwrap();
            locks.entry(region_id).or_default().clone()
        };
        let lock = mutex.lock_owned().await;
        RegionGuard {
            _lock: lock,
            _registration: registration,
        }
    }

    async fn stop(&self) -> EngineResult<()> {
        let _lock = self.lifecycle.write().await;
        self.regions.write().unwrap().clear();
        Ok(())
    }

    fn set_region_role(&self, _region_id: RegionId, _region_role: RegionRole) -> EngineResult<()> {
        // TODO(zhongzc): Improve the semantics and implementation of this API.
        Ok(())
    }

    fn state(&self, region_id: RegionId) -> Option<RegionRole> {
        if self.regions.read().unwrap().get(&region_id).is_some() {
            Some(RegionRole::Leader)
        } else {
            None
        }
    }
}

impl EngineInner {
    async fn handle_create(
        &self,
        region_id: RegionId,
        request: RegionCreateRequest,
    ) -> EngineResult<AffectedRows> {
        ensure!(
            request.engine == FILE_ENGINE,
            UnexpectedEngineSnafu {
                engine: request.engine
            }
        );

        if self.exists(region_id).await {
            return Ok(0);
        }

        info!("Try to create region, region_id: {}", region_id);

        let _lock = self.lock_region(region_id).await;
        // Check again after acquiring the lock
        if self.exists(region_id).await {
            return Ok(0);
        }

        ensure_region_requirements(request.requirements, &self.object_store)?;

        let res = FileRegion::create(region_id, request, &self.object_store).await;
        let region = res.inspect_err(|err| {
            error!(
                err;
                "Failed to create region, region_id: {}",
                region_id
            );
        })?;
        self.regions.write().unwrap().insert(region_id, region);

        info!("A new region is created, region_id: {}", region_id);
        Ok(0)
    }

    async fn handle_open(
        &self,
        region_id: RegionId,
        request: RegionOpenRequest,
    ) -> EngineResult<AffectedRows> {
        if self.exists(region_id).await {
            return Ok(0);
        }

        info!("Try to open region, region_id: {}", region_id);

        let _lock = self.lock_region(region_id).await;
        // Check again after acquiring the lock
        if self.exists(region_id).await {
            return Ok(0);
        }

        ensure_region_requirements(request.requirements, &self.object_store)?;

        let res = FileRegion::open(region_id, request, &self.object_store).await;
        let region = res.inspect_err(|err| {
            error!(
                err;
                "Failed to open region, region_id: {}",
                region_id
            );
        })?;
        self.regions.write().unwrap().insert(region_id, region);

        info!("Region opened, region_id: {}", region_id);
        Ok(0)
    }

    async fn handle_close(
        &self,
        region_id: RegionId,
        _request: RegionCloseRequest,
    ) -> EngineResult<AffectedRows> {
        let _lock = self.lock_region(region_id).await;

        let mut regions = self.regions.write().unwrap();
        if regions.remove(&region_id).is_some() {
            info!("Region closed, region_id: {}", region_id);
        }

        Ok(0)
    }

    async fn handle_drop(
        &self,
        region_id: RegionId,
        _request: RegionDropRequest,
    ) -> EngineResult<AffectedRows> {
        if !self.exists(region_id).await {
            return RegionNotFoundSnafu { region_id }.fail();
        }

        info!("Try to drop region, region_id: {}", region_id);

        let _lock = self.lock_region(region_id).await;

        let region = self.get_region(region_id).await;
        if let Some(region) = region {
            let res = FileRegion::drop(&region, &self.object_store).await;
            res.inspect_err(|err| {
                error!(
                    err;
                    "Failed to drop region, region_id: {}",
                    region_id
                );
            })?;
        }
        let _ = self.regions.write().unwrap().remove(&region_id);

        info!("Region dropped, region_id: {}", region_id);
        Ok(0)
    }

    async fn get_region(&self, region_id: RegionId) -> Option<FileRegionRef> {
        self.regions.read().unwrap().get(&region_id).cloned()
    }

    async fn exists(&self, region_id: RegionId) -> bool {
        self.regions.read().unwrap().contains_key(&region_id)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use object_store::layers::mock::{self, MockLayerBuilder, MockWriterFactory, oio};
    use object_store::services::{Fs, S3};
    use store_api::region_request::PathType;
    use tokio::sync::Notify;
    use tokio::time::timeout;

    use super::*;
    use crate::error::Error;
    use crate::test_util::{new_test_column_metadata, new_test_object_store, new_test_options};

    struct PausedWriter {
        inner: oio::Writer,
        started: Arc<Notify>,
        resume: Arc<Notify>,
    }

    impl oio::Write for PausedWriter {
        async fn write(&mut self, buffer: mock::Buffer) -> mock::Result<()> {
            self.started.notify_one();
            self.resume.notified().await;
            oio::Write::write(&mut self.inner, buffer).await
        }

        async fn close(&mut self) -> mock::Result<mock::Metadata> {
            oio::Write::close(&mut self.inner).await
        }

        async fn abort(&mut self) -> mock::Result<()> {
            oio::Write::abort(&mut self.inner).await
        }
    }

    fn create_request(table_dir: &str) -> RegionCreateRequest {
        RegionCreateRequest {
            engine: FILE_ENGINE.to_string(),
            column_metadatas: new_test_column_metadata(),
            primary_key: vec![1],
            options: new_test_options(),
            table_dir: table_dir.to_string(),
            path_type: PathType::Bare,
            partition_expr_json: Some(String::new()),
            requirements: Default::default(),
        }
    }

    #[tokio::test]
    async fn test_create_independent_regions() {
        let (_dir, store) = new_test_object_store("file-engine-concurrent-create");
        let started = Arc::new(Notify::new());
        let resume = Arc::new(Notify::new());
        let factory: MockWriterFactory = Arc::new({
            let started = started.clone();
            let resume = resume.clone();
            move |path, _, inner| {
                if path.starts_with("region-a/") {
                    Box::new(PausedWriter {
                        inner,
                        started: started.clone(),
                        resume: resume.clone(),
                    })
                } else {
                    inner
                }
            }
        });
        let store = store.layer(
            MockLayerBuilder::default()
                .writer_factory(factory)
                .build()
                .unwrap(),
        );
        let engine = EngineInner::new(
            store,
            LocalFileAccess::Disabled,
            RemoteStorageAccess::unrestricted(),
        );
        let first = engine.handle_create(RegionId::new(1, 1), create_request("region-a/"));
        tokio::pin!(first);
        let limit = Duration::from_secs(5);
        tokio::select! {
            result = &mut first => panic!("first create finished before pause: {result:?}"),
            result = timeout(limit, started.notified()) => result.expect("manifest write did not start"),
        }

        // Region B must finish while region A's manifest write is still pending.
        let second = engine.handle_create(RegionId::new(1, 2), create_request("region-b/"));
        timeout(limit, second)
            .await
            .expect("region B blocked by region A")
            .unwrap();
        // Stop must wait for A before clearing the open regions.
        let stop = engine.stop();
        tokio::pin!(stop);
        assert!(futures::poll!(&mut stop).is_pending());
        resume.notify_one();
        timeout(limit, first).await.unwrap().unwrap();
        timeout(limit, stop).await.unwrap().unwrap();
        assert!(engine.regions.read().unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_region_lock_waiter_cancellation() {
        let engine = EngineInner::new(
            build_fs_object_store(),
            LocalFileAccess::Disabled,
            RemoteStorageAccess::unrestricted(),
        );
        let id = RegionId::new(1, 1);
        let holder = engine.lock_region(id).await;
        let mut waiter = Box::pin(engine.lock_region(id));
        assert!(futures::poll!(&mut waiter).is_pending());
        drop(holder);

        // The queued waiter keeps the entry, so a new caller must queue behind it.
        let mut next = Box::pin(engine.lock_region(id));
        assert!(futures::poll!(&mut next).is_pending());
        drop(waiter);
        // `next` is now the last waiter. Cancelling it must remove the entry.
        drop(next);
        assert!(engine.region_locks.lock().unwrap().is_empty());

        // A subsequent operation creates a fresh lock entry and removes it when done.
        timeout(
            Duration::from_secs(5),
            engine.handle_close(id, RegionCloseRequest::default()),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(engine.region_locks.lock().unwrap().is_empty());
    }

    fn build_fs_object_store() -> ObjectStore {
        ObjectStore::new(Fs::default().root("/tmp")).unwrap()
    }

    fn build_s3_object_store() -> ObjectStore {
        ObjectStore::new(
            S3::default()
                .bucket("test-bucket")
                .region("us-east-1")
                .disable_ec2_metadata(),
        )
        .unwrap()
    }

    #[test]
    fn test_empty_region_requirements_are_supported() {
        ensure_region_requirements(RegionRequirements::empty(), &build_fs_object_store()).unwrap();
    }

    #[test]
    fn test_object_storage_region_requirement_rejects_fs_object_store() {
        let err = ensure_region_requirements(
            RegionRequirements::object_storage(),
            &build_fs_object_store(),
        )
        .unwrap_err();

        assert!(matches!(err, Error::Unsupported { .. }));
    }

    #[test]
    fn test_object_storage_region_requirement_accepts_s3_object_store() {
        ensure_region_requirements(
            RegionRequirements::object_storage(),
            &build_s3_object_store(),
        )
        .unwrap();
    }
}
