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

//! Tests that the DDL of a logical region returns only once its metadata is durable, on an object
//! store WAL that acknowledges an append before its upload.

use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use api::region::RegionResponse;
use api::v1::Rows;
use common_error::ext::{BoxedError, ErrorExt};
use common_error::status_code::StatusCode;
use common_wal::config::object_store::{AckMode, FIXED_DIRECTORY_GENERATION, ObjectStoreWalConfig};
use common_wal::options::{ObjectStoreWalOptions, WAL_OPTIONS_KEY, WalOptions};
use futures_util::FutureExt;
use log_store::ObjectStoreLogStore;
use mito2::config::MitoConfig;
use mito2::test_util::TestEnv as MitoTestEnv;
use object_store::ObjectStore;
use object_store::services::Memory;
use store_api::logstore::ObjectStoreWalIoPermit;
use store_api::region_engine::{
    RegionEngine, RegionRole, SyncRegionFromRequest, SyncRegionFromResponse,
};
use store_api::region_request::{
    BatchRegionDdlRequest, RegionCloseRequest, RegionDropRequest, RegionPutRequest, RegionRequest,
};
use store_api::storage::RegionId;

use crate::metadata_region::MetadataRegion;
use crate::test_util::{
    TestEnv, alter_logical_region_request, build_rows, create_logical_region_request,
    open_default_physical_region_request, row_schema_with_tags,
};
use crate::utils::to_metadata_region_id;

const TIMEOUT: Duration = Duration::from_secs(30);
/// An interval that never elapses in a test, so that no timer uploads entries.
const NEVER: Duration = Duration::from_secs(3600);

type DdlResult = Result<RegionResponse, BoxedError>;

/// An I/O permit that a test can revoke.
struct IoPermit(AtomicBool);

impl ObjectStoreWalIoPermit for IoPermit {
    fn allows_object_store_io(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

/// A metric engine on an object store WAL whose objects outlive a crash.
struct WalEnv {
    objects: ObjectStore,
    config: ObjectStoreWalConfig,
    wal: Arc<ObjectStoreLogStore>,
    env: TestEnv,
}

impl WalEnv {
    /// Creates an env with the default physical region and no logical region.
    async fn new(config: ObjectStoreWalConfig) -> Self {
        common_telemetry::init_default_ut_logging();
        let objects = ObjectStore::new(Memory::default()).unwrap();
        let wal = open_wal(&objects, &config).await;
        let mut mito_env = MitoTestEnv::with_prefix("ddl-durability").await;
        let mito = mito_env
            .create_engine_with_log_store(MitoConfig::default(), wal.clone())
            .await;
        let env = TestEnv::with_mito_engine(mito_env, mito);
        // Only the WAL protects the metadata until its periodic flush.
        env.metric().inner.flush_task.stop().await.unwrap();
        let this = Self {
            objects,
            config,
            wal,
            env,
        };
        this.create_physical_region(this.physical()).await;
        this
    }

    /// Creates an env in which entries stay in the open batch until [Self::upload] or the release of
    /// a dropped region.
    async fn enqueued() -> Self {
        Self::new(ObjectStoreWalConfig {
            ack_mode: AckMode::Enqueued,
            flush_interval: NEVER,
            max_unpersisted_age: NEVER,
            ..Default::default()
        })
        .await
    }

    fn physical(&self) -> RegionId {
        self.env.default_physical_region_id()
    }

    fn logical(&self) -> RegionId {
        self.env.default_logical_region_id()
    }

    fn wal_options(&self) -> (String, String) {
        let options = WalOptions::ObjectStore(ObjectStoreWalOptions::new(
            self.config.node_prefix(0, FIXED_DIRECTORY_GENERATION),
        ));
        (
            WAL_OPTIONS_KEY.to_string(),
            serde_json::to_string(&options).unwrap(),
        )
    }

    async fn create_physical_region(&self, region_id: RegionId) {
        self.env
            .create_physical_region(
                region_id,
                &TestEnv::default_table_dir(),
                vec![self.wal_options()],
            )
            .await;
    }

    /// Uploads the open batch.
    async fn upload(&self) {
        self.wal.seal_open_batch().await.unwrap();
    }

    /// Sets a permit that a test can revoke.
    fn set_io_permit(&self) -> Arc<IoPermit> {
        let permit = Arc::new(IoPermit(AtomicBool::new(true)));
        self.wal.set_io_permit(permit.clone()).unwrap();
        permit
    }

    /// Returns the number of times a caller had to wait for an entry to be durable.
    fn durability_waits(&self) -> usize {
        (1..)
            .take_while(|waits| {
                let wait = self.wal.wait_for_durability_waits(*waits);
                wait.now_or_never().map(Result::unwrap).is_some()
            })
            .count()
    }

    /// Runs `ddl` until it waits for the uploads of `regions` physical regions at the same time.
    /// Panics if it returns before.
    async fn run_until_waiting<T>(&self, ddl: impl Future<Output = T>, regions: usize) {
        let waits = self.durability_waits() + regions;
        tokio::select! {
            biased;
            _ = ddl => panic!("the DDL returned before its metadata was durable"),
            waiting = tokio::time::timeout(TIMEOUT, self.wal.wait_for_durability_waits(waits)) => {
                waiting.expect("the DDL does not wait for all regions together").unwrap()
            }
        }
    }

    /// Runs `ddl`, which must return only after the one upload of what it wrote to the metadata of
    /// `regions` physical regions.
    async fn run_through_upload(
        &self,
        ddl: impl Future<Output = DdlResult>,
        regions: usize,
    ) -> DdlResult {
        let mut ddl = pin!(ddl);
        self.run_until_waiting(&mut ddl, regions).await;
        self.upload().await;
        finish(ddl).await
    }

    /// Runs `request` and uploads everything it writes, whether it waits for that or not.
    async fn run_with_uploads<T>(&self, request: impl Future<Output = T>) -> T {
        let uploads = async {
            loop {
                self.upload().await;
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        let response = tokio::select! {
            response = finish(request) => response,
            _ = uploads => unreachable!(),
        };
        self.upload().await;
        response
    }

    async fn create(&self, region_ids: &[(RegionId, RegionId)]) -> DdlResult {
        let requests = region_ids
            .iter()
            .map(|(physical, logical)| {
                let table_dir = format!("test_{}", logical.table_id());
                let request = create_logical_region_request(&["job"], *physical, &table_dir);
                (*logical, request)
            })
            .collect();
        self.env
            .metric()
            .handle_batch_ddl_requests(BatchRegionDdlRequest::Create(requests))
            .await
    }

    async fn add_column(&self, logical_region_ids: &[RegionId]) -> DdlResult {
        let requests = logical_region_ids
            .iter()
            .map(|region_id| (*region_id, alter_logical_region_request(&["host"])))
            .collect();
        self.env
            .metric()
            .handle_batch_ddl_requests(BatchRegionDdlRequest::Alter(requests))
            .await
    }

    async fn drop_logical_region(&self, region_id: RegionId) -> DdlResult {
        let request = RegionDropRequest {
            fast_path: false,
            force: true,
            partial_drop: false,
        };
        self.env
            .metric()
            .handle_request(region_id, RegionRequest::Drop(request))
            .await
    }

    async fn try_write(&self, region_id: RegionId) -> DdlResult {
        let request = RegionRequest::Put(RegionPutRequest {
            skip_wal: false,
            rows: Rows {
                schema: row_schema_with_tags(&["job"]),
                rows: build_rows(1, 1),
            },
            hint: None,
            partition_expr_version: None,
        });
        finish(self.env.metric().handle_request(region_id, request)).await
    }

    async fn write(&self, region_id: RegionId) {
        assert_eq!(1, self.try_write(region_id).await.unwrap().affected_rows);
    }

    /// Creates a physical region with a logical region and flushes its metadata, so that a
    /// repartition copies an SST. Returns both region ids.
    async fn create_flushed_source(&self) -> (RegionId, RegionId) {
        let (source, source_logical) = (RegionId::new(1, 7), RegionId::new(3, 7));
        self.create_physical_region(source).await;
        self.run_with_uploads(self.create(&[(source, source_logical)]))
            .await
            .unwrap();
        self.env
            .mito()
            .handle_request(
                to_metadata_region_id(source),
                RegionRequest::Flush(Default::default()),
            )
            .await
            .unwrap();
        (source, source_logical)
    }

    /// Leaves the key of a logical region of another physical region in an SST of `target`, as an
    /// earlier attempt of a repartition does.
    async fn put_source_key(&self, target: RegionId, source_logical: RegionId) {
        let mito = self.env.mito();
        let key = MetadataRegion::concat_region_key(source_logical);
        let put = MetadataRegion::build_put_request_from_iter([(key, String::new())].into_iter());
        let target_metadata = to_metadata_region_id(target);
        mito.handle_request(target_metadata, RegionRequest::Put(put))
            .await
            .unwrap();
        self.upload().await;
        mito.handle_request(target_metadata, RegionRequest::Flush(Default::default()))
            .await
            .unwrap();
    }

    /// Creates and uploads the logical regions on the default physical region.
    async fn init_logical_regions(&self, logical_region_ids: &[RegionId]) {
        let region_ids = logical_region_ids
            .iter()
            .map(|logical| (self.physical(), *logical))
            .collect::<Vec<_>>();
        self.run_with_uploads(self.create(&region_ids))
            .await
            .unwrap();
    }

    /// Crashes the process and opens the default physical region again.
    async fn crash_and_reopen(&mut self) {
        self.wal.crash().await;
        let _ = self.env.mito().stop().await;
        self.wal = open_wal(&self.objects, &self.config).await;
        self.env.reopen_engine_on_log_store(self.wal.clone()).await;
        let metric = self.env.metric();
        metric.inner.flush_task.stop().await.unwrap();
        let mut request = open_default_physical_region_request();
        request.options.extend([self.wal_options()]);
        metric
            .handle_request(self.physical(), RegionRequest::Open(request))
            .await
            .unwrap();
        metric
            .set_region_role(self.physical(), RegionRole::Leader)
            .unwrap();
    }

    async fn logical_regions(&self, physical_region_id: RegionId) -> Vec<RegionId> {
        let metadata_region = self.env.metadata_region();
        metadata_region
            .logical_regions(physical_region_id)
            .await
            .unwrap()
    }
}

async fn open_wal(
    objects: &ObjectStore,
    config: &ObjectStoreWalConfig,
) -> Arc<ObjectStoreLogStore> {
    ObjectStoreLogStore::try_new(objects.clone(), config, 0, FIXED_DIRECTORY_GENERATION)
        .await
        .unwrap()
}

async fn finish<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(TIMEOUT, future)
        .await
        .expect("the request hangs")
}

#[tokio::test]
async fn test_create_waits_for_durable_metadata() {
    let mut t = WalEnv::enqueued().await;
    let logical = t.logical();
    t.run_through_upload(t.create(&[(t.physical(), logical)]), 1)
        .await
        .unwrap();

    t.crash_and_reopen().await;
    assert_eq!([logical], *t.logical_regions(t.physical()).await);
    t.write(logical).await;
}

#[tokio::test]
async fn test_alter_waits_for_durable_metadata() {
    let mut t = WalEnv::enqueued().await;
    let logical = t.logical();
    t.init_logical_regions(&[logical]).await;
    t.run_through_upload(t.add_column(&[logical]), 1)
        .await
        .unwrap();

    t.crash_and_reopen().await;
    let metadata = t.env.metric().get_metadata(logical).await.unwrap();
    assert!(metadata.column_by_name("host").is_some());
}

#[tokio::test]
async fn test_drop_waits_for_durable_metadata() {
    let mut t = WalEnv::enqueued().await;
    let logical = t.logical();
    t.init_logical_regions(&[logical]).await;
    {
        let mut drop = pin!(t.drop_logical_region(logical));
        t.run_until_waiting(&mut drop, 1).await;
        // Recovering the physical region takes the locks of its logical regions.
        let metric = t.env.metric();
        let lock = metric
            .inner
            .metadata_region
            .write_lock_logical_region(logical);
        lock.now_or_never().expect("the DROP holds it").unwrap();
        t.upload().await;
        finish(drop).await.unwrap();
    }

    t.crash_and_reopen().await;
    assert!(t.logical_regions(t.physical()).await.is_empty());
}

/// The first attempt registered the regions before it was cancelled, so the retry skips them.
#[tokio::test]
async fn test_create_retry_waits_for_existing_regions() {
    let t = WalEnv::enqueued().await;
    let region_ids = [(t.physical(), t.logical())];
    t.run_until_waiting(t.create(&region_ids), 1).await;
    t.run_through_upload(t.create(&region_ids), 1)
        .await
        .unwrap();
}

/// A DROP that cannot wait any longer keeps the region, so its retry deletes and waits again.
#[tokio::test]
async fn test_drop_retries_after_lost_io_permission() {
    let mut t = WalEnv::enqueued().await;
    let logical = t.logical();
    t.init_logical_regions(&[logical]).await;
    let permit = t.set_io_permit();

    let err = {
        let mut drop = pin!(t.drop_logical_region(logical));
        t.run_until_waiting(&mut drop, 1).await;
        permit.0.store(false, Ordering::Release);
        t.wal.seal_open_batch().await.unwrap_err();
        finish(drop).await.unwrap_err()
    };
    // The DDL procedure retries it.
    assert!(err.retry_hint().is_retryable(), "{err:?}");
    assert_eq!(StatusCode::RegionNotReady, err.status_code());

    permit.0.store(true, Ordering::Release);
    // Once the first delete is durable, the retry waits only for a delete of its own.
    t.upload().await;
    t.run_through_upload(t.drop_logical_region(logical), 1)
        .await
        .unwrap();
    t.crash_and_reopen().await;
    assert!(t.logical_regions(t.physical()).await.is_empty());
}

#[tokio::test]
async fn test_ddl_fails_when_wal_stops() {
    let t = WalEnv::enqueued().await;
    let region_ids = [(t.physical(), t.logical())];
    let mut create = pin!(t.create(&region_ids));
    t.run_until_waiting(&mut create, 1).await;
    t.wal.crash().await;
    let err = finish(create).await.unwrap_err();
    // The same as for a failed append.
    let append_err = t.try_write(t.logical()).await.unwrap_err();
    assert_eq!(append_err.status_code(), err.status_code());
    assert_eq!(append_err.retry_hint(), err.retry_hint());
}

#[tokio::test]
async fn test_waiting_alter_does_not_block_writes() {
    let t = WalEnv::enqueued().await;
    let (altered, other) = (t.logical(), RegionId::new(4, 2));
    t.init_logical_regions(&[altered, other]).await;

    let altered_regions = [altered];
    let mut alter = pin!(t.add_column(&altered_regions));
    t.run_until_waiting(&mut alter, 1).await;
    t.write(other).await;
    t.write(altered).await;
    assert!((&mut alter).now_or_never().is_none());
    t.upload().await;
    finish(alter).await.unwrap();
}

#[tokio::test]
async fn test_ddl_waits_for_physical_regions_together() {
    let t = WalEnv::enqueued().await;
    let physical = RegionId::new(1, 3);
    t.create_physical_region(physical).await;
    let logical = RegionId::new(3, 3);

    let region_ids = [(t.physical(), t.logical()), (physical, logical)];
    t.run_through_upload(t.create(&region_ids), 2)
        .await
        .unwrap();
    t.run_through_upload(t.add_column(&[t.logical(), logical]), 2)
        .await
        .unwrap();
}

/// Closing, dropping or demoting the physical region does not leave a waiting DDL behind.
#[rstest::rstest]
#[case::close(Some(RegionRequest::Close(RegionCloseRequest::default())))]
#[case::drop(Some(RegionRequest::Drop(RegionDropRequest {
    fast_path: false,
    force: true,
    partial_drop: false,
})))]
#[case::demote(None)]
#[tokio::test]
async fn test_ddl_returns_when_physical_region_goes_away(#[case] request: Option<RegionRequest>) {
    let t = WalEnv::enqueued().await;
    let metric = t.env.metric();
    let region_ids = [(t.physical(), t.logical())];
    let mut create = pin!(t.create(&region_ids));
    t.run_until_waiting(&mut create, 1).await;

    match request {
        // A drop uploads the open batch with its release, a close uploads nothing.
        Some(request) => {
            finish(metric.handle_request(t.physical(), request))
                .await
                .unwrap();
        }
        None => metric
            .set_region_role(t.physical(), RegionRole::Follower)
            .unwrap(),
    }
    t.upload().await;
    finish(create).await.unwrap();
}

#[tokio::test]
async fn test_durable_mode_does_not_wait() {
    let t = WalEnv::new(ObjectStoreWalConfig::default()).await;
    t.create(&[(t.physical(), t.logical())]).await.unwrap();
    t.add_column(&[t.logical()]).await.unwrap();
    t.drop_logical_region(t.logical()).await.unwrap();
    assert_eq!(0, t.durability_waits());
}

/// A retry finds no source keys to remove, but the removal of the first attempt may not be durable.
#[tokio::test]
async fn test_sync_region_retry_waits_for_removed_keys() {
    let t = WalEnv::enqueued().await;
    let (target, source) = (t.physical(), RegionId::new(1, 7));
    t.create_physical_region(source).await;
    t.put_source_key(target, RegionId::new(3, 7)).await;

    let metric = t.env.metric();
    let sync = || {
        metric.sync_region(
            target,
            SyncRegionFromRequest::FromRegion {
                source_region_id: source,
                parallelism: 1,
            },
        )
    };
    t.run_until_waiting(sync(), 1).await;
    let mut retry = pin!(sync());
    t.run_until_waiting(&mut retry, 1).await;
    t.upload().await;
    finish(retry).await.unwrap();
}

/// A repartition drops the copied SSTs only once the metadata rewritten from them is durable.
#[rstest::rstest]
#[case::empty_target(false)]
// The SST of an earlier attempt keeps the source's keys in the target, which are deleted.
#[case::target_with_source_keys(true)]
#[tokio::test]
async fn test_sync_region_waits_for_durable_metadata(#[case] has_source_keys: bool) {
    let mut t = WalEnv::enqueued().await;
    // The target is the region that is opened again after the crash.
    let target = t.physical();
    let (source, source_logical) = t.create_flushed_source().await;
    let mito = t.env.mito();
    let target_metadata = to_metadata_region_id(target);
    if has_source_keys {
        t.put_source_key(target, source_logical).await;
    }
    let sst_num = || mito.region_statistic(target_metadata).unwrap().sst_num;
    let ssts_before = sst_num();

    let metric = t.env.metric();
    {
        let mut sync = pin!(metric.sync_region(
            target,
            SyncRegionFromRequest::FromRegion {
                source_region_id: source,
                parallelism: 1,
            },
        ));
        t.run_until_waiting(&mut sync, 1).await;
        assert!(sst_num() > ssts_before);
        if has_source_keys {
            let waits = t.durability_waits();
            t.upload().await;
            t.run_until_waiting(&mut sync, 1).await;
            assert_eq!(waits + 1, t.durability_waits());
        }
        assert!((&mut sync).now_or_never().is_none());
        t.upload().await;
        finish(sync).await.unwrap();
    }
    assert_eq!(ssts_before, sst_num());

    t.crash_and_reopen().await;
    assert_eq!([t.logical()], *t.logical_regions(target).await);
}

/// A failed wait leaves no copied SST behind, and the next attempt copies them again.
#[tokio::test]
async fn test_sync_region_removes_copied_files_after_failed_wait() {
    let t = WalEnv::enqueued().await;
    let target = t.physical();
    let (source, _) = t.create_flushed_source().await;
    let permit = t.set_io_permit();
    let mito = t.env.mito();
    let target_metadata = to_metadata_region_id(target);
    let sst_num = || mito.region_statistic(target_metadata).unwrap().sst_num;
    let ssts_before = sst_num();

    let metric = t.env.metric();
    let sync = || {
        metric.sync_region(
            target,
            SyncRegionFromRequest::FromRegion {
                source_region_id: source,
                parallelism: 1,
            },
        )
    };
    let err = {
        let mut sync = pin!(sync());
        t.run_until_waiting(&mut sync, 1).await;
        assert!(sst_num() > ssts_before);
        permit.0.store(false, Ordering::Release);
        t.wal.seal_open_batch().await.unwrap_err();
        finish(sync).await.unwrap_err()
    };
    assert_eq!(StatusCode::RegionNotReady, err.status_code());
    assert_eq!(ssts_before, sst_num());

    permit.0.store(true, Ordering::Release);
    let response = t.run_with_uploads(sync()).await.unwrap();
    assert!(
        matches!(
            response,
            SyncRegionFromResponse::Metric {
                metadata_synced: true,
                ..
            }
        ),
        "{response:?}"
    );
    assert_eq!(ssts_before, sst_num());
    assert_eq!([t.logical()], *t.logical_regions(target).await);
}
