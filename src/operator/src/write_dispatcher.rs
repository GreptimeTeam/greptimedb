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

mod attribution;
mod options;
mod progress;
#[cfg(test)]
mod tests;

use std::collections::{HashMap, HashSet, hash_map::Entry};
use std::sync::Arc;

use api::region::RegionResponse;
use api::v1::region::{
    BulkInsertRequest, DeleteRequests, InsertRequests, RegionRequest, bulk_insert_request,
    region_request::Body,
};
use backon::{BackoffBuilder, ExponentialBuilder};
use catalog::CatalogManagerRef;
use common_error::ext::{BoxedError, ErrorExt, RetryHint};
use common_meta::cache_invalidator::{CacheInvalidatorRef, Context};
use common_meta::error::{
    BatchRequestSnafu, Error, ExternalSnafu, Result, TableInfoNotFoundSnafu, UnexpectedSnafu,
};
use common_meta::instruction::CacheIdent;
use common_meta::node_manager::NodeManagerRef;
use common_meta::peer::{Peer, PeerRef};
use common_meta::rpc::router;
use datatypes::arrow::ipc;
use datatypes::arrow::record_batch::RecordBatch;
use futures::future;
use partition::manager::{PartitionRuleManager, PartitionRuleManagerRef};
use partition::partition::RegionMask;
use prometheus::Histogram;
use session::write_progress::WriteProgress;
use snafu::{IntoError, OptionExt, ResultExt, ensure};
use store_api::storage::{RegionId, RegionNumber};
use table::metadata::TableInfo;
use table::table_name::TableName;
use tokio_util::sync::CancellationToken;

pub use self::attribution::WriteAttribution;
pub use self::options::WriteRetryOptions;
pub use self::progress::TrackedWrite;
use crate::error::{self, FindRegionLeaderSnafu, RequestRegionSnafu};
use crate::req_convert::TablePartitioner;

/// Best-effort markers a follow-up (a Flow dirty-window notification) needs for
/// one write entry.
///
/// The dispatcher reports an entry only once storage acknowledged exactly the
/// rows it carries, so a rejected or short acknowledgement never produces a
/// marker. An entry keeps its own identity through batching, splitting and
/// retries, which a region id cannot: one request may hold several entries for
/// the same region, and a route refresh may move an entry to other regions.
/// Implementations must never affect the write itself.
pub(crate) trait EntryNotification: Send + Sync {
    /// Rows this entry is expected to acknowledge.
    fn expected_rows(&self) -> usize;

    /// Records that storage acknowledged this entry.
    fn acknowledge(&self);

    /// Rebuilds this entry's markers from the borrowed payload of a rebuilt
    /// single-entry request, so a repartitioned entry never keeps the timestamps of
    /// the region it came from. `table_info` is the refreshed metadata the rebuilt
    /// payload will be stored with, never the metadata of the original request.
    /// `None` skips the follow-up for this entry.
    fn rebuild(&self, body: &Body, table_info: &TableInfo) -> Option<Arc<dyn EntryNotification>>;

    /// Observes the decoded batch and exact masks of a changed bulk route. The
    /// partitioner owns the rebuild; this only replaces process-local markers.
    fn rebuild_bulk(
        &self,
        _batch: &RecordBatch,
        _masks: &HashMap<RegionNumber, RegionMask>,
    ) -> Option<HashMap<RegionNumber, Arc<dyn EntryNotification>>> {
        None
    }
}

/// One optional notification per request entry, in payload order.
pub(crate) type EntryNotifications = Vec<Option<Arc<dyn EntryNotification>>>;

/// Dispatches already partitioned writes, retaining only failed payloads for retries.
pub struct WriteDispatcher {
    node_manager: NodeManagerRef,
    partition_manager: PartitionRuleManagerRef,
    retry: Option<WriteRetry>,
}

/// Shared reference to a [`WriteDispatcher`].
pub type WriteDispatcherRef = Arc<WriteDispatcher>;

/// The result of one write RPC attempt.
pub(crate) enum WriteAttempt {
    Success(RegionResponse),
    Failed {
        error: Error,
        /// Retained when retries are enabled and the original client error allows retry.
        /// The remaining retry budget is checked separately.
        request: Option<RoutedWrite>,
    },
}

impl WriteDispatcher {
    /// Creates an owned-request dispatcher without retries, including for standalone.
    pub fn new(node_manager: NodeManagerRef, partition_manager: PartitionRuleManagerRef) -> Self {
        Self {
            node_manager,
            partition_manager,
            retry: None,
        }
    }

    /// Enables shared remote sends and retries using frontend configuration and caches.
    pub fn with_retry(
        mut self,
        options: WriteRetryOptions,
        catalog_manager: CatalogManagerRef,
        cache_invalidator: CacheInvalidatorRef,
    ) -> Self {
        if options.max_retries > 0 {
            self.retry = Some(WriteRetry {
                node_manager: self.node_manager.clone(),
                partition_manager: self.partition_manager.clone(),
                options,
                catalog_manager,
                cache_invalidator,
            });
        } else {
            self.retry = None;
        }
        self
    }

    /// Writes planned requests without repeating admission, default values, or Flow side effects.
    pub async fn dispatch(&self, requests: Vec<RegionRequest>) -> Result<RegionResponse> {
        self.dispatch_inner(requests, None).await
    }

    /// Records each datanode send attempt, including retries, in the supplied histogram.
    pub async fn dispatch_with_metrics(
        &self,
        requests: Vec<RegionRequest>,
        histogram: Histogram,
    ) -> Result<RegionResponse> {
        self.dispatch_inner(requests, Some(histogram)).await
    }

    /// Dispatches shared batches with row ownership retained across retries.
    pub async fn dispatch_attributed(
        &self,
        requests: Vec<(RegionRequest, WriteAttribution)>,
        histogram: Option<Histogram>,
    ) -> Result<RegionResponse> {
        let regions = requests
            .iter()
            .map(|(request, _)| write_region_id(request))
            .collect::<Result<Vec<_>>>()?;
        let peers = self
            .resolve_peers(&regions)
            .await
            .map_err(BoxedError::new)
            .context(ExternalSnafu)?;
        let writes = requests
            .into_iter()
            .zip(regions)
            .map(|((request, attribution), region)| {
                Ok((get_peer(&peers, region)?, request, attribution))
            })
            .collect::<Result<Vec<_>>>()?;
        let attempts = future::join_all(writes.into_iter().map(|(peer, request, attribution)| {
            self.send_attributed(peer, request, attribution, histogram.as_ref())
        }))
        .await;
        self.finish(attempts, histogram.as_ref(), None).await
    }

    /// Resolves routes before writes are detached from the caller.
    pub(crate) async fn prepare(
        &self,
        requests: Vec<RegionRequest>,
    ) -> error::Result<Vec<(PeerRef, RegionRequest, EntryNotifications)>> {
        self.prepare_with(
            requests
                .into_iter()
                .map(|request| (request, EntryNotifications::new()))
                .collect(),
        )
        .await
    }

    /// Resolves routes, keeping each request's entry notifications aligned with the
    /// entries this write will actually send.
    pub(crate) async fn prepare_with(
        &self,
        requests: Vec<(RegionRequest, EntryNotifications)>,
    ) -> error::Result<Vec<(PeerRef, RegionRequest, EntryNotifications)>> {
        prepare_with_notifications(&self.partition_manager, requests).await
    }

    /// Sends requests using routes already resolved by the caller.
    /// Cancellation stops future retries while allowing in-flight requests to complete.
    pub(crate) async fn execute(
        &self,
        writes: Vec<(PeerRef, RegionRequest, EntryNotifications)>,
        histogram: Option<Histogram>,
        cancellation: Option<&CancellationToken>,
    ) -> Result<RegionResponse> {
        self.execute_with_progress(writes, histogram, cancellation, None)
            .await
    }

    pub(crate) async fn execute_with_progress(
        &self,
        writes: Vec<(PeerRef, RegionRequest, EntryNotifications)>,
        histogram: Option<Histogram>,
        cancellation: Option<&CancellationToken>,
        progress: Option<Arc<WriteProgress>>,
    ) -> Result<RegionResponse> {
        let histogram = histogram.as_ref();
        let progress = progress.as_ref();
        let attempts = future::join_all(writes.into_iter().map(
            |(peer, request, notifications)| async move {
                if self.retry.is_some() || progress.is_some() || !notifications.is_empty() {
                    self.send_batch(
                        peer,
                        request,
                        Vec::new(),
                        histogram,
                        progress,
                        notifications,
                    )
                    .await
                } else {
                    vec![(Vec::new(), self.send(peer, request, histogram).await)]
                }
            },
        ))
        .await
        .into_iter()
        .flatten()
        .map(|(_, attempt)| attempt)
        .collect();
        self.finish(attempts, histogram, cancellation).await
    }

    /// Sends the first attempt immediately so bulk encoding can overlap other sends.
    pub(crate) async fn send(
        &self,
        peer: PeerRef,
        request: RegionRequest,
        histogram: Option<&Histogram>,
    ) -> WriteAttempt {
        self.send_attributed(peer, request, WriteAttribution::default(), histogram)
            .await
    }

    async fn send_attributed(
        &self,
        peer: PeerRef,
        mut request: RegionRequest,
        attribution: WriteAttribution,
        histogram: Option<&Histogram>,
    ) -> WriteAttempt {
        if let Some(retry) = &self.retry {
            if matches!(&request.body, Some(Body::Inserts(_) | Body::Deletes(_))) {
                api::region::set_accept_partial_result(request.header.get_or_insert_default());
            }
            return retry
                .send(
                    RoutedWrite {
                        peer,
                        request: Arc::new(request),
                        attribution,
                        owners: None,
                        notification: None,
                    },
                    histogram,
                )
                .await;
        }
        let _timer = histogram.map(Histogram::start_timer);
        let datanode = self.node_manager.datanode(&peer).await;
        match datanode.handle(request).await {
            Ok(response) => acknowledged(response, &attribution),
            Err(error) => WriteAttempt::Failed {
                error,
                request: None,
            },
        }
    }

    /// Collects first attempts and retries their failures together, refreshing routes once per round.
    pub(crate) async fn finish(
        &self,
        attempts: Vec<WriteAttempt>,
        histogram: Option<&Histogram>,
        cancellation: Option<&CancellationToken>,
    ) -> Result<RegionResponse> {
        if let Some(retry) = &self.retry {
            if retry.should_retry(&attempts, 0) {
                return retry.retry(attempts, histogram, cancellation).await;
            }
            let mut response = RegionResponse::new(0);
            let failures = merge_attempts(attempts, &mut response)?;
            return match failures.into_iter().next() {
                Some((_, error)) => Err(error),
                None => Ok(response),
            };
        }
        let mut response = RegionResponse::new(0);
        for attempt in attempts {
            match attempt {
                WriteAttempt::Success(result) => merge_response(&mut response, result),
                WriteAttempt::Failed { error, .. } => return Err(error),
            }
        }
        Ok(response)
    }

    /// Resolves only the requested peers, loading each table route once.
    pub(crate) async fn resolve_peers(
        &self,
        regions: &[RegionId],
    ) -> partition::error::Result<HashMap<RegionId, PeerRef>> {
        resolve_peers(&self.partition_manager, regions).await
    }

    /// `owners` has one vector per request entry for tracked sends, or is empty otherwise.
    async fn send_batch(
        &self,
        peer: PeerRef,
        mut request: RegionRequest,
        owners: Vec<Vec<usize>>,
        histogram: Option<&Histogram>,
        progress: Option<&Arc<WriteProgress>>,
        notifications: EntryNotifications,
    ) -> Vec<(Vec<usize>, WriteAttempt)> {
        if !matches!(&request.body, Some(Body::Inserts(_) | Body::Deletes(_))) {
            let notification = notifications.first().cloned().flatten();
            let write = RoutedWrite {
                peer,
                request: Arc::new(request),
                attribution: WriteAttribution::default(),
                owners: None,
                notification,
            };
            let mut attempt = if let Some(retry) = &self.retry {
                retry.send(write, histogram).await
            } else {
                let _timer = histogram.map(Histogram::start_timer);
                let datanode = self.node_manager.datanode(&write.peer).await;
                match datanode.handle(write.request).await {
                    Ok(response) => {
                        if let Some(notification) = &write.notification
                            && notification.expected_rows() == response.affected_rows
                        {
                            notification.acknowledge();
                        }
                        WriteAttempt::Success(response)
                    }
                    Err(error) => WriteAttempt::Failed {
                        error,
                        request: None,
                    },
                }
            };
            if let Some(progress) = progress {
                match &mut attempt {
                    WriteAttempt::Success(response) => progress.add_written(response.affected_rows),
                    WriteAttempt::Failed {
                        request: Some(write),
                        ..
                    } => {
                        write.attribution =
                            direct_attribution(&write.request, Some(progress.clone()))
                    }
                    WriteAttempt::Failed { request: None, .. } => {}
                }
            }
            return vec![(owners.into_iter().flatten().collect(), attempt)];
        }
        // Upgrade datanodes first and roll back frontends first: old datanodes
        // cannot report which entries succeeded, so retrying a batch may replay writes.
        api::region::set_accept_partial_result(request.header.get_or_insert_default());
        if self.retry.is_none() {
            // Standalone consumes owned requests; retaining an Arc prevents local dispatch.
            let requester = self.node_manager.datanode(&peer).await;
            let _timer = histogram.map(Histogram::start_timer);
            return match requester.handle(request).await {
                Ok(response) => {
                    if let Some(progress) = progress {
                        progress.add_written(response.affected_rows);
                    }
                    record_entry_notifications(&notifications, None, response.affected_rows);
                    vec![WriteAttempt::Success(response)]
                }
                Err(Error::PartialRegion { mut response }) => {
                    if let Some(progress) = progress {
                        progress.add_written(response.affected_rows);
                    }
                    record_entry_notifications(
                        &notifications,
                        Some(&response.failures),
                        response.affected_rows,
                    );
                    let mut attempts = vec![WriteAttempt::Success(RegionResponse {
                        affected_rows: response.affected_rows,
                        extensions: response.extensions,
                        metadata: Vec::new(),
                        sketch: None,
                    })];
                    // Without retries the caller receives the first failed entry's
                    // error, as it does from a legacy server: keep that entry's error
                    // even when storage reports its failures out of order.
                    response.failures.sort_unstable_by_key(|(index, _)| *index);
                    attempts.extend(response.failures.into_iter().map(|(_, error)| {
                        WriteAttempt::Failed {
                            error,
                            request: None,
                        }
                    }));
                    attempts
                }
                Err(error) => vec![WriteAttempt::Failed {
                    error,
                    request: None,
                }],
            }
            .into_iter()
            .map(|attempt| (Vec::new(), attempt))
            .collect();
        }
        let request = Arc::new(request);
        let requester = self.node_manager.datanode(&peer).await;
        let result = {
            let _timer = histogram.map(Histogram::start_timer);
            requester.handle(Arc::clone(&request)).await
        };
        let error = match result {
            Ok(response) => {
                if let Some(progress) = progress {
                    progress.add_written(response.affected_rows);
                }
                record_entry_notifications(&notifications, None, response.affected_rows);
                return vec![(
                    owners.into_iter().flatten().collect(),
                    WriteAttempt::Success(response),
                )];
            }
            Err(error) => error,
        };
        let request = match Arc::try_unwrap(request) {
            Ok(request) => request,
            Err(_) => {
                return vec![(
                    owners.into_iter().flatten().collect(),
                    WriteAttempt::Failed {
                        error: UnexpectedSnafu {
                            err_msg: "Region request is still shared after its RPC completed",
                        }
                        .build(),
                        request: None,
                    },
                )];
            }
        };
        let requests = split_request(request);
        let mut owners = owners.into_iter();
        match error {
            Error::PartialRegion { response } => {
                if let Some(progress) = progress {
                    progress.add_written(response.affected_rows);
                }
                record_entry_notifications(
                    &notifications,
                    Some(&response.failures),
                    response.affected_rows,
                );
                let mut failures: HashMap<_, _> = response.failures.into_iter().collect();
                let mut attempts = Vec::new();
                let mut success_owners = Vec::new();
                for (index, request) in requests.into_iter().enumerate() {
                    let owners = owners.next();
                    if let Some(error) = failures.remove(&index) {
                        let failed_owners = owners.clone().unwrap_or_default();
                        let notification = notifications.get(index).cloned().flatten();
                        let request = error.retry_hint().is_retryable().then(|| RoutedWrite {
                            peer: Arc::clone(&peer),
                            attribution: direct_attribution(&request, progress.cloned()),
                            request: Arc::new(request),
                            owners,
                            notification,
                        });
                        attempts.push((failed_owners, WriteAttempt::Failed { error, request }));
                    } else {
                        success_owners.extend(owners.unwrap_or_default());
                    }
                }
                attempts.insert(
                    0,
                    (
                        success_owners,
                        WriteAttempt::Success(RegionResponse {
                            affected_rows: response.affected_rows,
                            extensions: response.extensions,
                            metadata: Vec::new(),
                            sketch: None,
                        }),
                    ),
                );
                attempts
            }
            error => {
                // A whole-RPC failure cannot confirm success for any entry.
                let error = Arc::new(error);
                requests
                    .into_iter()
                    .enumerate()
                    .map(|(index, request)| {
                        let owners = owners.next();
                        let failed_owners = owners.clone().unwrap_or_default();
                        let notification = notifications.get(index).cloned().flatten();
                        let request = error.retry_hint().is_retryable().then(|| RoutedWrite {
                            peer: Arc::clone(&peer),
                            attribution: direct_attribution(&request, progress.cloned()),
                            request: Arc::new(request),
                            owners,
                            notification,
                        });
                        (
                            failed_owners,
                            WriteAttempt::Failed {
                                error: BatchRequestSnafu.into_error(Arc::clone(&error)),
                                request,
                            },
                        )
                    })
                    .collect()
            }
        }
    }

    async fn dispatch_inner(
        &self,
        requests: Vec<RegionRequest>,
        histogram: Option<Histogram>,
    ) -> Result<RegionResponse> {
        let writes = self
            .prepare(requests)
            .await
            .map_err(BoxedError::new)
            .context(ExternalSnafu)?;
        self.execute(writes, histogram, None).await
    }
}

async fn prepare_with_notifications(
    partition_manager: &PartitionRuleManagerRef,
    requests: Vec<(RegionRequest, EntryNotifications)>,
) -> error::Result<Vec<(PeerRef, RegionRequest, EntryNotifications)>> {
    let requests = requests
        .into_iter()
        .map(|(mut request, notifications)| {
            let header = request.header.take();
            (header, split_request(request), notifications)
        })
        .collect::<Vec<_>>();
    let regions = requests
        .iter()
        .flat_map(|(_, requests, _)| requests)
        .map(write_region_id)
        .collect::<Result<Vec<_>>>()
        .context(RequestRegionSnafu)?;
    let peers = resolve_peers(partition_manager, &regions)
        .await
        .context(FindRegionLeaderSnafu)?;
    let mut writes = Vec::new();
    // Preserve each original envelope and peer batching when retries are disabled.
    for (header, requests, notifications) in requests {
        // A caller that requested no follow-up keeps the plain path: no placeholder
        // entry, so the dispatcher does not switch this write to a notification send.
        let wants_notifications = !notifications.is_empty();
        let mut by_peer: HashMap<PeerRef, (RegionRequest, EntryNotifications)> = HashMap::new();
        for (index, request) in requests.into_iter().enumerate() {
            let notification = notifications.get(index).cloned().flatten();
            let peer = get_peer(
                &peers,
                write_region_id(&request).context(RequestRegionSnafu)?,
            )
            .context(RequestRegionSnafu)?;
            match by_peer.entry(peer) {
                Entry::Vacant(entry) => {
                    let mut entry_notifications = EntryNotifications::new();
                    if wants_notifications {
                        entry_notifications.push(notification);
                    }
                    entry.insert((request, entry_notifications));
                }
                Entry::Occupied(mut entry) => {
                    let (existing, existing_notifications) = entry.get_mut();
                    match (&mut existing.body, request.body) {
                        (Some(Body::Inserts(existing)), Some(Body::Inserts(next))) => {
                            existing.requests.extend(next.requests)
                        }
                        (Some(Body::Deletes(existing)), Some(Body::Deletes(next))) => {
                            existing.requests.extend(next.requests)
                        }
                        _ => {
                            return UnexpectedSnafu {
                                err_msg: "Cannot combine different write kinds",
                            }
                            .fail()
                            .context(RequestRegionSnafu);
                        }
                    }
                    if wants_notifications {
                        existing_notifications.push(notification);
                    }
                }
            }
        }
        for (peer, (mut request, notifications)) in by_peer {
            request.header = header.clone();
            writes.push((peer, request, notifications));
        }
    }
    Ok(writes)
}

/// Sends shared requests and coordinates retries with refreshed routes.
struct WriteRetry {
    node_manager: NodeManagerRef,
    partition_manager: PartitionRuleManagerRef,
    options: WriteRetryOptions,
    catalog_manager: CatalogManagerRef,
    cache_invalidator: CacheInvalidatorRef,
}

/// A single-region write request paired with its destination peer.
pub(crate) struct RoutedWrite {
    peer: PeerRef,
    request: Arc<RegionRequest>,
    attribution: WriteAttribution,
    owners: Option<Vec<usize>>,
    /// One entry: its notification survives requeue and is rebuilt on route refresh.
    notification: Option<Arc<dyn EntryNotification>>,
}

impl WriteRetry {
    async fn send(&self, write: RoutedWrite, histogram: Option<&Histogram>) -> WriteAttempt {
        let _timer = histogram.map(Histogram::start_timer);
        let requester = self.node_manager.datanode(&write.peer).await;
        match requester.handle(Arc::clone(&write.request)).await {
            Ok(response) => {
                acknowledged_response(response, &write.attribution, write.notification.as_deref())
            }
            Err(error) => {
                let request = error.retry_hint().is_retryable().then_some(write);
                WriteAttempt::Failed { error, request }
            }
        }
    }

    fn should_retry(&self, attempts: &[WriteAttempt], retries: usize) -> bool {
        if retries >= self.options.max_retries {
            return false;
        }
        let mut retryable = false;
        for attempt in attempts {
            match attempt {
                WriteAttempt::Success(_) => {}
                WriteAttempt::Failed {
                    request: Some(_), ..
                } => retryable = true,
                WriteAttempt::Failed { request: None, .. } => return false,
            }
        }
        retryable
    }

    async fn retry(
        &self,
        mut attempts: Vec<WriteAttempt>,
        histogram: Option<&Histogram>,
        cancellation: Option<&CancellationToken>,
    ) -> Result<RegionResponse> {
        let mut response = RegionResponse::new(0);
        let mut backoff = ExponentialBuilder::default()
            .with_min_delay(self.options.initial_backoff)
            .with_max_delay(self.options.max_backoff)
            .with_factor(self.options.backoff_multiplier)
            .with_max_times(self.options.max_retries)
            .with_jitter()
            .build();
        let mut retries = 0;
        while self.should_retry(&attempts, retries) {
            let Some(delay) = backoff.next() else {
                break;
            };
            if let Some(cancellation) = cancellation {
                tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => break,
                    _ = tokio::time::sleep(delay) => {}
                }
            } else {
                tokio::time::sleep(delay).await;
            }
            if cancellation.is_some_and(CancellationToken::is_cancelled) {
                break;
            }
            let failures = merge_attempts(attempts, &mut response)?;
            let mut first_error = None;
            let mut refresh = Vec::new();
            let mut pending = Vec::new();
            for (write, error) in failures {
                if error.retry_hint() == RetryHint::RetryAfterRouteRefresh {
                    refresh.push(write);
                } else {
                    pending.push(write);
                }
                first_error.get_or_insert(error);
            }
            if !refresh.is_empty() {
                pending.extend(self.reroute_failed_writes(refresh).await?);
            }
            if let Some(error) =
                first_error.filter(|_| cancellation.is_some_and(CancellationToken::is_cancelled))
            {
                return Err(error);
            }
            attempts =
                future::join_all(pending.into_iter().map(|write| self.send(write, histogram)))
                    .await;
            retries += 1;
        }
        match merge_attempts(attempts, &mut response)?.into_iter().next() {
            Some((_, error)) => Err(error),
            None => Ok(response),
        }
    }

    async fn reroute_failed_writes(&self, writes: Vec<RoutedWrite>) -> Result<Vec<RoutedWrite>> {
        let regions = writes
            .iter()
            .map(|write| write_region_id(&write.request))
            .collect::<Result<Vec<_>>>()?;
        self.invalidate_routes(&regions).await?;
        let mut table_names = HashMap::new();
        for table_id in regions
            .iter()
            .map(|region| region.table_id())
            .collect::<HashSet<_>>()
        {
            // Raw metadata is only used to recover the name of the failed request's table.
            let table_info = self
                .catalog_manager
                .table_info_by_id(table_id)
                .await
                .map_err(BoxedError::new)
                .context(ExternalSnafu)?
                .with_context(|| TableInfoNotFoundSnafu {
                    table: table_id.to_string(),
                })?;
            table_names.insert(
                table_id,
                TableName::new(
                    &table_info.catalog_name,
                    &table_info.schema_name,
                    &table_info.name,
                ),
            );
        }
        // TableId invalidation refreshes metadata and routes, but TableCache is keyed by name.
        // Use the refreshed names in case a table was renamed while the write was pending.
        let caches = table_names
            .values()
            .cloned()
            .map(CacheIdent::TableName)
            .collect::<Vec<_>>();
        self.cache_invalidator
            .invalidate(&Context::default(), &caches)
            .await?;
        let mut partitioners = HashMap::new();
        for (table_id, name) in table_names {
            let table = self
                .catalog_manager
                .table(
                    &name.catalog_name,
                    &name.schema_name,
                    &name.table_name,
                    None,
                )
                .await
                .map_err(BoxedError::new)
                .context(ExternalSnafu)?
                .with_context(|| TableInfoNotFoundSnafu {
                    table: name.to_string(),
                })?;
            let table_info = table.table_info();
            ensure!(
                table_info.table_id() == table_id,
                UnexpectedSnafu {
                    err_msg: format!(
                        "Table {name} changed ID from {table_id} to {} while retrying writes",
                        table_info.table_id()
                    ),
                }
            );
            let partitioner = TablePartitioner::try_new(&self.partition_manager, &table_info)
                .await
                .map_err(BoxedError::new)
                .context(ExternalSnafu)?;
            partitioners.insert(table_id, (table_info, partitioner));
        }
        let mut rebuilt_requests = Vec::new();
        let mut rebuilt_owners = Vec::new();
        let mut rebuilt_notifications = Vec::new();
        for write in writes {
            let notification = write.notification.as_ref();
            let request = Arc::try_unwrap(write.request).map_err(|_| {
                UnexpectedSnafu {
                    err_msg: "Write request is still shared after its RPC completed",
                }
                .build()
            })?;
            let table_id = write_region_id(&request)?.table_id();
            let (table_info, partitioner) =
                partitioners.get(&table_id).context(UnexpectedSnafu {
                    err_msg: "Refreshed write has no partition snapshot",
                })?;
            if let Some(owners) = write.owners {
                let requests = partitioner
                    .rebuild_tracked_write_requests_with_notification(
                        request,
                        table_info,
                        Some(owners),
                        notification,
                    )
                    .map_err(BoxedError::new)
                    .context(ExternalSnafu)?;
                for (request, owners, notification) in requests {
                    rebuilt_notifications.push(notification);
                    rebuilt_owners.push(owners);
                    rebuilt_requests.push((request, WriteAttribution::default()));
                }
            } else {
                let requests = partitioner
                    .rebuild_attributed_write_with_notification(
                        request,
                        table_info,
                        write.attribution,
                        notification,
                    )
                    .map_err(BoxedError::new)
                    .context(ExternalSnafu)?;
                for (request, attribution, notification) in requests {
                    rebuilt_notifications.push(notification);
                    rebuilt_owners.push(None);
                    rebuilt_requests.push((request, attribution));
                }
            }
        }
        let mut writes = self.prepare(rebuilt_requests).await?;
        for ((write, owners), notification) in writes
            .iter_mut()
            .zip(rebuilt_owners)
            .zip(rebuilt_notifications)
        {
            write.owners = owners;
            write.notification = notification;
        }
        Ok(writes)
    }

    async fn prepare(
        &self,
        requests: Vec<(RegionRequest, WriteAttribution)>,
    ) -> Result<Vec<RoutedWrite>> {
        let regions = requests
            .iter()
            .map(|(request, _)| write_region_id(request))
            .collect::<Result<Vec<_>>>()?;
        let peers = resolve_peers(&self.partition_manager, &regions)
            .await
            .map_err(BoxedError::new)
            .context(ExternalSnafu)?;
        requests
            .into_iter()
            .zip(regions)
            .map(|((request, attribution), region)| {
                Ok(RoutedWrite {
                    peer: get_peer(&peers, region)?,
                    request: Arc::new(request),
                    attribution,
                    owners: None,
                    notification: None,
                })
            })
            .collect()
    }

    async fn invalidate_routes(&self, regions: &[RegionId]) -> Result<()> {
        let mut table_ids = regions
            .iter()
            .map(|region| region.table_id())
            .collect::<HashSet<_>>();
        let mut physical_ids = HashSet::new();
        for table_id in &table_ids {
            let (physical_id, _) = self
                .partition_manager
                .find_physical_table_route_with_id(*table_id)
                .await
                .map_err(BoxedError::new)
                .context(ExternalSnafu)?;
            physical_ids.insert(physical_id);
        }
        table_ids.extend(physical_ids);
        let caches = table_ids
            .into_iter()
            .map(CacheIdent::TableId)
            .collect::<Vec<_>>();
        self.cache_invalidator
            .invalidate(&Context::default(), &caches)
            .await
    }
}

/// Records the entries storage acknowledged.
///
/// A whole response only confirms its entries when it acknowledged exactly the rows
/// they carry; a partial response names its failed entries by payload index, so the
/// remaining ones are validated as a group and recorded individually. A missing
/// notification on any non-failed entry aborts recording for the whole group rather
/// than contributing its size, which is why callers attach one notification per entry
/// whenever a follow-up is active.
fn record_entry_notifications(
    notifications: &EntryNotifications,
    failures: Option<&[(usize, Error)]>,
    acknowledged_rows: usize,
) {
    if notifications.is_empty() {
        return;
    }
    let failed =
        |index: usize| failures.is_some_and(|failures| failures.iter().any(|(i, _)| *i == index));
    let mut expected = 0usize;
    let mut acknowledged = Vec::new();
    for (index, notification) in notifications.iter().enumerate() {
        if failed(index) {
            continue;
        }
        let Some(notification) = notification else {
            return;
        };
        let Some(total) = expected.checked_add(notification.expected_rows()) else {
            return;
        };
        expected = total;
        acknowledged.push(notification);
    }
    if expected != acknowledged_rows {
        return;
    }
    for notification in acknowledged {
        notification.acknowledge();
    }
}

/// Acknowledges a single-entry response and keeps its notification.
fn acknowledged_response(
    response: RegionResponse,
    attribution: &WriteAttribution,
    notification: Option<&dyn EntryNotification>,
) -> WriteAttempt {
    let attempt = acknowledged(response, attribution);
    if let WriteAttempt::Success(response) = &attempt
        && let Some(notification) = notification
        && notification.expected_rows() == response.affected_rows
    {
        notification.acknowledge();
    }
    attempt
}

fn acknowledged(response: RegionResponse, attribution: &WriteAttribution) -> WriteAttempt {
    match attribution.record(response.affected_rows) {
        Ok(()) => WriteAttempt::Success(response),
        Err(error) => WriteAttempt::Failed {
            error,
            request: None,
        },
    }
}

pub(crate) fn write_row_count(request: &RegionRequest) -> usize {
    match &request.body {
        Some(Body::Inserts(inserts)) => inserts
            .requests
            .iter()
            .filter_map(|request| request.rows.as_ref())
            .map(|rows| rows.rows.len())
            .sum(),
        Some(Body::Deletes(deletes)) => deletes
            .requests
            .iter()
            .filter_map(|request| request.rows.as_ref())
            .map(|rows| rows.rows.len())
            .sum(),
        // The record-batch header length is the payload's row count, so the payload is not
        // decoded. Headers come from `record_batch_to_ipc`; storage cannot write a batch whose
        // header does not parse, so the 0 fallback never meets a successful acknowledgement.
        Some(Body::BulkInsert(BulkInsertRequest {
            body: Some(bulk_insert_request::Body::ArrowIpc(data)),
            ..
        })) => ipc::root_as_message(&data.data_header)
            .ok()
            .and_then(|message| message.header_as_record_batch())
            .map_or(0, |batch| batch.length() as usize),
        _ => 0,
    }
}

fn direct_attribution(
    request: &RegionRequest,
    progress: Option<Arc<WriteProgress>>,
) -> WriteAttribution {
    WriteAttribution::new(write_row_count(request), progress)
}

async fn resolve_peers(
    partition_manager: &PartitionRuleManager,
    regions: &[RegionId],
) -> partition::error::Result<HashMap<RegionId, PeerRef>> {
    let table_ids = regions
        .iter()
        .map(|region| region.table_id())
        .collect::<HashSet<_>>();
    let mut physical_tables = HashMap::new();
    let mut routes = HashMap::new();
    for table_id in table_ids {
        let (physical_id, route) = partition_manager
            .find_physical_table_route_with_id(table_id)
            .await?;
        physical_tables.insert(table_id, physical_id);
        routes.entry(physical_id).or_insert(route);
    }
    let mut shared_peers: HashMap<&Peer, PeerRef> = HashMap::new();
    let mut peers = HashMap::with_capacity(regions.len());
    for region in regions {
        if peers.contains_key(region) {
            continue;
        }
        let peer = physical_tables
            .get(&region.table_id())
            .and_then(|physical_id| routes.get(physical_id))
            .and_then(|route| {
                router::find_region_leader_ref(&route.region_routes, region.region_number())
            })
            .context(partition::error::FindLeaderSnafu {
                region_id: *region,
                table_id: region.table_id(),
            })?;
        let peer = shared_peers
            .entry(peer)
            .or_insert_with(|| Arc::new(peer.clone()));
        peers.insert(*region, Arc::clone(peer));
    }
    Ok(peers)
}

fn get_peer(peers: &HashMap<RegionId, PeerRef>, region: RegionId) -> Result<PeerRef> {
    peers.get(&region).cloned().context(UnexpectedSnafu {
        err_msg: "Planned write has no resolved peer",
    })
}

fn merge_attempts(
    attempts: Vec<WriteAttempt>,
    response: &mut RegionResponse,
) -> Result<Vec<(RoutedWrite, Error)>> {
    let mut failures = Vec::new();
    let mut terminal_error = None;
    for attempt in attempts {
        match attempt {
            WriteAttempt::Success(result) => merge_response(response, result),
            WriteAttempt::Failed {
                error,
                request: Some(write),
            } => failures.push((write, error)),
            WriteAttempt::Failed {
                error,
                request: None,
            } => {
                terminal_error.get_or_insert(error);
            }
        }
    }
    // A terminal error takes precedence over retained retryable failures.
    match terminal_error {
        Some(error) => Err(error),
        None => Ok(failures),
    }
}

fn merge_response(response: &mut RegionResponse, result: RegionResponse) {
    response.affected_rows += result.affected_rows;
    response.extensions.extend(result.extensions);
    response.metadata = result.metadata;
}

fn split_request(request: RegionRequest) -> Vec<RegionRequest> {
    let RegionRequest { header, body } = request;
    let bodies: Vec<Body> = match body {
        Some(Body::Inserts(inserts)) => inserts
            .requests
            .into_iter()
            .map(|request| {
                Body::Inserts(InsertRequests {
                    requests: vec![request],
                })
            })
            .collect(),
        Some(Body::Deletes(deletes)) => deletes
            .requests
            .into_iter()
            .map(|request| {
                Body::Deletes(DeleteRequests {
                    requests: vec![request],
                })
            })
            .collect(),
        body => return vec![RegionRequest { header, body }],
    };
    bodies
        .into_iter()
        .map(|body| RegionRequest {
            header: header.clone(),
            body: Some(body),
        })
        .collect()
}

/// Returns the region targeted by a single-region write request.
///
/// An absent body, an empty entry list, a multi-entry request, or a non-write
/// body has no unambiguous write target and returns an error.
pub(crate) fn write_region_id(request: &RegionRequest) -> Result<RegionId> {
    let region_id = match &request.body {
        Some(Body::Inserts(inserts)) => match inserts.requests.as_slice() {
            [request] => Some(request.region_id),
            _ => None,
        },
        Some(Body::Deletes(deletes)) => match deletes.requests.as_slice() {
            [request] => Some(request.region_id),
            _ => None,
        },
        Some(Body::BulkInsert(bulk)) => Some(bulk.region_id),
        _ => None,
    };
    region_id.map(RegionId::from_u64).ok_or_else(|| {
        UnexpectedSnafu {
            err_msg: "Expected a single-region write request",
        }
        .build()
    })
}
