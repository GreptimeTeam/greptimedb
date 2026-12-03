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

use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use common_telemetry::warn;
use futures::{StreamExt, stream};
use object_store::{Entry, Error, ErrorKind, Metadata, ObjectStore, util};
use serde::{Deserialize, Serialize};
use snafu::ResultExt;
use tokio::time::{Instant, sleep_until, timeout_at};
use uuid::Uuid;

use crate::election::object_store::authority::utc_now_ns;
use crate::election::{CANDIDATE_LEASE_SECS, MetasrvNodeInfo};
use crate::error::{self, Result};

const IO_TIMEOUT: Duration = Duration::from_secs(5);
const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(2);
const DISCOVERY_CONCURRENCY: usize = 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PutCandidateOutcome {
    Written,
    TemporaryFailure,
    PermanentFailure,
}

/// Storage and discovery I/O for candidate records under `<prefix>/candidates/`.
pub(crate) struct CandidateStore {
    operator: ObjectStore,
    candidate_prefix: String,
    wall_now_ns: Arc<dyn Fn() -> i128 + Send + Sync>,
}

#[derive(Serialize, Deserialize)]
struct CandidateRecord {
    node_info: MetasrvNodeInfo,
    refresh_id: Uuid,
}

impl CandidateStore {
    pub(crate) fn new(operator: ObjectStore, prefix: &str) -> Self {
        Self::with_clock(operator, prefix, Arc::new(utc_now_ns))
    }

    #[cfg(test)]
    pub(crate) fn new_for_test(
        operator: ObjectStore,
        prefix: &str,
        wall_now_ns: Arc<dyn Fn() -> i128 + Send + Sync>,
    ) -> Self {
        Self::with_clock(operator, prefix, wall_now_ns)
    }

    fn with_clock(
        operator: ObjectStore,
        prefix: &str,
        wall_now_ns: Arc<dyn Fn() -> i128 + Send + Sync>,
    ) -> Self {
        // OpenDAL list entries use paths relative to the configured root.
        let candidate_prefix = util::join_dir(prefix, "candidates")
            .trim_start_matches('/')
            .to_string();
        Self {
            operator,
            candidate_prefix,
            wall_now_ns,
        }
    }

    /// Writes a fresh candidate record for `node_info` with a new refresh identifier.
    pub(crate) async fn put_candidate(&self, node_info: &MetasrvNodeInfo) -> PutCandidateOutcome {
        let path = self.path(&node_info.addr);
        let body = match serde_json::to_vec(&CandidateRecord {
            node_info: node_info.clone(),
            refresh_id: Uuid::new_v4(),
        }) {
            Ok(body) => body,
            Err(error) => {
                warn!(error; "Could not serialize object store election candidate at {path}");
                return PutCandidateOutcome::PermanentFailure;
            }
        };
        match bounded(self.operator.write(&path, body)).await {
            Ok(_) => PutCandidateOutcome::Written,
            Err(error) => {
                let outcome = if error.is_temporary() {
                    PutCandidateOutcome::TemporaryFailure
                } else {
                    PutCandidateOutcome::PermanentFailure
                };
                warn!(error; "Could not refresh object store election candidate at {path}");
                outcome
            }
        }
    }

    /// Lists and reads fresh candidates within the shared discovery deadline.
    pub(crate) async fn all_candidates(&self) -> Result<Vec<MetasrvNodeInfo>> {
        let deadline = Instant::now() + DISCOVERY_TIMEOUT;
        let entries = self.list(deadline).await?;
        let reads = stream::iter(entries.into_iter().enumerate())
            .map(|(index, entry)| async move { (index, self.read(&entry, deadline).await) })
            .buffer_unordered(DISCOVERY_CONCURRENCY);
        tokio::pin!(reads);
        let timer = sleep_until(deadline);
        tokio::pin!(timer);

        let mut completed = Vec::new();
        while Instant::now() < deadline {
            tokio::select! {
                biased;
                _ = &mut timer => break,
                result = reads.next() => match result {
                    Some((index, Some((record, metadata)))) if Instant::now() < deadline => {
                        completed.push((index, record, metadata));
                    }
                    Some(_) => {}
                    None => break,
                },
            }
        }
        let now = (self.wall_now_ns)();
        completed.sort_unstable_by_key(|(index, _, _)| *index);
        Ok(completed
            .into_iter()
            .filter(|(_, _, metadata)| !expired(metadata, now))
            .map(|(_, record, _)| record.node_info)
            .collect())
    }

    /// Scans candidate records once and conditionally deletes entries past their TTL.
    pub(crate) async fn clean_expired(&self) {
        let capability = self.operator.info().capability();
        // The shared operator from HeadStore carries only instrumentation layers, so
        // these conditions reflect native backend capabilities.
        if !capability.delete
            || !(capability.delete_with_if_match || capability.delete_with_if_version_match)
        {
            return;
        }
        let entries = match self.list(Instant::now() + IO_TIMEOUT).await {
            Ok(entries) => entries,
            Err(error) => {
                warn!(error; "Could not list object store election candidates for cleanup");
                return;
            }
        };

        for entry in entries {
            let Some((_, metadata)) = self.read(&entry, Instant::now() + IO_TIMEOUT).await else {
                continue;
            };
            // Match the version-first selection of OpenDAL's if_not_changed.
            let identity = match (capability.delete_with_if_version_match, metadata.version()) {
                (true, Some(version)) => Some(version),
                _ if capability.delete_with_if_match => {
                    metadata.etag().filter(|etag| etag.trim() != "*")
                }
                _ => None,
            };
            if expired(&metadata, (self.wall_now_ns)())
                && identity.is_some_and(|id| !id.trim().is_empty())
                && let Err(error) = bounded(
                    self.operator
                        .delete_with(entry.path())
                        .if_not_changed(&metadata),
                )
                .await
                && !matches!(
                    error.kind(),
                    ErrorKind::ConditionNotMatch | ErrorKind::Conflict | ErrorKind::NotFound
                )
            {
                warn!(error; "Could not delete expired object store election candidate at {}", entry.path());
            }
        }
    }

    async fn list(&self, deadline: Instant) -> Result<Vec<Entry>> {
        bounded_until(deadline, self.operator.list(&self.candidate_prefix))
            .await
            .context(error::ElectionCandidateStorageSnafu {
                path: &self.candidate_prefix,
            })
    }

    async fn read(&self, entry: &Entry, deadline: Instant) -> Option<(CandidateRecord, Metadata)> {
        let path = entry.path();
        if !path.starts_with(&self.candidate_prefix)
            || !entry.metadata().is_file()
            || !path.ends_with(".json")
        {
            return None;
        }

        let result = bounded_until(deadline, async {
            let reader = self.operator.reader(path).await?;
            let body = reader.read(..).await?;
            Ok((body, reader.metadata().cloned()))
        })
        .await;
        let (body, metadata) = match result {
            Ok(result) => result,
            Err(error) => {
                warn!(path, err = ?error, "Could not read object store election candidate");
                return None;
            }
        };
        let Some(metadata) = metadata.filter(|metadata| metadata.last_modified().is_some()) else {
            warn!(path, "Object store election candidate has no last_modified");
            return None;
        };
        match serde_json::from_slice::<CandidateRecord>(&body.to_vec()) {
            Ok(record) if self.path(&record.node_info.addr) == path => Some((record, metadata)),
            Ok(_) => {
                warn!(
                    path,
                    "Object store election candidate address does not match its path"
                );
                None
            }
            Err(error) => {
                warn!(path, err = ?error, "Invalid object store election candidate");
                None
            }
        }
    }

    fn path(&self, addr: &str) -> String {
        format!(
            "{}{}.json",
            self.candidate_prefix,
            URL_SAFE_NO_PAD.encode(addr)
        )
    }
}

fn expired(metadata: &Metadata, now: i128) -> bool {
    metadata.last_modified().is_some_and(|modified| {
        now >= modified.into_inner().as_nanosecond()
            + Duration::from_secs(CANDIDATE_LEASE_SECS).as_nanos() as i128
    })
}

async fn bounded<T>(
    operation: impl IntoFuture<Output = object_store::Result<T>>,
) -> object_store::Result<T> {
    bounded_until(Instant::now() + IO_TIMEOUT, operation).await
}

async fn bounded_until<T>(
    deadline: Instant,
    operation: impl IntoFuture<Output = object_store::Result<T>>,
) -> object_store::Result<T> {
    if Instant::now() < deadline
        && let Ok(result) = timeout_at(deadline, operation.into_future()).await
        && Instant::now() < deadline
    {
        return result;
    }
    Err(Error::new(
        ErrorKind::Unexpected,
        "candidate storage operation timed out",
    )
    .set_temporary())
}
