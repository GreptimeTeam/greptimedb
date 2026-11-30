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

use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use common_telemetry::warn;
use futures::{StreamExt, stream};
use object_store::{Entry, Error, ErrorKind, Metadata};
use serde::{Deserialize, Serialize};
use snafu::ResultExt;
use tokio::time::{Instant, MissedTickBehavior, interval_at, sleep, sleep_until, timeout_at};
use uuid::Uuid;

use crate::election::object_store::HeadStore;
use crate::election::{CANDIDATE_LEASE_SECS, KEEP_ALIVE_INTERVAL_SECS, MetasrvNodeInfo};
use crate::error::{self, Result};

const REFRESH_INTERVAL: Duration = Duration::from_secs(KEEP_ALIVE_INTERVAL_SECS);
const IO_TIMEOUT: Duration = Duration::from_secs(5);
const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(2);
const DISCOVERY_CONCURRENCY: usize = 8;
const INITIAL_BACKOFF: Duration = Duration::from_millis(100);
const MAX_BACKOFF: Duration = Duration::from_secs(5);

#[derive(Serialize, Deserialize)]
struct CandidateRecord {
    node_info: MetasrvNodeInfo,
    refresh_id: Uuid,
}

impl HeadStore {
    pub(super) async fn register_candidate(
        &self,
        node_info: &MetasrvNodeInfo,
        now: impl Fn() -> i128 + Copy,
    ) {
        tokio::join!(self.refresh(node_info), self.clean_periodically(now));
    }

    async fn refresh(&self, node_info: &MetasrvNodeInfo) {
        let path = self.path(&node_info.addr);
        let mut backoff = INITIAL_BACKOFF;
        loop {
            let body = serde_json::to_vec(&CandidateRecord {
                node_info: node_info.clone(),
                refresh_id: Uuid::new_v4(),
            });
            let result = match body {
                Ok(body) => bounded(self.operator.write(&path, body)).await,
                Err(error) => {
                    warn!(error; "Could not serialize object store election candidate at {path}");
                    sleep(REFRESH_INTERVAL).await;
                    continue;
                }
            };
            let delay = match result {
                Ok(_) => {
                    backoff = INITIAL_BACKOFF;
                    REFRESH_INTERVAL
                }
                Err(error) => {
                    warn!(error; "Could not refresh object store election candidate at {path}");
                    if error.is_temporary() {
                        let delay = backoff;
                        backoff = (backoff * 2).min(MAX_BACKOFF);
                        delay
                    } else {
                        backoff = INITIAL_BACKOFF;
                        REFRESH_INTERVAL
                    }
                }
            };
            sleep(delay).await;
        }
    }

    pub(super) async fn all_candidates(
        &self,
        now: impl Fn() -> i128,
    ) -> Result<Vec<MetasrvNodeInfo>> {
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
        let now = now();
        completed.sort_unstable_by_key(|(index, _, _)| *index);
        Ok(completed
            .into_iter()
            .filter(|(_, _, metadata)| !expired(metadata, now))
            .map(|(_, record, _)| record.node_info)
            .collect())
    }

    async fn clean_periodically(&self, now: impl Fn() -> i128) {
        let capability = self.operator.info().capability();
        // HeadStore adds only instrumentation, so these conditions are native.
        if !capability.delete
            || !(capability.delete_with_if_match || capability.delete_with_if_version_match)
        {
            return;
        }

        let mut interval = interval_at(Instant::now() + REFRESH_INTERVAL, REFRESH_INTERVAL);
        interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            let entries = match self.list(Instant::now() + IO_TIMEOUT).await {
                Ok(entries) => entries,
                Err(error) => {
                    warn!(error; "Could not list object store election candidates for cleanup");
                    continue;
                }
            };

            for entry in entries {
                let Some((_, metadata)) = self.read(&entry, Instant::now() + IO_TIMEOUT).await
                else {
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
                if expired(&metadata, now())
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
