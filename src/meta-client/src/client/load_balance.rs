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

use std::sync::LazyLock;

use common_grpc::channel_manager::ChannelManager;
use common_telemetry::debug;
use prometheus::IntCounter;
use rand::Rng;
use snafu::{OptionExt, ResultExt};
use tokio::time::{Instant, timeout_at};
use tonic::transport::Channel;
use tonic::{Response, Status};

use crate::client::util;
use crate::error::{CreateChannelSnafu, IllegalGrpcClientStateSnafu, Result};

static METASRV_READ_RETRIES: LazyLock<IntCounter> = LazyLock::new(|| {
    prometheus::register_int_counter!(
        "greptime_meta_client_read_retries_total",
        "Number of Metasrv reads retried after a connection failure"
    )
    .unwrap()
});

/// Returns the index of a randomly selected peer.
pub(crate) fn random_peer(peers: &[String]) -> Result<usize> {
    random_get(peers.len(), Some).context(IllegalGrpcClientStateSnafu {
        err_msg: "Empty peers, store client may not start yet",
    })
}

/// Runs an idempotent read against any configured peer. A single address may
/// be a VIP, so a fresh connection to that address is also a valid fallback.
pub(crate) async fn read_from_any<T, F, Fut>(
    manager: &ChannelManager,
    peers: &[String],
    call: F,
) -> Result<T>
where
    F: Fn(Channel) -> Fut,
    Fut: Future<Output = std::result::Result<Response<T>, Status>>,
{
    let first = random_peer(peers)?;
    let deadline = manager
        .config()
        .timeout
        .and_then(|t| Instant::now().checked_add(t));
    let mut index = first;
    let mut retry = false;
    loop {
        let (channel, invalidate) = manager
            .get_with_invalidator(&peers[index])
            .context(CreateChannelSnafu)?;
        if retry {
            METASRV_READ_RETRIES.inc();
        }
        // Preserve the transport's timeout semantics on the initial request.
        let response = match (retry, deadline) {
            (true, Some(deadline)) => timeout_at(deadline, call(channel))
                .await
                .map_err(|_| Status::deadline_exceeded("Metasrv read retry timed out"))?,
            _ => call(channel).await,
        };
        match response {
            Ok(response) => return Ok(response.into_inner()),
            Err(status) if util::is_connection_failure(&status) => {
                invalidate();
                if retry || deadline.is_some_and(|d| Instant::now() >= d) {
                    return Err(status.into());
                }
                debug!(
                    "Retrying Metasrv read after failure on {}: {}",
                    peers[first],
                    status.message()
                );
                // Pick uniformly from the other peers, or reconnect to the sole address.
                index = random_get(peers.len() - 1, |i| Some(if i < first { i } else { i + 1 }))
                    .unwrap_or(first);
                retry = true;
            }
            Err(status) => return Err(status.into()),
        }
    }
}

pub fn random_get<T, F>(len: usize, func: F) -> Option<T>
where
    F: FnOnce(usize) -> Option<T>,
{
    if len == 0 {
        return None;
    }

    let mut rng = rand::rng();
    let i = rng.random_range(0..len);

    func(i)
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use common_error::status_code::StatusCode;
    use common_grpc::channel_manager::ChannelConfig;
    use tonic::metadata::MetadataValue;

    use super::*;

    #[tokio::test]
    async fn test_expired_read_budget_keeps_first_error() {
        let config = ChannelConfig::new().timeout(Some(std::time::Duration::ZERO));
        let manager = ChannelManager::with_config(config, None);
        let calls = Cell::new(0);
        let result = read_from_any(&manager, &["localhost:3002".into()], |_| {
            calls.set(calls.get() + 1);
            std::future::ready(Err::<Response<()>, _>(Status::unavailable("offline")))
        })
        .await;
        assert!(matches!(
            result,
            Err(crate::error::Error::MetaServer {
                tonic_code: tonic::Code::Unavailable,
                ..
            })
        ));
        assert_eq!(1, calls.get());
    }

    #[tokio::test]
    async fn test_read_retry_limit_and_application_errors() {
        let mut application = Status::unavailable("storage unavailable");
        application.metadata_mut().insert(
            common_error::GREPTIME_DB_HEADER_ERROR_CODE,
            MetadataValue::from(StatusCode::StorageUnavailable as u32),
        );
        for (status, expected) in [
            (Status::unavailable("connection failed"), 2),
            (application, 1),
            (Status::invalid_argument("invalid key"), 1),
            (Status::cancelled("cancelled"), 1),
            (Status::deadline_exceeded("timed out"), 1),
            (Status::resource_exhausted("too large"), 1),
        ] {
            let calls = Cell::new(0);
            let manager = ChannelManager::new();
            let result = read_from_any(&manager, &["localhost:3002".into()], |_| {
                calls.set(calls.get() + 1);
                std::future::ready(Err::<Response<()>, _>(status.clone()))
            })
            .await;
            assert!(
                matches!(result, Err(crate::error::Error::MetaServer { tonic_code, .. }) if tonic_code == status.code())
            );
            assert_eq!(expected, calls.get());
        }
    }

    #[test]
    fn test_random_get() {
        for i in 1..100 {
            let res = random_get(i, |index| Some(2 * index));
            assert!(res.unwrap() < 2 * i);
        }
    }

    #[test]
    fn test_random_get_none() {
        let res = random_get(0, |index| Some(2 * index));
        assert!(res.is_none());
    }
}
