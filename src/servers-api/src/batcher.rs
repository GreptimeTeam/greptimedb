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

//! Logical-table and ordinary-table batching implementations.

mod flow_notifier;
mod flow_sender;
pub mod logical_table;
pub mod table;

#[cfg(any(test, feature = "testing"))]
mod test_util;

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use common_batcher::flush_limiter::FlushLimiter;
use common_error::ext::BoxedError;
use common_query::{Output, WriteCompletion, WriteProgress};
use common_telemetry::warn;
use serde::{Deserialize, Serialize};
use tokio::sync::{OwnedSemaphorePermit, broadcast, mpsc};

/// Controls whether batching waits for storage before replying to the client.
const PENDING_ROWS_BATCH_SYNC_ENV: &str = "PENDING_ROWS_BATCH_SYNC";

/// Returns whether pending-row batch submissions wait for the flush result
/// before replying to the client (synchronous mode), controlled by the
/// `PENDING_ROWS_BATCH_SYNC` environment variable and defaulting to `true`.
///
/// Callers that reason about how long a remote write request may block (e.g.
/// the frontend HTTP timeout fallback) must consult this instead of
/// duplicating the env lookup.
pub fn pending_rows_batch_sync_enabled() -> bool {
    std::env::var(PENDING_ROWS_BATCH_SYNC_ENV)
        .ok()
        .as_deref()
        .and_then(|v| v.parse::<bool>().ok())
        .unwrap_or(true)
}

const WORKER_IDLE_TIMEOUT_MULTIPLIER: u32 = 3;

/// How long a batching worker waits without submissions before it retires.
pub(crate) fn worker_idle_timeout(flush_interval: Duration) -> Duration {
    flush_interval
        .checked_mul(WORKER_IDLE_TIMEOUT_MULTIPLIER)
        .unwrap_or(flush_interval)
}

/// Builds the response of an admitted submission. With `wait_for_flush` it
/// returns after storage; otherwise the request is acknowledged at admission
/// and the output carries the completion.
pub(crate) async fn submission_output(
    total_rows: usize,
    completion: impl Future<Output = WriteProgress> + Send + 'static,
    progress: Option<Arc<session::write_progress::WriteProgress>>,
    wait_for_flush: bool,
) -> std::result::Result<Output, BoxedError> {
    let mut output = Output::new_with_affected_rows(total_rows);
    if wait_for_flush {
        completion.await.into_result()?;
    } else {
        if let Some(progress) = progress {
            progress.mark_accepted();
        }
        output
            .meta
            .write_completions
            .push(WriteCompletion::with_progress(completion));
    }
    Ok(output)
}

/// Returns a permit for a background flush, or `None` to flush inline.
///
/// During shutdown a flush runs inline instead of waiting behind in-flight
/// flushes, including when shutdown arrives while waiting; that also closes
/// `rx` so the worker drains what was already admitted.
pub(crate) async fn acquire_flush_permit<T>(
    limiter: &FlushLimiter,
    shutting_down: &mut bool,
    shutdown_rx: &mut broadcast::Receiver<()>,
    rx: &mut mpsc::Receiver<T>,
) -> Option<OwnedSemaphorePermit> {
    if *shutting_down {
        return None;
    }
    tokio::select! {
        biased;
        _ = shutdown_rx.recv() => {
            rx.close();
            *shutting_down = true;
            None
        }
        permit = limiter.acquire() => match permit {
            Ok(permit) => Some(permit),
            Err(error) => {
                warn!(error; "Flush limiter closed, flushing inline");
                None
            }
        }
    }
}

/// Ingestion protocols that can opt into pending-row batching.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BatchingProtocol {
    Prom,
    Influxdb,
    Opentsdb,
    Otlp,
    Logs,
    Loki,
    Splunk,
    Elasticsearch,
    HttpSql,
    Mysql,
    Postgres,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_protocol_names_reject_unknown_values() {
        assert_eq!(
            serde_json::from_str::<BatchingProtocol>("\"prom\"").unwrap(),
            BatchingProtocol::Prom
        );
        for name in ["sql", "unknown"] {
            assert!(serde_json::from_str::<BatchingProtocol>(&format!("\"{name}\"")).is_err());
        }
        assert_eq!(
            serde_json::from_str::<BatchingProtocol>("\"http_sql\"").unwrap(),
            BatchingProtocol::HttpSql
        );
    }
}
