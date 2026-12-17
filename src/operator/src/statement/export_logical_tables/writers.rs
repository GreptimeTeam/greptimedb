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

use std::sync::Arc;

use snafu::ensure;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;

use crate::error::{self, Result};

const PAYLOAD_BYTES: usize = 64 * 1024 * 1024;

/// Request-wide downstream payload and writer admission, separate from query memory.
pub(crate) struct ExportWriteBudget {
    writers: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
}

impl ExportWriteBudget {
    pub(crate) fn new(parallelism: usize) -> Arc<Self> {
        Arc::new(Self {
            writers: Arc::new(Semaphore::new(parallelism.max(1))),
            bytes: Arc::new(Semaphore::new(PAYLOAD_BYTES)),
        })
    }

    #[cfg(test)]
    pub(crate) fn available(&self) -> (usize, usize) {
        (
            self.writers.available_permits(),
            self.bytes.available_permits(),
        )
    }

    pub(crate) async fn writer(&self, token: &CancellationToken) -> Result<OwnedSemaphorePermit> {
        tokio::select! {
            biased;
            _ = token.cancelled() => error::LogicalTableExportCancelledSnafu.fail(),
            permit = self.writers.clone().acquire_owned() => permit.map_err(|_| error::UnexpectedSnafu { violated: "writer budget closed" }.build()),
        }
    }

    pub(crate) async fn reserve(
        &self,
        size: usize,
        token: &CancellationToken,
    ) -> Result<OwnedSemaphorePermit> {
        ensure!(
            size <= PAYLOAD_BYTES,
            error::LogicalTableExportResourceSnafu {
                reason: "batch backing buffers exceed request payload budget"
            }
        );
        tokio::select! {
            biased;
            _ = token.cancelled() => error::LogicalTableExportCancelledSnafu.fail(),
            permit = self.bytes.clone().acquire_many_owned(size as u32) => permit.map_err(|_| error::UnexpectedSnafu { violated: "payload budget closed" }.build()),
        }
    }

    /// Accounts for retained input allocations, conversion capacity growth and
    /// array metadata. Pass zero backing when the caller detaches oversized slices.
    pub(crate) fn conversion_budget(
        backing: usize,
        columns: usize,
        requested: usize,
    ) -> Result<(usize, usize)> {
        let overhead = columns.saturating_mul(1024);
        let available = PAYLOAD_BYTES
            .saturating_sub(backing)
            .saturating_sub(overhead)
            / 4;
        let conversion = requested.min(available);
        ensure!(
            conversion > 0,
            error::LogicalTableExportResourceSnafu {
                reason: "batch backing buffers exceed request payload budget"
            }
        );
        Ok((conversion, backing.saturating_add(overhead)))
    }
}

pub(crate) fn retain_error(first: &mut Option<error::Error>, error: error::Error) {
    if first.as_ref().is_none_or(|err| {
        matches!(
            err,
            error::Error::LogicalTableExportCancelled { .. }
                | error::Error::DatabaseExportCancelled { .. }
        )
    }) {
        *first = Some(error);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn payload_over_the_budget_fails_instead_of_waiting() {
        let budget = ExportWriteBudget::new(1);
        let token = CancellationToken::new();
        assert!(budget.reserve(PAYLOAD_BYTES + 1, &token).await.is_err());
        drop(budget.reserve(PAYLOAD_BYTES, &token).await.unwrap());
        assert_eq!(budget.available(), (1, PAYLOAD_BYTES));
    }
}
