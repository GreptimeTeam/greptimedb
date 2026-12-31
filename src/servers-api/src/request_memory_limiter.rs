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

//! Unified memory limiter for all server request protocols.

use std::sync::Arc;

use common_memory_manager::{
    MemoryGuard, MemoryManager, MemoryMetrics, OnExhaustedPolicy, PermitGranularity,
};
use snafu::{IntoError, ResultExt};

use crate::error::{MemoryLimitExceededSnafu, Result};
use crate::request_memory_metrics::RequestMemoryMetrics;

/// Unified memory limiter for all server request protocols.
///
/// Manages a global memory pool for HTTP requests, gRPC messages, and
/// Arrow Flight batches without distinguishing between them.
#[derive(Clone)]
pub struct ServerMemoryLimiter {
    manager: Arc<MemoryManager<RequestMemoryMetrics>>,
    policy: OnExhaustedPolicy,
}

impl Default for ServerMemoryLimiter {
    /// Creates a limiter with unlimited memory (0 bytes) and default policy.
    ///
    /// Server builders use it as a placeholder, so it does not publish its limit.
    fn default() -> Self {
        Self {
            manager: Arc::default(),
            policy: OnExhaustedPolicy::default(),
        }
    }
}

impl ServerMemoryLimiter {
    /// Creates a new unified memory limiter.
    ///
    /// # Arguments
    ///
    /// * `total_bytes` - Maximum total memory for all concurrent requests (0 = unlimited)
    /// * `policy` - Policy when memory quota is exhausted
    pub fn new(total_bytes: u64, policy: OnExhaustedPolicy) -> Self {
        let manager = Arc::new(MemoryManager::with_granularity(
            total_bytes,
            PermitGranularity::Kilobyte,
            RequestMemoryMetrics,
        ));

        Self { manager, policy }
    }

    /// Acquire memory for a request.
    pub async fn acquire(&self, bytes: u64) -> Result<MemoryGuard<RequestMemoryMetrics>> {
        self.manager
            .acquire_with_policy(bytes, self.policy)
            .await
            .context(MemoryLimitExceededSnafu)
    }

    /// Acquires the initial stream reservation without claiming partial permits
    /// needed by already admitted streams.
    pub async fn admit_stream(&self, bytes: u64) -> Result<MemoryGuard<RequestMemoryMetrics>> {
        self.manager
            .acquire_unqueued_with_policy(bytes, self.policy)
            .await
            .context(MemoryLimitExceededSnafu)
    }

    pub fn available_bytes(&self) -> u64 {
        self.manager.available_bytes()
    }

    /// Fast path for a caller that will attempt admission on a miss.
    pub fn probe(&self, bytes: u64) -> Option<MemoryGuard<RequestMemoryMetrics>> {
        self.manager.probe(bytes)
    }

    /// Try to acquire memory without waiting.
    pub fn try_acquire(&self, bytes: u64) -> Option<MemoryGuard<RequestMemoryMetrics>> {
        self.manager.try_acquire(bytes)
    }

    /// Rejects requests whose additional bytes cannot fit alongside their own held permits.
    pub fn check_request_fits(&self, bytes: u64, held_bytes: u64) -> Result<()> {
        let requested_bytes = held_bytes.checked_add(bytes);
        let limit_bytes = self.limit_bytes();
        match requested_bytes {
            Some(bytes) if limit_bytes == 0 || bytes <= limit_bytes => Ok(()),
            _ => {
                RequestMemoryMetrics.inc_exhausted("limit_exceeded");
                Err(MemoryLimitExceededSnafu.into_error(
                    common_memory_manager::Error::MemoryLimitExceeded {
                        requested_bytes: requested_bytes.unwrap_or(u64::MAX),
                        limit_bytes,
                    },
                ))
            }
        }
    }

    /// Non-blockingly reserves additional conversion memory while caller permits may be held.
    pub(crate) fn reserve_conversion_memory(
        &self,
        estimated_bytes: usize,
        held_bytes: u64,
    ) -> Result<Option<MemoryGuard<RequestMemoryMetrics>>> {
        if self.limit_bytes() == 0 {
            return Ok(None);
        }
        let bytes = u64::try_from(estimated_bytes).unwrap_or(u64::MAX);
        self.check_request_fits(bytes, held_bytes)?;
        self.try_acquire(bytes).map(Some).ok_or_else(|| {
            let source = common_memory_manager::Error::MemoryLimitExceeded {
                requested_bytes: bytes,
                limit_bytes: self.limit_bytes(),
            };
            // Remote Write senders must retry contention under the wait policy.
            match self.policy() {
                OnExhaustedPolicy::Wait { .. } => {
                    crate::error::OtherSnafu.into_error(common_error::ext::BoxedError::new(source))
                }
                OnExhaustedPolicy::Fail => {
                    crate::error::MemoryLimitExceededSnafu.into_error(source)
                }
            }
        })
    }

    pub fn policy(&self) -> OnExhaustedPolicy {
        self.policy
    }

    /// Returns total memory limit in bytes (0 if unlimited).
    pub fn limit_bytes(&self) -> u64 {
        self.manager.limit_bytes()
    }

    /// Returns currently reserved (in-flight) bytes.
    pub fn used_bytes(&self) -> u64 {
        self.manager.used_bytes()
    }
}

impl operator::batcher::ConversionMemoryLimiter for ServerMemoryLimiter {
    fn limit_bytes(&self) -> u64 {
        self.limit_bytes()
    }

    fn reserve(
        &self,
        estimated_bytes: usize,
        held_bytes: u64,
    ) -> operator::error::Result<operator::batcher::PendingRowsPermit> {
        let guard = self
            .reserve_conversion_memory(estimated_bytes, held_bytes)
            .map_err(common_error::ext::BoxedError::new)
            .context(operator::error::ExternalSnafu)?;
        Ok(Arc::new(guard))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metrics::{REQUEST_MEMORY_LIMIT, REQUEST_MEMORY_REJECTED};
    use crate::prom_store::snappy_decompress_limited;

    #[tokio::test]
    async fn test_wait_policy_metrics_with_placeholder_limiter() {
        let limiter = ServerMemoryLimiter::new(64 * 1024, OnExhaustedPolicy::default());
        let _placeholder = ServerMemoryLimiter::default();
        assert_eq!(REQUEST_MEMORY_LIMIT.get(), 64 * 1024);

        let rejected = REQUEST_MEMORY_REJECTED.with_label_values(&["limit_exceeded"]);
        let before = rejected.get();
        assert!(limiter.admit_stream(280 * 1024).await.is_err());
        assert_eq!(rejected.get() - before, 1);

        // The compressed body fits; the decoded size is rejected before `acquire`.
        let body = snap::raw::Encoder::new()
            .compress_vec(&[0; 128 * 1024])
            .unwrap();
        assert!(limiter.check_request_fits(body.len() as u64, 0).is_ok());
        assert!(
            snappy_decompress_limited(&body, usize::MAX, &limiter, 0)
                .await
                .is_err()
        );
        assert_eq!(rejected.get() - before, 2);
    }
}
