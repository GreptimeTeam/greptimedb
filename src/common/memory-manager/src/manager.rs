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

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};

use crate::error::{
    Error, MemoryAcquireTimeoutSnafu, MemoryLimitExceededSnafu, MemorySemaphoreClosedSnafu, Result,
};
use crate::granularity::PermitGranularity;
use crate::guard::MemoryGuard;
use crate::policy::OnExhaustedPolicy;

/// Trait for recording memory usage metrics.
pub trait MemoryMetrics: Clone + Send + Sync + 'static {
    fn set_limit(&self, bytes: i64);
    fn set_in_use(&self, bytes: i64);
    /// Record that a memory acquisition was rejected, either immediately or after waiting.
    fn inc_exhausted(&self, reason: &str);
}

/// Generic memory manager for quota-controlled operations.
#[derive(Clone)]
pub struct MemoryManager<M: MemoryMetrics> {
    quota: MemoryQuotaState<M>,
}

impl<M: MemoryMetrics + Default> Default for MemoryManager<M> {
    /// Creates an unlimited manager without publishing its limit, so that a placeholder
    /// does not overwrite the limit reported by a configured manager sharing the metrics.
    fn default() -> Self {
        Self::unlimited(M::default())
    }
}

#[derive(Clone)]
pub(crate) struct MemoryQuota<M: MemoryMetrics> {
    pub(crate) semaphore: Arc<Semaphore>,
    // Pools without contended stream admissions need no notification lock on release.
    released: Arc<OnceLock<Notify>>,
    pub(crate) limit_permits: u32,
    pub(crate) granularity: PermitGranularity,
    pub(crate) metrics: M,
}

#[derive(Clone)]
pub(crate) struct UnlimitedMemoryQuota<M: MemoryMetrics> {
    pub(crate) current_bytes: Arc<AtomicU64>,
    pub(crate) metrics: M,
}

#[derive(Clone)]
pub(crate) enum MemoryQuotaState<M: MemoryMetrics> {
    Unlimited(UnlimitedMemoryQuota<M>),
    Limited(MemoryQuota<M>),
}

impl<M: MemoryMetrics> MemoryManager<M> {
    /// Creates a new memory manager with the given limit in bytes.
    /// `limit_bytes = 0` disables the limit.
    pub fn new(limit_bytes: u64, metrics: M) -> Self {
        Self::with_granularity(limit_bytes, PermitGranularity::default(), metrics)
    }

    /// Creates a new memory manager with specified granularity.
    pub fn with_granularity(limit_bytes: u64, granularity: PermitGranularity, metrics: M) -> Self {
        if limit_bytes == 0 {
            metrics.set_limit(0);
            return Self::unlimited(metrics);
        }

        let limit_permits = granularity.bytes_to_permits(limit_bytes);
        let limit_aligned_bytes = granularity.permits_to_bytes(limit_permits);
        metrics.set_limit(limit_aligned_bytes as i64);

        Self {
            quota: MemoryQuotaState::Limited(MemoryQuota {
                semaphore: Arc::new(Semaphore::new(limit_permits as usize)),
                released: Arc::default(),
                limit_permits,
                granularity,
                metrics,
            }),
        }
    }

    fn unlimited(metrics: M) -> Self {
        Self {
            quota: MemoryQuotaState::Unlimited(UnlimitedMemoryQuota {
                current_bytes: Arc::new(AtomicU64::new(0)),
                metrics,
            }),
        }
    }

    /// Returns the configured limit in bytes (0 if unlimited).
    pub fn limit_bytes(&self) -> u64 {
        match &self.quota {
            MemoryQuotaState::Unlimited(_) => 0,
            MemoryQuotaState::Limited(quota) => quota.permits_to_bytes(quota.limit_permits),
        }
    }

    /// Returns currently used bytes.
    pub fn used_bytes(&self) -> u64 {
        match &self.quota {
            MemoryQuotaState::Unlimited(quota) => quota.current_bytes.load(Ordering::Acquire),
            MemoryQuotaState::Limited(quota) => quota.permits_to_bytes(quota.used_permits()),
        }
    }

    /// Returns available bytes.
    ///
    /// Unlimited managers report `u64::MAX`.
    pub fn available_bytes(&self) -> u64 {
        match &self.quota {
            MemoryQuotaState::Unlimited(_) => u64::MAX,
            MemoryQuotaState::Limited(quota) => {
                quota.permits_to_bytes(quota.available_permits_clamped())
            }
        }
    }

    /// Acquires memory, waiting if necessary until enough is available.
    ///
    /// # Errors
    /// - Returns error if requested bytes exceed the total limit
    /// - Returns error if the semaphore is unexpectedly closed
    pub async fn acquire(&self, bytes: u64) -> Result<MemoryGuard<M>> {
        match &self.quota {
            MemoryQuotaState::Unlimited(quota) => Ok(MemoryGuard::unlimited(quota.clone(), bytes)),
            MemoryQuotaState::Limited(quota) => {
                let permits = quota.bytes_to_permits(bytes);

                if permits > quota.limit_permits {
                    return Err(quota.reject_over_limit(bytes));
                }

                let permit = quota.acquire_permits(permits).await?;
                quota.update_in_use_metric();
                Ok(MemoryGuard::limited(quota.clone(), permit))
            }
        }
    }

    /// Tries to acquire memory. Returns Some(guard) on success, None if insufficient.
    pub fn try_acquire(&self, bytes: u64) -> Option<MemoryGuard<M>> {
        let grant = self.probe(bytes);
        if grant.is_none()
            && let MemoryQuotaState::Limited(quota) = &self.quota
        {
            quota.metrics.inc_exhausted("try_acquire");
        }
        grant
    }

    /// Tries to acquire immediately, without recording a rejection on a miss.
    /// Use for speculative checks when the caller can still wait for a grant.
    pub fn probe(&self, bytes: u64) -> Option<MemoryGuard<M>> {
        match &self.quota {
            MemoryQuotaState::Unlimited(quota) => {
                Some(MemoryGuard::unlimited(quota.clone(), bytes))
            }
            MemoryQuotaState::Limited(quota) => {
                let permits = quota.bytes_to_permits(bytes);

                let permit = quota
                    .semaphore
                    .clone()
                    .try_acquire_many_owned(permits)
                    .ok()?;
                quota.update_in_use_metric();
                Some(MemoryGuard::limited(quota.clone(), permit))
            }
        }
    }

    /// Admits a new stream without letting its FIFO waiter claim partial permits.
    /// Existing streams can still use available capacity to finish and release memory.
    pub async fn acquire_unqueued_with_policy(
        &self,
        bytes: u64,
        policy: OnExhaustedPolicy,
    ) -> Result<MemoryGuard<M>> {
        let (MemoryQuotaState::Limited(quota), OnExhaustedPolicy::Wait { timeout }) =
            (&self.quota, policy)
        else {
            return self.acquire_with_policy(bytes, policy).await;
        };
        if bytes > self.limit_bytes() {
            return Err(quota.reject_over_limit(bytes));
        }
        if let Some(guard) = self.probe(bytes) {
            return Ok(guard);
        }
        let notify = quota.released.get_or_init(Notify::new);
        tokio::time::timeout(timeout, async {
            loop {
                // Register before checking: notify_waiters also wakes Notified
                // futures created before the notification but not yet polled.
                let released = notify.notified();
                if let Some(guard) = self.probe(bytes) {
                    return guard;
                }
                released.await;
            }
        })
        .await
        .map_err(|_| {
            quota.metrics.inc_exhausted("acquire_timeout");
            MemoryAcquireTimeoutSnafu {
                requested_bytes: bytes,
                waited: timeout,
            }
            .build()
        })
    }

    /// Acquires memory based on the given policy.
    ///
    /// - For `OnExhaustedPolicy::Wait`: Waits up to the timeout duration for memory to become available
    /// - For `OnExhaustedPolicy::Fail`: Returns immediately if memory is not available
    ///
    /// # Errors
    /// - `MemoryLimitExceeded`: Requested bytes exceed the total limit (both policies), or memory is currently exhausted (Fail policy only)
    /// - `MemoryAcquireTimeout`: Timeout elapsed while waiting for memory (Wait policy only)
    /// - `MemorySemaphoreClosed`: The internal semaphore is unexpectedly closed (rare, indicates system issue)
    pub async fn acquire_with_policy(
        &self,
        bytes: u64,
        policy: OnExhaustedPolicy,
    ) -> Result<MemoryGuard<M>> {
        match policy {
            OnExhaustedPolicy::Wait { timeout } => {
                match tokio::time::timeout(timeout, self.acquire(bytes)).await {
                    Ok(Ok(guard)) => Ok(guard),
                    Ok(Err(e)) => Err(e),
                    Err(_elapsed) => {
                        // Timeout elapsed while waiting. Unlimited quotas never wait.
                        if let MemoryQuotaState::Limited(quota) = &self.quota {
                            quota.metrics.inc_exhausted("acquire_timeout");
                        }
                        MemoryAcquireTimeoutSnafu {
                            requested_bytes: bytes,
                            waited: timeout,
                        }
                        .fail()
                    }
                }
            }
            OnExhaustedPolicy::Fail => self.try_acquire(bytes).ok_or_else(|| {
                MemoryLimitExceededSnafu {
                    requested_bytes: bytes,
                    limit_bytes: self.limit_bytes(),
                }
                .build()
            }),
        }
    }
}

impl<M: MemoryMetrics> MemoryQuota<M> {
    pub(crate) fn bytes_to_permits(&self, bytes: u64) -> u32 {
        self.granularity.bytes_to_permits(bytes)
    }

    pub(crate) fn permits_to_bytes(&self, permits: u32) -> u64 {
        self.granularity.permits_to_bytes(permits)
    }

    pub(crate) fn used_permits(&self) -> u32 {
        self.limit_permits
            .saturating_sub(self.available_permits_clamped())
    }

    pub(crate) fn available_permits_clamped(&self) -> u32 {
        self.semaphore
            .available_permits()
            .min(self.limit_permits as usize) as u32
    }

    pub(crate) fn update_in_use_metric(&self) {
        let bytes = self.permits_to_bytes(self.used_permits());
        self.metrics.set_in_use(bytes as i64);
    }

    /// Records the rejection of a request that can never fit in the limit and returns its error.
    pub(crate) fn reject_over_limit(&self, requested_bytes: u64) -> Error {
        self.metrics.inc_exhausted("limit_exceeded");
        MemoryLimitExceededSnafu {
            requested_bytes,
            limit_bytes: self.permits_to_bytes(self.limit_permits),
        }
        .build()
    }

    pub(crate) async fn acquire_permits(&self, permits: u32) -> Result<OwnedSemaphorePermit> {
        // Cancelling a FIFO waiter can return partially assigned permits without
        // ever constructing a MemoryGuard. Wake unqueued admissions then too.
        struct WakeOnCancel<'a>(Option<&'a OnceLock<Notify>>);
        impl Drop for WakeOnCancel<'_> {
            fn drop(&mut self) {
                if let Some(notify) = self.0.and_then(OnceLock::get) {
                    notify.notify_waiters();
                }
            }
        }
        let mut wake = WakeOnCancel(Some(&self.released));
        let permit = self
            .semaphore
            .clone()
            .acquire_many_owned(permits)
            .await
            .map_err(|_| MemorySemaphoreClosedSnafu.build())?;
        wake.0 = None;
        Ok(permit)
    }

    pub(crate) fn release_permit(&self, permit: OwnedSemaphorePermit) {
        drop(permit);
        if let Some(notify) = self.released.get() {
            notify.notify_waiters();
        }
        self.update_in_use_metric();
    }
}

impl<M: MemoryMetrics> UnlimitedMemoryQuota<M> {
    pub(crate) fn add_in_use(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }

        let previous = self
            .current_bytes
            .try_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                Some(current.saturating_add(bytes))
            })
            .unwrap();
        let new_total = previous.saturating_add(bytes);
        debug_assert!(
            new_total >= previous,
            "unlimited memory usage counter overflowed"
        );
        self.metrics.set_in_use(new_total as i64);
    }

    pub(crate) fn sub_in_use(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }

        let previous = self
            .current_bytes
            .try_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                Some(current.saturating_sub(bytes))
            })
            .unwrap();
        debug_assert!(
            previous >= bytes,
            "unlimited memory usage counter underflowed: current={previous}, release={bytes}"
        );
        let new_total = previous.saturating_sub(bytes);
        self.metrics.set_in_use(new_total as i64);
    }
}
