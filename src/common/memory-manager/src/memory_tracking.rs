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

// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::alloc::Layout;
use std::cell::Cell;
use std::fmt;
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicIsize, Ordering};

use allocator_api2::alloc::{AllocError, Allocator, Global};

/// Net requested bytes from completed operations, shared across worker threads.
/// The owner must measure both allocation and release, including its final drop.
/// This is a capacity counter, not a memory reservation.
#[derive(Clone, Default)]
pub struct MemoryAccount(Arc<AtomicIsize>);

impl fmt::Debug for MemoryAccount {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Runtime account state must not affect execution plan debug output.
        f.debug_struct("MemoryAccount").finish_non_exhaustive()
    }
}

impl MemoryAccount {
    /// Attribute one synchronous operation to this account, excluding nested calls.
    /// Never return a future expecting its polls to be measured.
    #[inline]
    pub fn measure<R>(&self, f: impl FnOnce() -> R) -> R {
        let _measurement = Measurement {
            account: self,
            outer: DELTA.take(),
        };
        f()
    }

    /// Excludes operations still in progress. A release can complete before
    /// the operation that allocated its buffer on another thread.
    pub fn requested(&self) -> usize {
        self.0.load(Ordering::Relaxed).max(0) as usize
    }
}

thread_local! {
    // No account IDs or per-worker tables. Unmeasured activity is never published.
    static DELTA: Cell<isize> = const { Cell::new(0) };
}

struct Measurement<'a> {
    account: &'a MemoryAccount,
    outer: isize,
}

impl Drop for Measurement<'_> {
    #[inline]
    fn drop(&mut self) {
        let delta = DELTA.replace(self.outer);
        if delta != 0 {
            self.account.0.fetch_add(delta, Ordering::Relaxed);
        }
    }
}

/// Stateless allocator. Operations are attributed to the innermost measurement.
#[derive(Clone, Copy, Default, Debug)]
pub struct TrackAlloc;

/// A vector with no per-buffer accounting fields.
pub type TrackVec<T> = allocator_api2::vec::Vec<T, TrackAlloc>;

/// Constructors for collections whose inherent constructors use `Global`.
pub trait CollectionInit: Sized {
    fn new() -> Self;
    fn with_capacity(capacity: usize) -> Self;
}

impl<T> CollectionInit for TrackVec<T> {
    fn new() -> Self {
        Self::new_in(TrackAlloc)
    }
    fn with_capacity(capacity: usize) -> Self {
        Self::with_capacity_in(capacity, TrackAlloc)
    }
}

#[inline]
fn record_allocated(bytes: usize) {
    DELTA.with(|delta| delta.set(delta.get().wrapping_add(bytes as isize)));
}

#[inline]
fn record_freed(bytes: usize) {
    DELTA.with(|delta| delta.set(delta.get().wrapping_sub(bytes as isize)));
}

// SAFETY: every request is forwarded to `Global`, so a block is only reported
// as allocated when `Global` allocated it, and the pointer and layout passed
// back to each method are the ones `Global` produced.
unsafe impl Allocator for TrackAlloc {
    #[inline]
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        let ptr = Global.allocate(layout)?;
        record_allocated(layout.size());
        Ok(ptr)
    }

    #[inline]
    fn allocate_zeroed(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        let ptr = Global.allocate_zeroed(layout)?;
        record_allocated(layout.size());
        Ok(ptr)
    }

    #[inline]
    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        unsafe { Global.deallocate(ptr, layout) };
        record_freed(layout.size());
    }

    #[inline]
    unsafe fn grow(
        &self,
        ptr: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> Result<NonNull<[u8]>, AllocError> {
        let ptr = unsafe { Global.grow(ptr, old_layout, new_layout)? };
        record_allocated(new_layout.size() - old_layout.size());
        Ok(ptr)
    }

    #[inline]
    unsafe fn grow_zeroed(
        &self,
        ptr: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> Result<NonNull<[u8]>, AllocError> {
        let ptr = unsafe { Global.grow_zeroed(ptr, old_layout, new_layout)? };
        record_allocated(new_layout.size() - old_layout.size());
        Ok(ptr)
    }

    #[inline]
    unsafe fn shrink(
        &self,
        ptr: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> Result<NonNull<[u8]>, AllocError> {
        let ptr = unsafe { Global.shrink(ptr, old_layout, new_layout)? };
        record_freed(old_layout.size() - new_layout.size());
        Ok(ptr)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nested_measurements_restore_the_caller_on_unwind() {
        assert_eq!(size_of::<TrackVec<u8>>(), size_of::<Vec<u8>>());
        let outer = MemoryAccount::default();
        let inner = MemoryAccount::default();
        let _outside = TrackVec::<u8>::with_capacity(128);
        let mut retained = TrackVec::<u8>::new();
        let values = outer.measure(|| {
            let mut values = TrackVec::<u8>::with_capacity(32);
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                inner.measure(|| {
                    retained.reserve_exact(16);
                    panic!("interrupted");
                });
            }));
            assert!(result.is_err());
            values.reserve_exact(64);
            values
        });
        assert_eq!(outer.requested(), values.capacity());
        assert_eq!(inner.requested(), retained.capacity());
        inner.measure(|| drop(retained));
        outer.measure(|| drop(values));
        assert_eq!(inner.requested(), 0);
        assert_eq!(outer.requested(), 0);
    }

    #[test]
    fn release_can_complete_before_allocation_is_published() {
        let account = MemoryAccount::default();
        account.measure(|| {
            let values = TrackVec::<u8>::with_capacity(64);
            std::thread::scope(|s| {
                s.spawn(|| account.measure(|| drop(values)));
            });
            assert_eq!(account.requested(), 0);
        });
        assert_eq!(account.requested(), 0);
        let set = account.measure(|| {
            let mut set = hashbrown::HashSet::new_in(TrackAlloc);
            set.insert(1);
            set
        });
        assert_eq!(account.requested(), set.allocation_size());
        account.measure(|| drop(set));
        assert_eq!(account.requested(), 0);
    }

    #[test]
    fn failed_grow_preserves_accounting_before_successful_resize() {
        let account = MemoryAccount::default();
        let layout = Layout::new::<[u64; 8]>();
        let ptr = account
            .measure(|| TrackAlloc.allocate_zeroed(layout))
            .unwrap();
        assert_eq!(account.requested(), 64);
        let huge = Layout::from_size_align((isize::MAX as usize) & !7, 8).unwrap();
        // SAFETY: each resize uses the live block and its current layout.
        unsafe {
            let grown = account.measure(|| TrackAlloc.grow(ptr.cast(), layout, huge));
            assert!(grown.is_err());
            assert_eq!(account.requested(), 64);
            let larger = Layout::new::<[u64; 16]>();
            let ptr = account
                .measure(|| TrackAlloc.grow_zeroed(ptr.cast(), layout, larger))
                .unwrap();
            assert_eq!(account.requested(), 128);
            let smaller = Layout::new::<[u64; 4]>();
            let ptr = account
                .measure(|| TrackAlloc.shrink(ptr.cast(), larger, smaller))
                .unwrap();
            assert_eq!(account.requested(), 32);
            account.measure(|| TrackAlloc.deallocate(ptr.cast(), smaller));
        }
        assert_eq!(account.requested(), 0);
    }
}
