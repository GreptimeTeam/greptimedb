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
use std::cell::UnsafeCell;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicIsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use allocator_api2::alloc::{AllocError, Allocator, Global};
use allocator_api2::vec::Vec as AllocVec;

struct Account {
    id: usize,
    published: AtomicIsize,
}

enum Slot {
    Live(Weak<Account>),
    Free(Option<usize>),
}

#[derive(Default)]
struct Registry {
    slots: Vec<Slot>,
    free: Option<usize>,
}

fn slots() -> &'static Mutex<Registry> {
    static REGISTRY: OnceLock<Mutex<Registry>> = OnceLock::new();
    REGISTRY.get_or_init(|| Mutex::new(Registry::default()))
}

fn account(id: TrackAlloc) -> Option<Arc<Account>> {
    let registry = slots().lock().unwrap_or_else(|error| error.into_inner());
    match registry.slots.get(id.0) {
        Some(Slot::Live(account)) => account.upgrade(),
        _ => None,
    }
}

impl Drop for Account {
    fn drop(&mut self) {
        let mut registry = slots().lock().unwrap_or_else(|error| error.into_inner());
        let next = registry.free;
        let old = std::mem::replace(&mut registry.slots[self.id], Slot::Free(next));
        registry.free = Some(self.id);
        drop(registry);
        drop(old);
    }
}

/// Shared owner of an account for tracked allocations.
///
/// Allocator handles do not extend the account lifetime. Keep an owner alive
/// until all tracked allocations and their thread-local deltas are released.
#[derive(Clone)]
pub struct MemoryAccount {
    account: Arc<Account>,
}

impl Default for MemoryAccount {
    fn default() -> Self {
        let mut spare = Vec::new();
        loop {
            let mut registry = slots().lock().unwrap_or_else(|error| error.into_inner());
            if let Some(id) = registry.free {
                let Slot::Free(next) = registry.slots[id] else {
                    unreachable!();
                };
                registry.free = next;
                drop(registry);
                let account = Arc::new(Account {
                    id,
                    published: AtomicIsize::new(0),
                });
                let mut registry = slots().lock().unwrap_or_else(|error| error.into_inner());
                registry.slots[id] = Slot::Live(Arc::downgrade(&account));
                return Self { account };
            }
            if registry.slots.len() == registry.slots.capacity() {
                if spare.capacity() > registry.slots.len() {
                    spare.append(&mut registry.slots);
                    std::mem::swap(&mut registry.slots, &mut spare);
                } else {
                    let needed = registry.slots.len().saturating_add(1).saturating_mul(2);
                    drop(registry);
                    spare = Vec::with_capacity(needed);
                    continue;
                }
            }
            let id = registry.slots.len();
            registry.slots.push(Slot::Free(None));
            drop(registry);
            let account = Arc::new(Account {
                id,
                published: AtomicIsize::new(0),
            });
            let mut registry = slots().lock().unwrap_or_else(|error| error.into_inner());
            registry.slots[id] = Slot::Live(Arc::downgrade(&account));
            return Self { account };
        }
    }
}

impl MemoryAccount {
    /// Returns a copyable allocator that does not keep this account alive.
    pub fn allocator(&self) -> TrackAlloc {
        TrackAlloc(self.account.id)
    }

    /// Publishes the current thread's pending delta and returns the total.
    /// Concurrent, unpublished deltas are not part of this snapshot.
    pub fn requested(&self) -> usize {
        self.publish();
        self.account.published.load(Ordering::Relaxed).max(0) as usize
    }

    /// Publishes the calling thread's pending delta to the shared total, so a reader on another
    /// thread observes the bytes this thread charged and released.
    ///
    /// Only the calling thread's delta is published: a delta another thread has not published is
    /// not part of the total yet.
    pub fn publish(&self) {
        let delta = self.allocator().take_delta();
        if delta != 0 {
            self.account.published.fetch_add(delta, Ordering::Relaxed);
        }
    }
}

impl Drop for MemoryAccount {
    fn drop(&mut self) {
        self.publish();
    }
}

/// Copyable allocator handle for a [`MemoryAccount`].
///
/// The account must outlive every allocation made through this handle. Before
/// handing allocations to another thread, publish this thread's pending delta
/// with [`MemoryAccount::publish`] on this thread.
#[derive(Clone, Copy)]
pub struct TrackAlloc(usize);

/// Vector whose allocation capacity is charged to a [`MemoryAccount`].
pub type TrackVec<T> = AllocVec<T, TrackAlloc>;

thread_local! {
    static LOCAL: UnsafeCell<Vec<isize>> = const { UnsafeCell::new(Vec::new()) };
}

impl TrackAlloc {
    /// Creates an empty vector charged to this allocator.
    pub fn vec<T>(self) -> TrackVec<T> {
        TrackVec::new_in(self)
    }

    /// Creates a vector with at least `capacity` slots.
    pub fn vec_with_capacity<T>(self, capacity: usize) -> TrackVec<T> {
        TrackVec::with_capacity_in(capacity, self)
    }

    /// Creates `len` elements with `f`, passing this allocator to each call.
    pub fn vec_with<T>(self, len: usize, mut f: impl FnMut(&Self) -> T) -> TrackVec<T> {
        let mut values = self.vec_with_capacity(len);
        values.resize_with(len, || f(&self));
        values
    }

    #[inline(always)]
    fn charge(self, bytes: usize) {
        self.record(bytes as isize);
    }

    #[inline(always)]
    fn release(self, bytes: usize) {
        self.record((bytes as isize).wrapping_neg());
    }

    #[inline(always)]
    fn record(self, delta: isize) {
        if LOCAL
            .try_with(|local| {
                let found = unsafe {
                    let entries = &mut *local.get();
                    if let Some(balance) = entries.get_mut(self.0) {
                        *balance = balance.wrapping_add(delta);
                        true
                    } else {
                        false
                    }
                };
                if !found {
                    self.record_cold(local, delta);
                }
            })
            .is_err()
        {
            self.record_tls_destroyed(delta);
        }
    }

    #[cold]
    #[inline(never)]
    fn record_tls_destroyed(self, delta: isize) {
        let account = account(self).expect("tracked allocator owner must outlive its allocations");
        account.published.fetch_add(delta, Ordering::Relaxed);
    }

    #[cold]
    #[inline(never)]
    fn record_cold(self, local: &UnsafeCell<Vec<isize>>, delta: isize) {
        let mut entries = unsafe { std::mem::take(&mut *local.get()) };
        entries.resize(self.0 + 1, 0);
        entries[self.0] = delta;
        unsafe { *local.get() = entries };
    }

    fn take_delta(self) -> isize {
        LOCAL
            .try_with(|local| unsafe {
                (&mut *local.get())
                    .get_mut(self.0)
                    .map_or(0, std::mem::take)
            })
            .unwrap_or(0)
    }
}

// SAFETY: every request is forwarded to `Global`, so a block is only reported
// as allocated when `Global` allocated it, and the pointer and layout passed
// back to each method are the ones `Global` produced.
unsafe impl Allocator for TrackAlloc {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        let ptr = Global.allocate(layout)?;
        self.charge(layout.size());
        Ok(ptr)
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        unsafe { Global.deallocate(ptr, layout) };
        self.release(layout.size());
    }

    unsafe fn grow(
        &self,
        ptr: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> Result<NonNull<[u8]>, AllocError> {
        let ptr = unsafe { Global.grow(ptr, old_layout, new_layout)? };
        // `Allocator::grow` requires the new layout to be the larger one
        self.charge(new_layout.size() - old_layout.size());
        Ok(ptr)
    }

    unsafe fn shrink(
        &self,
        ptr: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> Result<NonNull<[u8]>, AllocError> {
        let ptr = unsafe { Global.shrink(ptr, old_layout, new_layout)? };
        // `Allocator::shrink` requires the new layout to be the smaller one
        self.release(old_layout.size() - new_layout.size());
        Ok(ptr)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Weak};

    use super::{MemoryAccount, Slot, slots};

    #[test]
    fn dropped_account_releases_its_registry_slot() {
        let account = MemoryAccount::default();
        let id = account.account.id;
        let old = Arc::downgrade(&account.account);
        drop(account);

        let registry = slots().lock().unwrap_or_else(|error| error.into_inner());
        if let Slot::Live(current) = &registry.slots[id] {
            assert!(!Weak::ptr_eq(current, &old));
        }
        assert_eq!(old.strong_count(), 0);
    }

    #[test]
    fn negative_snapshot_is_clamped_after_summing_deltas() {
        let account = MemoryAccount::default();
        account.allocator().release(64);
        assert_eq!(account.requested(), 0);
        account.allocator().charge(64);
        assert_eq!(account.requested(), 0);
    }
}
