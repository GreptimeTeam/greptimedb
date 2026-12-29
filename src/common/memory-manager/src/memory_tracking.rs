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
use std::cell::{Cell, UnsafeCell};
use std::fmt;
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
/// All allocations and thread-local deltas must be settled before the last
/// account owner is dropped. Allocator handles do not extend its lifetime.
#[derive(Clone)]
pub struct MemoryAccount {
    account: Arc<Account>,
}

impl fmt::Debug for MemoryAccount {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Runtime account state must not affect execution plan debug output.
        f.debug_struct("MemoryAccount").finish_non_exhaustive()
    }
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

impl Drop for MemoryAccount {
    fn drop(&mut self) {
        self.publish();
    }
}

impl MemoryAccount {
    /// Returns a copyable allocator handle that does not keep this account alive.
    ///
    /// All allocations using the handle must be released and every thread-local
    /// delta published before the last account owner is dropped.
    pub fn allocator(&self) -> TrackAlloc {
        TrackAlloc(self.account.id)
    }

    /// Publishes the current thread’s delta for this account.
    ///
    /// Returns the signed delta published by this call, not the account total.
    pub fn publish(&self) -> isize {
        let delta = self.allocator().take_delta();
        if delta != 0 {
            self.account.published.fetch_add(delta, Ordering::Relaxed);
        }
        delta
    }

    /// Returns the published allocation total, including the current thread’s delta.
    pub fn requested(&self) -> usize {
        // Unpublished concurrent deltas are not part of this snapshot.
        self.signed_requested().max(0) as usize
    }

    fn signed_requested(&self) -> isize {
        self.publish();
        self.account.published.load(Ordering::Relaxed)
    }
}

/// Copyable allocation handle for a [`MemoryAccount`].
///
/// The handle does not extend the account lifetime. All allocations made
/// through it must be released and every thread-local delta published before
/// the last account owner is dropped.
#[derive(Clone, Copy)]
pub struct TrackAlloc(usize);

/// Vector whose allocation capacity is charged to a [`MemoryAccount`].
pub type TrackVec<T> = AllocVec<T, TrackAlloc>;

thread_local! {
    static LOCAL: UnsafeCell<Vec<isize>> = const { UnsafeCell::new(Vec::new()) };
    static TICKS: Cell<usize> = const { Cell::new(0) };
}

/// Publishes between opportunistic trims of the thread-local delta vector.
const TRIM_INTERVAL: usize = 4096;

/// Entries kept above the last non-zero delta, so that a nearby account id does
/// not immediately regrow the vector.
const TRIM_HEADROOM: usize = 64;

/// Unused capacity, in entries, worth a reallocation.
const TRIM_THRESHOLD: usize = 1024;

impl TrackAlloc {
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
                if (&*local.get()).capacity() >= TRIM_THRESHOLD && trim_due() {
                    trim_tail(local);
                }
                (&mut *local.get())
                    .get_mut(self.0)
                    .map_or(0, std::mem::take)
            })
            .unwrap_or(0)
    }
}

#[inline]
fn trim_due() -> bool {
    TICKS
        .try_with(|ticks| {
            let next = ticks.get().wrapping_add(1);
            ticks.set(next);
            next.is_multiple_of(TRIM_INTERVAL)
        })
        .unwrap_or(false)
}

#[cold]
#[inline(never)]
fn trim_tail(local: &UnsafeCell<Vec<isize>>) {
    let mut entries = unsafe { std::mem::take(&mut *local.get()) };
    let live = entries
        .iter()
        .rposition(|balance| *balance != 0)
        .map_or(0, |index| index + 1);
    let keep = live.saturating_add(TRIM_HEADROOM);
    let capacity = entries.capacity();
    let unused = capacity.saturating_sub(keep);
    if unused >= TRIM_THRESHOLD && unused >= keep {
        entries.truncate(keep);
        entries.shrink_to(keep);
    }
    unsafe { *local.get() = entries };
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
    use std::alloc::Layout;
    use std::cell::RefCell;
    use std::mem::size_of;
    use std::sync::{Arc, Weak, mpsc};

    use allocator_api2::alloc::Allocator;

    use super::{LOCAL, MemoryAccount, Slot, TRIM_INTERVAL, TrackAlloc, TrackVec, slots};

    #[test]
    fn dropping_account_publishes_allocation_before_live_writer_exits() {
        let tracker = MemoryAccount::default();
        let writer_account = tracker.clone();
        let (values_tx, values_rx) = std::sync::mpsc::channel();
        let (exit_tx, exit_rx) = std::sync::mpsc::channel();
        let writer = std::thread::spawn(move || {
            let values = TrackVec::<u8>::with_capacity_in(64, writer_account.allocator());
            drop(writer_account);
            values_tx.send(values).unwrap();
            let _ = exit_rx.recv();
        });

        let values = values_rx.recv().unwrap();
        assert!(values.capacity() > 0);
        assert_eq!(tracker.requested(), values.capacity());
        drop(values);
        assert_eq!(tracker.requested(), 0);
        exit_tx.send(()).unwrap();
        writer.join().unwrap();
    }

    #[test]
    fn take_delta_trims_zero_tail_after_interval() {
        std::thread::spawn(|| {
            let capacity = || LOCAL.with(|local| unsafe { (&*local.get()).capacity() });
            let drain = TrackAlloc(0);
            let pending_up = TrackAlloc(1);
            let pending_down = TrackAlloc(3);
            let high = TrackAlloc(2048);
            pending_up.charge(256);
            pending_down.release(16);
            high.charge(128);
            let large = capacity();
            assert!(large > 2048);

            assert_eq!(high.take_delta(), 128);

            for _ in 1..TRIM_INTERVAL - 1 {
                drain.take_delta();
            }
            assert_eq!(capacity(), large);
            drain.take_delta();
            assert!(capacity() < large);

            assert_eq!(pending_up.take_delta(), 256);
            assert_eq!(pending_down.take_delta(), -16);
            assert_eq!(high.take_delta(), 0);
            high.charge(8);
            assert!(capacity() > 2048);
            assert_eq!(high.take_delta(), 8);
        })
        .join()
        .unwrap();
    }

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
    fn live_accounts_have_distinct_registry_slots() {
        let accounts: Vec<_> = (0..128).map(|_| MemoryAccount::default()).collect();
        let mut ids: Vec<_> = accounts.iter().map(|account| account.account.id).collect();
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(ids.len(), accounts.len());

        for account in &accounts {
            let registered = super::account(account.allocator()).unwrap();
            assert!(Arc::ptr_eq(&registered, &account.account));
        }
    }

    #[test]
    fn negative_snapshot_is_clamped_after_summing_deltas() {
        let account = MemoryAccount::default();
        account.allocator().release(64);
        assert_eq!(account.publish(), -64);
        assert_eq!(account.requested(), 0);
        account.allocator().charge(64);
        assert_eq!(account.publish(), 64);
        assert_eq!(account.requested(), 0);
    }

    #[test]
    fn debug_does_not_include_runtime_account_state() {
        let account = MemoryAccount::default();
        let before = format!("{account:?}");
        let values = TrackVec::<u8>::with_capacity_in(64, account.allocator());
        assert_eq!(before, "MemoryAccount { .. }");
        assert_eq!(format!("{account:?}"), before);
        drop(values);
        assert_eq!(account.requested(), 0);
    }

    #[test]
    fn cross_thread_release_before_allocation_publish_preserves_signed_total() {
        let account = MemoryAccount::default();
        let writer_account = account.clone();
        let (values_tx, values_rx) = mpsc::channel();
        let (publish_tx, publish_rx) = mpsc::channel();
        let writer = std::thread::spawn(move || {
            let values = TrackVec::<u8>::with_capacity_in(64, writer_account.allocator());
            values_tx.send(values).unwrap();
            publish_rx.recv().unwrap();
            writer_account.publish()
        });

        let values = values_rx.recv().unwrap();
        let bytes = values.capacity();
        assert!(bytes > 0);
        drop(values);
        assert_eq!(account.publish(), -(bytes as isize));
        assert_eq!(account.requested(), 0);
        publish_tx.send(()).unwrap();
        assert_eq!(writer.join().unwrap(), bytes as isize);
        assert_eq!(account.requested(), 0);
    }

    #[test]
    fn completed_account_lifetimes_do_not_leak_deltas() {
        let account = MemoryAccount::default();
        let writer_account = account.clone();
        let allocator = account.allocator();
        let values = TrackVec::<u8>::with_capacity_in(64, allocator);
        let bytes = values.capacity();
        assert!(bytes > 0);
        assert_eq!(account.publish(), bytes as isize);

        let worker = std::thread::spawn(move || {
            drop(values);
            writer_account.publish()
        });
        assert_eq!(worker.join().unwrap(), -(bytes as isize));
        assert_eq!(account.requested(), 0);
        drop(account);

        let replacement = MemoryAccount::default();
        assert_eq!(replacement.requested(), 0);
        let values = TrackVec::<u8>::with_capacity_in(32, replacement.allocator());
        assert_eq!(replacement.requested(), values.capacity());
        drop(values);
        assert_eq!(replacement.requested(), 0);
    }

    #[test]
    fn release_after_tls_destruction_updates_published_total() {
        thread_local! {
            static LATE_DROP: RefCell<Option<(TrackVec<u8>, MemoryAccount)>> = const { RefCell::new(None) };
        }

        let account = MemoryAccount::default();
        let writer_account = account.clone();
        let (ready_tx, ready_rx) = mpsc::channel();
        let (exit_tx, exit_rx) = mpsc::channel();
        let writer = std::thread::spawn(move || {
            // Register this destructor before LOCAL, so it releases the vector after LOCAL dies.
            LATE_DROP.with(|value| assert!(value.borrow().is_none()));
            let values = TrackVec::<u8>::with_capacity_in(64, writer_account.allocator());
            let bytes = values.capacity();
            assert_eq!(writer_account.publish(), bytes as isize);
            LATE_DROP.with(|value| *value.borrow_mut() = Some((values, writer_account)));
            ready_tx.send(bytes).unwrap();
            exit_rx.recv().unwrap();
        });

        let bytes = ready_rx.recv().unwrap();
        assert!(bytes > 0);
        assert_eq!(account.requested(), bytes);
        exit_tx.send(()).unwrap();
        writer.join().unwrap();
        assert_eq!(account.requested(), 0);
    }

    #[test]
    fn tracks_growth_of_cloned_containers() {
        let account = MemoryAccount::default();
        let allocator = account.allocator();
        assert_eq!(account.requested(), 0);

        let mut first: TrackVec<u8> = TrackVec::new_in(allocator);
        first.extend(0..128);
        let mut second = first.clone();
        let cloned_bytes = first.capacity() + second.capacity();
        assert_eq!(account.requested(), cloned_bytes);

        second.resize(1024, 0);
        assert_eq!(account.requested(), first.capacity() + second.capacity());
        assert!(account.requested() > cloned_bytes);
        assert_eq!(account.clone().requested(), account.requested());
        drop(second);
        assert_eq!(account.requested(), first.capacity());
        drop(first);
        assert_eq!(account.requested(), 0);
    }

    #[test]
    fn clear_retains_bytes_and_shrink_regrowth_drop_update_them() {
        let account = MemoryAccount::default();
        let mut values: TrackVec<u64> = TrackVec::new_in(account.allocator());
        values.extend(0..64);
        let allocated = values.capacity() * size_of::<u64>();
        assert_eq!(account.requested(), allocated);

        values.clear();
        assert_eq!(account.requested(), allocated);
        assert_eq!(values.capacity() * size_of::<u64>(), allocated);

        values.extend(0..64);
        values.truncate(8);
        values.shrink_to_fit();
        let capacity_bytes = values.capacity() * size_of::<u64>();
        assert!(capacity_bytes > 0 && capacity_bytes < allocated);
        assert_eq!(account.requested(), capacity_bytes);

        values.extend(0..128);
        let regrown_bytes = values.capacity() * size_of::<u64>();
        assert!(regrown_bytes > capacity_bytes);
        assert_eq!(account.requested(), regrown_bytes);
        drop(values);
        assert_eq!(account.requested(), 0);
    }

    #[test]
    fn tracks_mixed_vec_and_map_on_one_account() {
        let account = MemoryAccount::default();
        let allocator = account.allocator();
        let mut values: TrackVec<u64> = TrackVec::new_in(allocator);
        let mut map: hashbrown::HashMap<u64, u64, hashbrown::DefaultHashBuilder, TrackAlloc> =
            hashbrown::HashMap::new_in(allocator);
        assert_eq!(account.requested(), 0);

        let mut vec_bytes = 0;
        for value in 0..64 {
            values.push(value);
            let grown = values.capacity() * size_of::<u64>();
            assert_eq!(account.requested(), grown);
            assert!(grown >= vec_bytes);
            vec_bytes = grown;
        }
        assert!(vec_bytes > 0);

        for key in 0..32 {
            map.insert(key, key * 2);
            assert_eq!(account.requested(), vec_bytes + map.allocation_size());
        }
        let map_bytes = map.allocation_size();
        assert!(map_bytes > 0);
        assert_eq!(account.requested(), vec_bytes + map_bytes);

        values.clear();
        map.clear();
        assert_eq!(values.capacity() * size_of::<u64>(), vec_bytes);
        assert_eq!(map.allocation_size(), map_bytes);
        assert_eq!(account.requested(), vec_bytes + map_bytes);

        drop(map);
        assert_eq!(account.requested(), vec_bytes);
        drop(values);
        assert_eq!(account.requested(), 0);
    }

    #[test]
    fn nested_vectors_track_growth_shrink_and_drop() {
        let account = MemoryAccount::default();
        let other = MemoryAccount::default();
        let allocator = account.allocator();
        let mut other_values: TrackVec<u64> = TrackVec::new_in(other.allocator());
        assert_eq!(other_values.capacity(), 0);
        other_values.push(7);
        let other_bytes = other_values.capacity() * size_of::<u64>();

        let mut values: TrackVec<TrackVec<u64>> = TrackVec::with_capacity_in(3, allocator);
        values.resize_with(3, || TrackVec::new_in(allocator));
        assert_eq!(values.len(), 3);
        assert!(values.iter().all(|inner| inner.capacity() == 0));
        let outer_bytes = values.capacity() * size_of::<TrackVec<u64>>();
        assert_eq!(account.requested(), outer_bytes);
        assert_eq!(other.requested(), other_bytes);

        for (index, inner) in values.iter_mut().enumerate() {
            inner.extend(0..((index + 1) * 32) as u64);
        }
        let inner_bytes = |values: &TrackVec<TrackVec<u64>>| {
            values.iter().map(|v| v.capacity()).sum::<usize>() * size_of::<u64>()
        };
        let grown = outer_bytes + inner_bytes(&values);
        assert!(grown > outer_bytes);
        assert_eq!(account.requested(), grown);
        assert_eq!(other.requested(), other_bytes);

        values[1].clear();
        assert_eq!(account.requested(), grown);
        values[1].shrink_to_fit();
        let shrunk = outer_bytes + inner_bytes(&values);
        assert!(shrunk < grown);
        assert_eq!(account.requested(), shrunk);

        values.pop();
        let popped = outer_bytes + inner_bytes(&values);
        assert!(popped < shrunk);
        assert_eq!(account.requested(), popped);
        drop(values);
        assert_eq!(account.requested(), 0);
        assert_eq!(other.requested(), other_bytes);
        drop(other_values);
        assert_eq!(other.requested(), 0);
    }

    #[test]
    fn tracks_direct_operations() {
        let account = MemoryAccount::default();
        let allocator = account.allocator();
        let layout = Layout::from_size_align(16, 8).unwrap();
        let ptr = allocator.allocate_zeroed(layout).unwrap();
        assert_eq!(account.requested(), 16);
        let bytes = unsafe { std::slice::from_raw_parts(ptr.cast::<u8>().as_ptr(), ptr.len()) };
        assert!(bytes.iter().all(|&byte| byte == 0));

        let grown_layout = Layout::from_size_align(32, 8).unwrap();
        let grown = unsafe { allocator.grow_zeroed(ptr.cast(), layout, grown_layout) }.unwrap();
        assert_eq!(account.requested(), 32);
        let bytes = unsafe { std::slice::from_raw_parts(grown.cast::<u8>().as_ptr(), grown.len()) };
        assert!(bytes[16..].iter().all(|&byte| byte == 0));

        let shrunk_layout = Layout::from_size_align(8, 8).unwrap();
        let shrunk =
            unsafe { allocator.shrink(grown.cast(), grown_layout, shrunk_layout) }.unwrap();
        assert_eq!(account.requested(), 8);

        unsafe { allocator.deallocate(shrunk.cast(), shrunk_layout) };
        assert_eq!(account.requested(), 0);
    }

    #[test]
    fn failed_grow_leaves_requested_bytes_unchanged() {
        let account = MemoryAccount::default();
        let allocator = account.allocator();
        let layout = Layout::from_size_align(64, 8).unwrap();
        let ptr = std::hint::black_box(allocator.allocate(layout).unwrap());
        assert_eq!(account.requested(), 64);

        let huge = Layout::from_size_align((isize::MAX as usize) & !7, 8).unwrap();
        let grown = std::hint::black_box(unsafe { allocator.grow(ptr.cast(), layout, huge) });
        assert!(grown.is_err());
        assert_eq!(account.requested(), 64);

        unsafe { allocator.deallocate(ptr.cast(), layout) };
        assert_eq!(account.requested(), 0);
    }
}
