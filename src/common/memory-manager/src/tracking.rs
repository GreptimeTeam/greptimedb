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

use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use allocator_api2::alloc::{AllocError, Allocator, Global, Layout};

/// An [`allocator_api2::vec::Vec`] whose heap buffer is allocated through [`TrackAlloc`].
pub type TrackedVec<T> = allocator_api2::vec::Vec<T, TrackAlloc>;

/// An [`Allocator`] that forwards every request to [`Global`] and tracks the
/// total number of requested bytes.
///
/// Clones share one counter, so long-lived state can own a [`TrackedVec`] while
/// temporary vectors borrow the same allocator with
/// `allocator_api2::vec::Vec::new_in(&alloc)`.
/// Updates and reads use relaxed atomic operations, so the value is a
/// best-effort observation, not a synchronization point.
///
/// # Example
///
/// ```
/// use common_memory_manager::{TrackAlloc, TrackedVec};
///
/// let alloc = TrackAlloc::default();
/// let mut state: TrackedVec<u8> = TrackedVec::new_in(alloc.clone());
/// state.extend(0..64);
/// let state_bytes = alloc.requested_bytes();
///
/// {
///     let mut scratch = allocator_api2::vec::Vec::new_in(&alloc);
///     scratch.extend(0_u64..512);
///     assert!(alloc.requested_bytes() > state_bytes);
/// }
///
/// assert_eq!(alloc.requested_bytes(), state_bytes);
/// drop(state);
/// assert_eq!(alloc.requested_bytes(), 0);
/// ```
#[derive(Clone, Debug, Default)]
pub struct TrackAlloc {
    requested_bytes: Arc<AtomicUsize>,
}

impl TrackAlloc {
    /// Returns the total number of bytes currently requested from this
    /// allocator and its clones.
    pub fn requested_bytes(&self) -> usize {
        self.requested_bytes.load(Ordering::Relaxed)
    }
}

// SAFETY: Every method forwards its arguments unchanged to the corresponding
// [`Global`] method, which upholds the [`Allocator`] contract.
unsafe impl Allocator for TrackAlloc {
    #[inline]
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        let ptr = Global.allocate(layout)?;
        self.requested_bytes
            .fetch_add(layout.size(), Ordering::Relaxed);
        Ok(ptr)
    }

    #[inline]
    fn allocate_zeroed(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        let ptr = Global.allocate_zeroed(layout)?;
        self.requested_bytes
            .fetch_add(layout.size(), Ordering::Relaxed);
        Ok(ptr)
    }

    /// # Safety
    ///
    /// `ptr` must denote a block of memory currently allocated via this
    /// allocator, and `layout` must fit that block.
    #[inline]
    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        // SAFETY: Forwarded to [`Global`] with the caller's preconditions.
        unsafe { Global.deallocate(ptr, layout) };
        self.requested_bytes
            .fetch_sub(layout.size(), Ordering::Relaxed);
    }

    /// # Safety
    ///
    /// `ptr` must denote a block of memory currently allocated via this
    /// allocator, `old_layout` must fit that block, and `new_layout.size()`
    /// must be greater than or equal to `old_layout.size()`.
    #[inline]
    unsafe fn grow(
        &self,
        ptr: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> Result<NonNull<[u8]>, AllocError> {
        // SAFETY: Forwarded to [`Global`] with the caller's preconditions.
        let new_ptr = unsafe { Global.grow(ptr, old_layout, new_layout) }?;
        self.requested_bytes.fetch_add(
            new_layout.size().saturating_sub(old_layout.size()),
            Ordering::Relaxed,
        );
        Ok(new_ptr)
    }

    /// # Safety
    ///
    /// `ptr` must denote a block of memory currently allocated via this
    /// allocator, `old_layout` must fit that block, and `new_layout.size()`
    /// must be greater than or equal to `old_layout.size()`.
    #[inline]
    unsafe fn grow_zeroed(
        &self,
        ptr: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> Result<NonNull<[u8]>, AllocError> {
        // SAFETY: Forwarded to [`Global`] with the caller's preconditions.
        let new_ptr = unsafe { Global.grow_zeroed(ptr, old_layout, new_layout) }?;
        self.requested_bytes.fetch_add(
            new_layout.size().saturating_sub(old_layout.size()),
            Ordering::Relaxed,
        );
        Ok(new_ptr)
    }

    /// # Safety
    ///
    /// `ptr` must denote a block of memory currently allocated via this
    /// allocator, `old_layout` must fit that block, and `new_layout.size()`
    /// must be smaller than or equal to `old_layout.size()`.
    #[inline]
    unsafe fn shrink(
        &self,
        ptr: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> Result<NonNull<[u8]>, AllocError> {
        // SAFETY: Forwarded to [`Global`] with the caller's preconditions.
        let new_ptr = unsafe { Global.shrink(ptr, old_layout, new_layout) }?;
        self.requested_bytes.fetch_sub(
            old_layout.size().saturating_sub(new_layout.size()),
            Ordering::Relaxed,
        );
        Ok(new_ptr)
    }
}

#[cfg(test)]
mod tests {
    use std::mem::size_of;

    use super::*;

    #[test]
    fn tracks_growth_of_cloned_containers() {
        let allocator = TrackAlloc::default();
        assert_eq!(allocator.requested_bytes(), 0);

        let mut first: TrackedVec<u8> = TrackedVec::new_in(allocator.clone());
        first.extend(0..128);
        let mut second = first.clone();
        let cloned_bytes = first.capacity() + second.capacity();
        assert_eq!(allocator.requested_bytes(), cloned_bytes);

        second.resize(1024, 0);
        assert_eq!(
            allocator.requested_bytes(),
            first.capacity() + second.capacity()
        );
        assert!(allocator.requested_bytes() > cloned_bytes);
        assert_eq!(
            allocator.clone().requested_bytes(),
            allocator.requested_bytes()
        );
    }

    #[test]
    fn clear_retains_bytes_and_shrink_drop_release_them() {
        let allocator = TrackAlloc::default();
        let mut values: TrackedVec<u64> = TrackedVec::new_in(allocator.clone());
        values.extend(0..64);
        let allocated = values.capacity() * size_of::<u64>();
        assert_eq!(allocator.requested_bytes(), allocated);

        values.clear();
        assert_eq!(allocator.requested_bytes(), allocated);
        assert_eq!(values.capacity() * size_of::<u64>(), allocated);

        values.extend(0..64);
        values.truncate(8);
        values.shrink_to_fit();
        let capacity_bytes = values.capacity() * size_of::<u64>();
        assert!(capacity_bytes > 0 && capacity_bytes < allocated);
        assert_eq!(allocator.requested_bytes(), capacity_bytes);

        drop(values);
        assert_eq!(allocator.requested_bytes(), 0);
    }

    #[test]
    fn tracks_mixed_vec_and_map_on_one_counter() {
        let allocator = TrackAlloc::default();
        let mut values: TrackedVec<u64> = TrackedVec::new_in(allocator.clone());
        let mut map: hashbrown::HashMap<u64, u64, hashbrown::DefaultHashBuilder, TrackAlloc> =
            hashbrown::HashMap::new_in(allocator.clone());
        assert_eq!(allocator.requested_bytes(), 0);

        let mut vec_bytes = 0;
        for value in 0..64 {
            values.push(value);
            let grown = values.capacity() * size_of::<u64>();
            assert_eq!(allocator.requested_bytes(), grown);
            assert!(grown >= vec_bytes);
            vec_bytes = grown;
        }
        assert!(vec_bytes > 0);

        for key in 0..32 {
            map.insert(key, key * 2);
            assert_eq!(
                allocator.requested_bytes(),
                vec_bytes + map.allocation_size()
            );
        }
        let map_bytes = map.allocation_size();
        assert!(map_bytes > 0);
        assert_eq!(allocator.requested_bytes(), vec_bytes + map_bytes);

        values.clear();
        map.clear();
        assert_eq!(values.capacity() * size_of::<u64>(), vec_bytes);
        assert_eq!(map.allocation_size(), map_bytes);
        assert_eq!(allocator.requested_bytes(), vec_bytes + map_bytes);

        drop(map);
        assert_eq!(allocator.requested_bytes(), vec_bytes);
        drop(values);
        assert_eq!(allocator.requested_bytes(), 0);
    }

    #[test]
    fn tracks_direct_operations() {
        let allocator = TrackAlloc::default();
        let layout = Layout::from_size_align(16, 8).unwrap();
        let ptr = allocator.allocate_zeroed(layout).unwrap();
        assert_eq!(allocator.requested_bytes(), 16);

        let grown_layout = Layout::from_size_align(32, 8).unwrap();
        let grown = unsafe { allocator.grow_zeroed(ptr.cast(), layout, grown_layout) }.unwrap();
        assert_eq!(allocator.requested_bytes(), 32);
        let bytes = unsafe { std::slice::from_raw_parts(grown.cast::<u8>().as_ptr(), grown.len()) };
        assert!(bytes[16..].iter().all(|&byte| byte == 0));

        let shrunk_layout = Layout::from_size_align(8, 8).unwrap();
        let shrunk =
            unsafe { allocator.shrink(grown.cast(), grown_layout, shrunk_layout) }.unwrap();
        assert_eq!(allocator.requested_bytes(), 8);

        unsafe { allocator.deallocate(shrunk.cast(), shrunk_layout) };
        assert_eq!(allocator.requested_bytes(), 0);
    }

    #[test]
    fn failed_grow_leaves_requested_bytes_unchanged() {
        let allocator = TrackAlloc::default();
        let layout = Layout::from_size_align(64, 8).unwrap();
        let ptr = allocator.allocate(layout).unwrap();
        assert_eq!(allocator.requested_bytes(), 64);

        let huge = Layout::from_size_align((isize::MAX as usize) & !7, 8).unwrap();
        let grown = unsafe { allocator.grow(ptr.cast(), layout, huge) };
        assert!(grown.is_err());
        assert_eq!(allocator.requested_bytes(), 64);

        unsafe { allocator.deallocate(ptr.cast(), layout) };
        assert_eq!(allocator.requested_bytes(), 0);
    }
}
