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

/// An [`allocator_api2::vec::Vec`] whose heap buffer is allocated through [`AtomicTrackAlloc`].
pub type AtomicTrackVec<T> = allocator_api2::vec::Vec<T, AtomicTrackAlloc>;

/// An [`Allocator`] that forwards every request to [`Global`] and tracks the
/// total number of requested bytes.
///
/// Clones share one counter, so long-lived state can own an [`AtomicTrackVec`] while
/// temporary vectors borrow the same allocator with
/// `allocator_api2::vec::Vec::new_in(&alloc)`.
/// Updates and reads use relaxed atomic operations, so the value is a
/// best-effort observation, not a synchronization point.
///
/// # Example
///
/// ```
/// use common_memory_manager::{AtomicTrackAlloc, AtomicTrackVec};
///
/// let alloc = AtomicTrackAlloc::default();
/// let mut state: AtomicTrackVec<u8> = alloc.vec();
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
pub struct AtomicTrackAlloc {
    requested_bytes: Arc<AtomicUsize>,
}

impl AtomicTrackAlloc {
    /// Creates an empty vector charged to this allocator without allocating a buffer.
    pub fn vec<T>(&self) -> AtomicTrackVec<T> {
        AtomicTrackVec::new_in(self.clone())
    }

    /// Creates an empty vector with at least `capacity` slots charged to this allocator.
    pub fn vec_with_capacity<T>(&self, capacity: usize) -> AtomicTrackVec<T> {
        AtomicTrackVec::with_capacity_in(capacity, self.clone())
    }

    /// Creates `len` elements with `f`, passing this allocator to each call.
    pub fn vec_with<T>(&self, len: usize, mut f: impl FnMut(&Self) -> T) -> AtomicTrackVec<T> {
        let mut values = self.vec_with_capacity(len);
        values.resize_with(len, || f(self));
        values
    }

    /// Returns the total number of bytes currently requested from this
    /// allocator and its clones.
    pub fn requested_bytes(&self) -> usize {
        self.requested_bytes.load(Ordering::Relaxed)
    }
}

// SAFETY: Every method forwards its arguments unchanged to the corresponding
// [`Global`] method, which upholds the [`Allocator`] contract.
unsafe impl Allocator for AtomicTrackAlloc {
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
        let allocator = AtomicTrackAlloc::default();
        assert_eq!(allocator.requested_bytes(), 0);

        let mut first: AtomicTrackVec<u8> = AtomicTrackVec::new_in(allocator.clone());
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
        let allocator = AtomicTrackAlloc::default();
        let mut values: AtomicTrackVec<u64> = AtomicTrackVec::new_in(allocator.clone());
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
        let allocator = AtomicTrackAlloc::default();
        let mut values: AtomicTrackVec<u64> = AtomicTrackVec::new_in(allocator.clone());
        let mut map: hashbrown::HashMap<u64, u64, hashbrown::DefaultHashBuilder, AtomicTrackAlloc> =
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
    fn nested_vectors_track_growth_shrink_and_drop() {
        let allocator = AtomicTrackAlloc::default();
        let other = AtomicTrackAlloc::default();
        let mut other_values: AtomicTrackVec<u64> = other.vec();
        assert_eq!(other_values.capacity(), 0);
        other_values.push(7);
        let other_bytes = other_values.capacity() * size_of::<u64>();

        let mut values: AtomicTrackVec<AtomicTrackVec<u64>> =
            allocator.vec_with(3, |allocator| allocator.vec());
        assert_eq!(values.len(), 3);
        assert!(values.iter().all(|inner| inner.capacity() == 0));
        let outer_bytes = values.capacity() * size_of::<AtomicTrackVec<u64>>();
        assert_eq!(allocator.requested_bytes(), outer_bytes);
        assert_eq!(other.requested_bytes(), other_bytes);

        for (index, inner) in values.iter_mut().enumerate() {
            inner.extend(0..((index + 1) * 32) as u64);
        }
        let inner_bytes = |values: &AtomicTrackVec<AtomicTrackVec<u64>>| {
            values.iter().map(|v| v.capacity()).sum::<usize>() * size_of::<u64>()
        };
        let grown = outer_bytes + inner_bytes(&values);
        assert!(grown > outer_bytes);
        assert_eq!(allocator.requested_bytes(), grown);
        assert_eq!(other.requested_bytes(), other_bytes);

        values[1].clear();
        assert_eq!(allocator.requested_bytes(), grown);
        values[1].shrink_to_fit();
        let shrunk = outer_bytes + inner_bytes(&values);
        assert!(shrunk < grown);
        assert_eq!(allocator.requested_bytes(), shrunk);

        values.pop();
        let popped = outer_bytes + inner_bytes(&values);
        assert!(popped < shrunk);
        assert_eq!(allocator.requested_bytes(), popped);
        drop(values);
        assert_eq!(allocator.requested_bytes(), 0);
        assert_eq!(other.requested_bytes(), other_bytes);
        drop(other_values);
        assert_eq!(other.requested_bytes(), 0);
    }

    #[test]
    fn tracks_direct_operations() {
        let allocator = AtomicTrackAlloc::default();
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
        let allocator = AtomicTrackAlloc::default();
        let layout = Layout::from_size_align(64, 8).unwrap();
        let ptr = std::hint::black_box(allocator.allocate(layout).unwrap());
        assert_eq!(allocator.requested_bytes(), 64);

        let huge = Layout::from_size_align((isize::MAX as usize) & !7, 8).unwrap();
        let grown = std::hint::black_box(unsafe { allocator.grow(ptr.cast(), layout, huge) });
        assert!(grown.is_err());
        assert_eq!(allocator.requested_bytes(), 64);

        unsafe { allocator.deallocate(ptr.cast(), layout) };
        assert_eq!(allocator.requested_bytes(), 0);
    }
}
