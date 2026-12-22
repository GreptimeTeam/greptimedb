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

//! File inventories shared across manifest and SST version snapshots.

use std::collections::HashMap;
use std::collections::hash_map::{self, Entry, RandomState};
use std::fmt;
use std::hash::BuildHasher;
use std::ops::Index;
use std::sync::Arc;

use store_api::storage::FileId;

const SPLIT_THRESHOLD: usize = 4096;
const SHARD_COUNT: usize = 256;

type Shard<V> = Arc<HashMap<FileId, V>>;

/// A file inventory with copy-on-write snapshots.
///
/// Small inventories use one shard. After a split, snapshots share all
/// shards until an edit detaches the ones it touches. The manifest still
/// stores a flat mapping from file IDs to metadata.
#[derive(Clone)]
pub struct FileMap<V> {
    shards: Vec<Shard<V>>,
    hasher: RandomState,
}

impl<V> Default for FileMap<V> {
    fn default() -> Self {
        Self {
            shards: Vec::new(),
            hasher: RandomState::new(),
        }
    }
}

impl<V> FileMap<V> {
    /// Reserves space for an expected number of uniformly distributed file IDs.
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            shards: Self::new_shards(capacity),
            ..Self::default()
        }
    }

    /// Returns the value associated with a file ID.
    pub fn get(&self, id: &FileId) -> Option<&V> {
        self.shards.get(self.shard_index(id))?.get(id)
    }

    /// Returns whether this snapshot contains the file.
    pub fn contains_key(&self, id: &FileId) -> bool {
        self.get(id).is_some()
    }

    /// Returns the number of files across all shards.
    pub fn len(&self) -> usize {
        self.shards.iter().map(|shard| shard.len()).sum()
    }

    /// Returns whether the inventory contains no files.
    pub fn is_empty(&self) -> bool {
        self.shards.iter().all(|shard| shard.is_empty())
    }

    /// Removes every file from this snapshot.
    pub(crate) fn clear(&mut self) {
        self.shards.clear();
    }

    /// Iterates over file IDs and values in arbitrary order.
    pub fn iter(&self) -> impl Iterator<Item = (&FileId, &V)> {
        self.into_iter()
    }

    /// Iterates over the values in this snapshot.
    pub fn values(&self) -> impl Iterator<Item = &V> {
        self.shards.iter().flat_map(|shard| shard.values())
    }

    /// Iterates over the file IDs in this snapshot.
    pub fn keys(&self) -> impl Iterator<Item = &FileId> {
        self.shards.iter().flat_map(|shard| shard.keys())
    }

    fn new_shards(capacity: usize) -> Vec<Shard<V>> {
        if capacity == 0 {
            return Vec::new();
        }
        let count = if capacity > SPLIT_THRESHOLD {
            SHARD_COUNT
        } else {
            1
        };
        let per_shard = capacity.div_ceil(count);
        (0..count)
            .map(|_| Arc::new(HashMap::with_capacity(per_shard)))
            .collect()
    }

    fn shard_index(&self, id: &FileId) -> usize {
        if self.shards.len() <= 1 {
            0
        } else {
            self.hasher.hash_one(id) as usize % SHARD_COUNT
        }
    }
}

impl<V: Clone> FileMap<V> {
    /// Inserts a file and returns the previous value for its ID, if present.
    pub fn insert(&mut self, id: FileId, value: V) -> Option<V> {
        self.shard_for_insert(&id).insert(id, value)
    }

    /// Returns the entry for a file in a writable shard.
    pub(crate) fn entry(&mut self, id: FileId) -> Entry<'_, FileId, V> {
        self.shard_for_insert(&id).entry(id)
    }

    /// Removes a file and returns its previous value.
    pub(crate) fn remove(&mut self, id: &FileId) -> Option<V> {
        let index = self.shard_index(id);
        let shard = self.shards.get_mut(index)?;
        if let Some(files) = Arc::get_mut(shard) {
            return files.remove(id);
        }
        // A miss must not detach a shard shared with another snapshot.
        shard.get(id)?;
        Arc::make_mut(shard).remove(id)
    }

    /// Visits mutable values during checkpoint recovery, detaching shared shards on demand.
    pub(crate) fn values_mut(&mut self) -> impl Iterator<Item = &mut V> {
        self.shards
            .iter_mut()
            .flat_map(|shard| Arc::make_mut(shard).values_mut())
    }

    /// Consumes this snapshot, cloning values only in shards held by other snapshots.
    pub(crate) fn into_values(self) -> impl Iterator<Item = V> {
        self.shards
            .into_iter()
            .flat_map(|shard| Arc::unwrap_or_clone(shard).into_values())
    }

    fn shard_for_insert(&mut self, id: &FileId) -> &mut HashMap<FileId, V> {
        if self.shards.is_empty() {
            self.shards.push(Arc::default());
        } else if self.shards.len() == 1 && self.shards[0].len() >= SPLIT_THRESHOLD {
            let old = std::mem::take(&mut self.shards[0]);
            self.shards = Self::new_shards(old.len() + 1);
            for (key, value) in Arc::unwrap_or_clone(old) {
                let index = self.shard_index(&key);
                Arc::make_mut(&mut self.shards[index]).insert(key, value);
            }
        }
        let index = self.shard_index(id);
        Arc::make_mut(&mut self.shards[index])
    }
}

impl<V: fmt::Debug> fmt::Debug for FileMap<V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map().entries(self).finish()
    }
}

impl<V> Index<&FileId> for FileMap<V> {
    type Output = V;

    fn index(&self, id: &FileId) -> &V {
        &self.shards[self.shard_index(id)][id]
    }
}

impl<V: Clone> FromIterator<(FileId, V)> for FileMap<V> {
    fn from_iter<I: IntoIterator<Item = (FileId, V)>>(iter: I) -> Self {
        let iter = iter.into_iter();
        let mut map = Self::with_capacity(iter.size_hint().0);
        for (id, value) in iter {
            map.insert(id, value);
        }
        map
    }
}

impl<V: PartialEq> PartialEq for FileMap<V> {
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len() && self.iter().all(|(k, v)| other.get(k) == Some(v))
    }
}

impl<V: Eq> Eq for FileMap<V> {}

impl<'a, V> IntoIterator for &'a FileMap<V> {
    type Item = (&'a FileId, &'a V);
    type IntoIter = std::iter::FlatMap<
        std::slice::Iter<'a, Shard<V>>,
        hash_map::Iter<'a, FileId, V>,
        fn(&'a Shard<V>) -> hash_map::Iter<'a, FileId, V>,
    >;

    fn into_iter(self) -> Self::IntoIter {
        self.shards.iter().flat_map(|shard| shard.iter())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file_id(i: usize) -> FileId {
        FileId::from_bytes((i as u128).to_be_bytes())
    }

    #[test]
    fn test_split_preserves_snapshot_and_equality() {
        let mut files: FileMap<_> = (0..SPLIT_THRESHOLD).map(|i| (file_id(i), i)).collect();
        let small = files.clone();
        assert_eq!(1, small.shards.len());

        let extra = file_id(SPLIT_THRESHOLD);
        assert_eq!(None, files.remove(&extra));
        assert!(Arc::ptr_eq(&small.shards[0], &files.shards[0]));

        files.insert(extra, SPLIT_THRESHOLD);
        assert_eq!(SHARD_COUNT, files.shards.len());
        assert!(!small.contains_key(&extra));
        assert_eq!(Some(SPLIT_THRESHOLD), files.remove(&extra));
        assert_eq!(small, files);
    }

    #[test]
    fn test_edit_detaches_only_the_modified_shard() {
        let mut files: FileMap<_> = (0..=SPLIT_THRESHOLD).map(|i| (file_id(i), i)).collect();
        let snapshot = files.clone();
        files.entry(file_id(0)).and_modify(|value| *value += 1);
        assert_eq!(0, snapshot[&file_id(0)]);
        assert_eq!(1, files[&file_id(0)]);
        let shared = files
            .shards
            .iter()
            .zip(&snapshot.shards)
            .filter(|(a, b)| Arc::ptr_eq(a, b))
            .count();
        assert_eq!(SHARD_COUNT - 1, shared);

        assert_eq!(Some(1), files.remove(&file_id(0)));
        assert!(!files.contains_key(&file_id(0)));
        files.clear();
        assert!(files.is_empty());
        assert_eq!(SPLIT_THRESHOLD + 1, snapshot.len());
        for i in 0..=SPLIT_THRESHOLD {
            assert_eq!(i, snapshot[&file_id(i)]);
        }
    }
}
