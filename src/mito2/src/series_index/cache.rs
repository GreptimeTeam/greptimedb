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

//! Exact existence cache for Narthex series index rows.
//!
//! A row in a published series index may stand for a whole coverage bucket instead of the
//! actual sample range of one series. A later write then omits the index row for that series
//! because the published one already covers the bucket. The cache decides which writes may do
//! that, and it only ever answers from published state:
//!
//! 1. The first write of a series in a bucket writes its index row with the real range and
//!    moves the entry to `Probation`.
//! 2. A later write that finds a `Probation` entry writes the row with the whole bucket and
//!    moves the entry to `Active`.
//! 3. Only an `Active` entry admits a skipped row.
//!
//! A missed hit or an evicted entry costs one extra index row. An entry that admits a skip is
//! always backed by a published covering row, so the cache has no false positives.

use std::collections::{HashMap, HashSet};
use std::mem::size_of;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use std::sync::RwLock;
use store_api::storage::RegionId;

use crate::error::Result;
use crate::series_index::MetricSeriesId;
use crate::series_index::coverage::{BucketBounds, CoverageBucketConfig};
use crate::sst::file::FileTimeRange;

/// Slots compared per set. A set fits in two cache lines.
pub(crate) const WAYS: usize = 8;
/// Independent locks over the set array. Must be a power of two.
const SHARDS: usize = 64;
/// Smallest budget the cache accepts.
///
/// Every shard holds at least one set, and the sets take half of the budget, so a smaller budget
/// could not hold its own table and would exceed the limit it was given.
pub(crate) const MIN_CACHE_BYTES: usize = 2 * SHARDS * size_of::<Set>();
/// Buckets an owner may keep cached: the current one and the previous one.
pub(crate) const MAX_ACTIVE_BUCKETS: usize = 2;

/// Keep small batches off the shard grouping path to avoid allocating scratch buffers.
pub(crate) const BATCH_PROBE_THRESHOLD: usize = 16;

/// What one series row of the index being written has to carry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SeriesWriteDecision {
    /// The series has no entry in this bucket. Write its actual range.
    WriteTight,
    /// The series was seen in this bucket but never covered it. Write the whole bucket.
    WriteCover,
    /// A published row already covers the whole bucket. Omit the row.
    Skip,
}

/// Identity of one cached window. `id` is never reused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CacheScope {
    owner: u64,
    version: u64,
    bucket_id: i64,
    id: u32,
}

impl CacheScope {
    /// Handle of the window inside the cache.
    pub fn id(self) -> u32 {
        self.id
    }
}

/// `scope_id == 0` marks an empty slot.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[repr(C)]
struct CacheEntry {
    scope_id: u32,
    table_id: u32,
    tsid: u64,
}

const EMPTY_ENTRY: CacheEntry = CacheEntry {
    scope_id: 0,
    table_id: 0,
    tsid: 0,
};

/// One set of `WAYS` ways. `active` holds one bit per way: set means `Active`.
#[derive(Debug, Clone, Copy)]
struct Set {
    entries: [CacheEntry; WAYS],
    active: u8,
    victim_cursor: u8,
}

impl Default for Set {
    fn default() -> Self {
        Self {
            entries: [EMPTY_ENTRY; WAYS],
            active: 0,
            victim_cursor: 0,
        }
    }
}

/// Buckets cached for one owner under one version.
#[derive(Debug, Default)]
struct OwnerScopes {
    version: u64,
    buckets: Vec<(i64, u32)>,
}

/// Never reuses a scope id, so a stale scope cannot name a live entry.
#[derive(Debug, Default)]
struct Registry {
    owners: HashMap<u64, OwnerScopes>,
    active: HashSet<u32>,
    /// Active scope IDs that are currently the newest bucket of their owner.
    ///
    /// Any active scope absent from this set belongs to a previous (`newest - 1`) bucket
    /// and is preferred for conflict eviction ahead of current-bucket entries.
    newest_active: HashSet<u32>,
    next_id: u32,
    exhausted: bool,
}

fn sync_owner_newest(
    newest_active: &mut HashSet<u32>,
    prev_newest: Option<u32>,
    buckets: &[(i64, u32)],
) {
    let next_newest = buckets.first().map(|(_, id)| *id);
    if prev_newest != next_newest {
        if let Some(old_id) = prev_newest {
            newest_active.remove(&old_id);
        }
        if let Some(new_id) = next_newest {
            newest_active.insert(new_id);
        }
    }
}

/// Process-wide cache shared by every region of one write path.
pub struct SeriesIndexCache {
    bucket: CoverageBucketConfig,
    shards: Box<[RwLock<Vec<Set>>]>,
    sets_per_shard: usize,
    registry: RwLock<Registry>,
    /// Write path this cache serves, as a metric label.
    role: &'static str,
    skip_counter: prometheus::IntCounter,
    write_tight_counter: prometheus::IntCounter,
    write_cover_counter: prometheus::IntCounter,
    owner_capacity: usize,
    pending_bytes: AtomicUsize,
    pending_limit: usize,
    sets: usize,
}

/// Maximum number of region owners reserved in the registry budget.
///
/// Sized for up to ~1,000 regions per frontend/datanode with 2x headroom (`256 KiB`),
/// leaving nearly all of a multi-GiB cache budget for exact series slots.
const MAX_REGISTRY_OWNERS: usize = 2_048;
const MAX_REGISTRY_RESERVE_BYTES: usize = MAX_REGISTRY_OWNERS * REGISTRY_OWNER_BYTES;
/// Cap the in-flight uncommitted delta budget (`128 MiB`, ~8.39M series) so large caches
/// do not strand gigabytes of unused memory in `pending_limit`.
const MAX_PENDING_RESERVE_BYTES: usize = 128 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct CacheBudget {
    registry_bytes: usize,
    pending_limit: usize,
    sets_per_shard: usize,
    owner_capacity: usize,
}

impl CacheBudget {
    fn compute(capacity_bytes: usize) -> Self {
        let quarter = capacity_bytes / 4;
        let registry_bytes = quarter.min(MAX_REGISTRY_RESERVE_BYTES);
        let pending_limit = quarter.min(MAX_PENDING_RESERVE_BYTES);
        let set_budget = capacity_bytes.saturating_sub(registry_bytes + pending_limit);
        let sets_per_shard = (set_budget / size_of::<Set>() / SHARDS).max(1);
        let owner_capacity = (registry_bytes / REGISTRY_OWNER_BYTES).max(1);
        Self {
            registry_bytes,
            pending_limit,
            sets_per_shard,
            owner_capacity,
        }
    }
}

impl SeriesIndexCache {
    /// Builds a cache of at most `capacity_bytes`, capping the registry and uncommitted-delta
    /// reserves for up to ~1,000 regions per node and giving the rest of the budget to sets.
    pub fn new(
        capacity_bytes: usize,
        bucket_seconds: i64,
        role: &'static str,
    ) -> Result<Arc<Self>> {
        let bucket = CoverageBucketConfig::new(bucket_seconds)?;
        crate::series_index::columnar::require(
            capacity_bytes >= MIN_CACHE_BYTES,
            &format!(
                "series index cache budget {capacity_bytes}B is below the {MIN_CACHE_BYTES}B minimum"
            ),
        )?;
        let budget = CacheBudget::compute(capacity_bytes);
        let sets_per_shard = budget.sets_per_shard;
        let owner_capacity = budget.owner_capacity;
        let shards = (0..SHARDS)
            .map(|_| RwLock::new(vec![Set::default(); sets_per_shard]))
            .collect::<Vec<_>>();
        let skip_counter =
            crate::metrics::NARTHEX_SERIES_CACHE_SERIES_TOTAL.with_label_values(&[role, "skip"]);
        let write_tight_counter = crate::metrics::NARTHEX_SERIES_CACHE_SERIES_TOTAL
            .with_label_values(&[role, "write_tight"]);
        let write_cover_counter = crate::metrics::NARTHEX_SERIES_CACHE_SERIES_TOTAL
            .with_label_values(&[role, "write_cover"]);
        Ok(Arc::new(Self {
            bucket,
            shards: shards.into_boxed_slice(),
            sets_per_shard,
            registry: RwLock::new(Registry {
                next_id: 1,
                ..Default::default()
            }),
            role,
            skip_counter,
            write_tight_counter,
            write_cover_counter,
            owner_capacity,
            pending_bytes: AtomicUsize::new(0),
            pending_limit: budget.pending_limit,
            sets: sets_per_shard * SHARDS,
        }))
    }

    /// Metric label of the write path this cache serves.
    pub fn role(&self) -> &'static str {
        self.role
    }

    /// Coverage bucket length this cache was built for.
    pub fn bucket(&self) -> CoverageBucketConfig {
        self.bucket
    }

    /// Number of exact slots. A series of two live buckets occupies two of them.
    pub fn capacity(&self) -> usize {
        self.sets * WAYS
    }

    /// Bytes of exact slots.
    pub fn table_bytes(&self) -> usize {
        self.sets * size_of::<Set>()
    }

    /// Counts the occupied slots and publishes them, with the owner and window counts, as gauges.
    ///
    /// A slot is live while its window is active. It turns stale once the window is revoked and
    /// stays counted until a later row reuses it, so `stale` is the part of the table that does
    /// no work while its window is gone. The scan reads every set, so a caller runs it from a
    /// periodic check rather than from a write.
    pub(crate) fn refresh_occupancy(&self) -> CacheOccupancy {
        // Copy the windows first: the scan must not hold the registry against `acquire_scope`.
        let (owners, scopes, active) = {
            let registry = self
                .registry
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            (
                registry.owners.len(),
                registry.active.len(),
                registry.active.clone(),
            )
        };
        let mut occupancy = CacheOccupancy {
            capacity: self.capacity(),
            owners,
            scopes,
            ..Default::default()
        };
        for shard in self.shards.iter() {
            let sets = shard
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for set in sets.iter() {
                for entry in set.entries.iter().filter(|entry| entry.scope_id != 0) {
                    if active.contains(&entry.scope_id) {
                        occupancy.live += 1;
                    } else {
                        occupancy.stale += 1;
                    }
                }
            }
        }
        let role = self.role;
        crate::metrics::NARTHEX_SERIES_CACHE_SLOTS
            .with_label_values(&[role, "live"])
            .set(occupancy.live as i64);
        crate::metrics::NARTHEX_SERIES_CACHE_SLOTS
            .with_label_values(&[role, "stale"])
            .set(occupancy.stale as i64);
        crate::metrics::NARTHEX_SERIES_CACHE_CAPACITY_SLOTS
            .with_label_values(&[role])
            .set(occupancy.capacity as i64);
        crate::metrics::NARTHEX_SERIES_CACHE_OWNERS
            .with_label_values(&[role])
            .set(occupancy.owners as i64);
        crate::metrics::NARTHEX_SERIES_CACHE_SCOPES
            .with_label_values(&[role])
            .set(occupancy.scopes as i64);
        occupancy
    }

    /// Returns the window for `(owner, version, bucket)`, acquiring it when the owner keeps
    /// fewer than [MAX_ACTIVE_BUCKETS] windows.
    ///
    /// The same owner with a different `version` drops every window of the previous version.
    /// A bucket older than the previous one, a new owner past the registry capacity, or an
    /// exhausted scope id all return `None`; the caller then writes without the cache.
    pub fn acquire_scope(&self, owner: u64, version: u64, bucket_id: i64) -> Option<CacheScope> {
        let mut registry = self
            .registry
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if registry.exhausted {
            return None;
        }
        if !registry.owners.contains_key(&owner) && registry.owners.len() >= self.owner_capacity {
            return None;
        }
        let Registry {
            owners,
            active,
            newest_active,
            next_id,
            exhausted,
        } = &mut *registry;
        let entry = owners.entry(owner).or_default();
        let prev_newest = entry.buckets.first().map(|(_, id)| *id);
        if entry.version != version {
            for (_, id) in entry.buckets.drain(..) {
                active.remove(&id);
                newest_active.remove(&id);
            }
            entry.version = version;
        }
        // A newer bucket retires every window two buckets behind it, so a sparse or interrupted
        // writer cannot keep an old window alive by asking for it again.
        let newest = entry.buckets.iter().map(|(bucket, _)| *bucket).max();
        let floor = newest.map(|newest| newest.saturating_sub(1));
        if let Some(floor) = floor {
            let mut retired = Vec::new();
            entry.buckets.retain(|(bucket, id)| {
                if *bucket < floor {
                    retired.push(*id);
                    false
                } else {
                    true
                }
            });
            for id in retired {
                active.remove(&id);
                newest_active.remove(&id);
            }
        }
        if let Some((_, id)) = entry
            .buckets
            .iter()
            .find(|(bucket, _)| *bucket == bucket_id)
        {
            let id = *id;
            sync_owner_newest(newest_active, prev_newest, &entry.buckets);
            return Some(CacheScope {
                owner,
                version,
                bucket_id,
                id,
            });
        }
        if floor.is_some_and(|floor| bucket_id < floor) {
            sync_owner_newest(newest_active, prev_newest, &entry.buckets);
            return None;
        }
        let id = *next_id;
        // The last id is still usable; the exhaustion only stops later allocation, so a
        // scope a caller already holds can never name a newer window.
        match next_id.checked_add(1) {
            Some(next) => *next_id = next,
            None => *exhausted = true,
        }
        entry.buckets.push((bucket_id, id));
        // Keep the newest buckets; an older window keeps its published rows but loses its
        // entries, which only costs an extra index row on a late write.
        entry
            .buckets
            .sort_unstable_by_key(|(bucket, _)| std::cmp::Reverse(*bucket));
        while entry.buckets.len() > MAX_ACTIVE_BUCKETS {
            if let Some((_, dropped)) = entry.buckets.pop() {
                active.remove(&dropped);
                newest_active.remove(&dropped);
            }
        }
        active.insert(id);
        sync_owner_newest(newest_active, prev_newest, &entry.buckets);
        Some(CacheScope {
            owner,
            version,
            bucket_id,
            id,
        })
    }

    /// Drops every window of `owner`, for example after a truncate or a region close.
    pub fn invalidate_owner(&self, owner: u64) {
        let mut registry = self
            .registry
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(entry) = registry.owners.remove(&owner) else {
            return;
        };
        for (_, id) in entry.buckets {
            registry.active.remove(&id);
            registry.newest_active.remove(&id);
        }
    }

    /// Drops the windows of `owner` that satisfy `drop_bucket`.
    pub fn invalidate_buckets(&self, owner: u64, drop_bucket: impl Fn(i64) -> bool) {
        let mut registry = self
            .registry
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Registry {
            owners,
            active,
            newest_active,
            ..
        } = &mut *registry;
        let Some(entry) = owners.get_mut(&owner) else {
            return;
        };
        let prev_newest = entry.buckets.first().map(|(_, id)| *id);
        let mut dropped = Vec::new();
        entry.buckets.retain(|(bucket, id)| {
            if drop_bucket(*bucket) {
                dropped.push(*id);
                false
            } else {
                true
            }
        });
        let empty = entry.buckets.is_empty();
        for id in dropped {
            active.remove(&id);
            newest_active.remove(&id);
        }
        sync_owner_newest(newest_active, prev_newest, &entry.buckets);
        // An owner without a window holds nothing and must not keep counting against capacity.
        if empty {
            owners.remove(&owner);
        }
    }

    /// Whether the window still admits a skip.
    pub fn scope_is_active(&self, scope: CacheScope) -> bool {
        self.registry
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .active
            .contains(&scope.id)
    }

    /// Decision for one series. The caller must keep the returned decision for every row of
    /// that series in the same write.
    pub fn probe(&self, scope: CacheScope, id: MetricSeriesId) -> SeriesWriteDecision {
        let registry = self
            .registry
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        probe_sets(
            &self.shards,
            self.sets_per_shard,
            &registry.active,
            scope,
            id,
        )
    }

    /// Checks the scope once per chunk. Large chunks group probes by shard so each
    /// touched shard needs only one read lock.
    fn probe_batch(
        &self,
        scope: CacheScope,
        ids: &[MetricSeriesId],
        out: &mut Vec<SeriesWriteDecision>,
    ) {
        out.clear();
        out.resize(ids.len(), SeriesWriteDecision::WriteTight);
        // Allocate scratch only for chunks large enough to group, then reuse it.
        const PROBE_CHUNK: usize = 1024;
        let mut grouped = Vec::new();
        let mut keyed = Vec::new();

        for (chunk_idx, chunk) in ids.chunks(PROBE_CHUNK).enumerate() {
            let base = chunk_idx * PROBE_CHUNK;
            let registry = self
                .registry
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !registry.active.contains(&scope.id) {
                return;
            }
            if chunk.len() < BATCH_PROBE_THRESHOLD {
                for (i, &id) in chunk.iter().enumerate() {
                    out[base + i] = probe_sets(
                        &self.shards,
                        self.sets_per_shard,
                        &registry.active,
                        scope,
                        id,
                    );
                }
                continue;
            }
            let mut counts = [0usize; SHARDS];
            let mut offsets = [0usize; SHARDS];
            keyed.clear();
            keyed.reserve(chunk.len());
            for &id in chunk {
                let hash = hash_key(scope, id);
                let shard = (hash & (SHARDS as u64 - 1)) as usize;
                let set = ((hash >> 32) % self.sets_per_shard as u64) as usize;
                counts[shard] += 1;
                keyed.push(ProbeLocation { shard, set });
            }
            let mut total = 0usize;
            for shard in 0..SHARDS {
                offsets[shard] = total;
                total += counts[shard];
            }
            grouped.resize(
                total,
                ShardProbe {
                    item_idx: 0,
                    set: 0,
                },
            );
            let mut cursors = offsets;
            for (local_idx, location) in keyed.iter().enumerate() {
                let pos = cursors[location.shard];
                grouped[pos] = ShardProbe {
                    item_idx: local_idx,
                    set: location.set,
                };
                cursors[location.shard] = pos + 1;
            }
            for shard in 0..SHARDS {
                let count = counts[shard];
                if count == 0 {
                    continue;
                }
                let start = offsets[shard];
                let sets = self.shards[shard]
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                for probe in &grouped[start..start + count] {
                    let id = chunk[probe.item_idx];
                    if let Some(set) = sets.get(probe.set) {
                        out[base + probe.item_idx] = lookup_in_set(set, scope, id);
                    }
                }
            }
        }
    }

    /// Starts recording the rows of one write.
    pub fn new_delta(self: &Arc<Self>, scope: CacheScope) -> WrittenSeriesDelta {
        WrittenSeriesDelta {
            cache: Arc::clone(self),
            scope,
            tight: Vec::new(),
            covered: Vec::new(),
            charged: AtomicUsize::new(0),
            overflowed: false,
        }
    }

    /// Records that `id` was written with `decision` by a file that is not published yet.
    pub fn record(
        &self,
        delta: &mut WrittenSeriesDelta,
        id: MetricSeriesId,
        decision: SeriesWriteDecision,
    ) {
        match decision {
            SeriesWriteDecision::Skip => self.skip_counter.inc(),
            SeriesWriteDecision::WriteTight => self.write_tight_counter.inc(),
            SeriesWriteDecision::WriteCover => self.write_cover_counter.inc(),
        }
        delta.push_row(id, decision);
    }

    /// Applies the rows of a published file.
    ///
    /// A `WriteTight` row installs `Probation` without downgrading an `Active` entry, which
    /// keeps concurrent writes order independent: a covering row that is already published
    /// stays valid whichever delta is applied first.
    pub fn commit_written(&self, delta: &WrittenSeriesDelta) {
        // The rows are applied once; a retry record that keeps the delta alive must not keep
        // its reservation with it.
        delta.release_pending();
        for (ids, covered) in [(&delta.tight, false), (&delta.covered, true)] {
            for chunk in ids.chunks(COMMIT_CHUNK) {
                let registry = self
                    .registry
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if !registry.active.contains(&delta.scope.id) {
                    return;
                }
                let inserting_newest = registry.newest_active.contains(&delta.scope.id);
                for id in chunk {
                    self.insert(
                        &registry.active,
                        &registry.newest_active,
                        inserting_newest,
                        delta.scope,
                        *id,
                        covered,
                    );
                }
                // Dropping the guard between chunks lets `acquire_scope` through instead of
                // waiting for the whole delta.
            }
        }
    }

    /// Marks one row of a published file.
    ///
    /// When a set is full of live entries, conflict eviction prioritizes:
    /// 1. previous-bucket `Probation`
    /// 2. previous-bucket `Active`
    /// 3. current-bucket `Probation`
    /// 4. current-bucket `Active` (round-robin from `victim_cursor`)
    ///
    /// Late writes for a previous bucket never evict a current-bucket `Active` entry.
    fn insert(
        &self,
        active_scopes: &HashSet<u32>,
        newest_active: &HashSet<u32>,
        inserting_newest: bool,
        scope: CacheScope,
        id: MetricSeriesId,
        covered: bool,
    ) {
        let mut sets = self
            .shard(scope, id)
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let set = match sets.get_mut(self.set_index(scope, id)) {
            Some(set) => set,
            None => return,
        };
        let start = usize::from(set.victim_cursor);
        let mut reusable = None;
        let mut best_victim: Option<(u8, usize)> = None;
        for offset in 0..WAYS {
            let slot = (start + offset) % WAYS;
            let entry = &set.entries[slot];
            if entry.scope_id == scope.id && entry.table_id == id.table_id && entry.tsid == id.tsid
            {
                if covered {
                    set.active |= 1 << slot;
                }
                return;
            }
            if reusable.is_none() {
                if entry.scope_id == 0
                    || (entry.scope_id != scope.id && !active_scopes.contains(&entry.scope_id))
                {
                    reusable = Some((slot, entry.scope_id != 0));
                } else {
                    let is_newest = if entry.scope_id == scope.id {
                        inserting_newest
                    } else {
                        newest_active.contains(&entry.scope_id)
                    };
                    let is_active = (set.active & (1 << slot)) != 0;
                    // 0 = prev-bucket probation, 1 = prev-bucket active,
                    // 2 = current-bucket probation, 3 = current-bucket active.
                    let rank = (u8::from(is_newest) << 1) | u8::from(is_active);
                    if best_victim.is_none_or(|(best_rank, _)| rank < best_rank) {
                        best_victim = Some((rank, slot));
                    }
                }
            }
        }
        let slot = match reusable {
            Some((slot, reclaimed)) => {
                // Filling a free slot is not an eviction.
                if reclaimed {
                    crate::metrics::NARTHEX_SERIES_CACHE_EVICTIONS
                        .with_label_values(&[self.role, "reclaimed"])
                        .inc();
                }
                slot
            }
            None => {
                let (victim_rank, slot) = best_victim.unwrap_or((3, start));
                if victim_rank == 3 && !inserting_newest {
                    return;
                }
                set.victim_cursor = ((slot + 1) % WAYS) as u8;
                crate::metrics::NARTHEX_SERIES_CACHE_EVICTIONS
                    .with_label_values(&[self.role, "conflict"])
                    .inc();
                slot
            }
        };
        set.entries[slot] = CacheEntry {
            scope_id: scope.id,
            table_id: id.table_id,
            tsid: id.tsid,
        };
        if covered {
            set.active |= 1 << slot;
        } else {
            set.active &= !(1 << slot);
        }
    }

    fn shard(&self, scope: CacheScope, id: MetricSeriesId) -> &RwLock<Vec<Set>> {
        &self.shards[shard_index(scope, id)]
    }

    fn set_index(&self, scope: CacheScope, id: MetricSeriesId) -> usize {
        set_index(scope, id, self.sets_per_shard)
    }

    fn reserve_delta(&self, bytes: usize) -> bool {
        // A plain compare-exchange loop: `fetch_update` is deprecated on newer toolchains and
        // the pinned one still compiles this.
        let mut used = self.pending_bytes.load(Ordering::Acquire);
        loop {
            let Some(next) = used
                .checked_add(bytes)
                .filter(|next| *next <= self.pending_limit)
            else {
                return false;
            };
            match self.pending_bytes.compare_exchange_weak(
                used,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(actual) => used = actual,
            }
        }
        crate::metrics::NARTHEX_SERIES_CACHE_PENDING_BYTES.add(bytes as i64);
        true
    }

    fn release(&self, bytes: usize) {
        if bytes > 0 {
            self.pending_bytes.fetch_sub(bytes, Ordering::AcqRel);
            crate::metrics::NARTHEX_SERIES_CACHE_PENDING_BYTES.sub(bytes as i64);
        }
    }

    /// Bytes held by deltas that wait for their file to be published.
    pub fn pending_bytes(&self) -> usize {
        self.pending_bytes.load(Ordering::Acquire)
    }

    /// Owners that still hold at least one window.
    pub fn owners(&self) -> usize {
        self.registry
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .owners
            .len()
    }

    /// Windows across every owner.
    pub fn scopes(&self) -> usize {
        self.registry
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .active
            .len()
    }

    /// Entries that can still admit a skip, for tests and diagnostics.
    ///
    /// Slots of a revoked window keep their bit until something reuses them; they are not
    /// counted here and cannot be reached by a probe.
    pub fn active_entries(&self) -> usize {
        let registry = self
            .registry
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.shards
            .iter()
            .map(|shard| {
                shard
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .iter()
                    .map(|set| {
                        set.entries
                            .iter()
                            .enumerate()
                            .filter(|(slot, entry)| {
                                entry.scope_id != 0
                                    && set.active & (1 << slot) != 0
                                    && registry.active.contains(&entry.scope_id)
                            })
                            .count()
                    })
                    .sum::<usize>()
            })
            .sum()
    }
}

/// Rows applied under one registry read guard.
const COMMIT_CHUNK: usize = 1024;

/// What the cache table holds at one instant, as published by [`SeriesIndexCache::refresh_occupancy`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CacheOccupancy {
    /// Slots whose window is still active, so a published row backs them.
    pub(crate) live: usize,
    /// Slots whose window was revoked and that no later row has reused.
    pub(crate) stale: usize,
    /// Slots the table was built with.
    pub(crate) capacity: usize,
    /// Region owners with at least one window.
    pub(crate) owners: usize,
    /// Windows across all owners.
    pub(crate) scopes: usize,
}

/// One `Active` entry per set costs `size_of::<Set>()`; a byte of slack keeps the array dense.
const REGISTRY_OWNER_BYTES: usize = 128;

/// Shard and set one probe hashes to.
#[derive(Debug, Clone, Copy)]
struct ProbeLocation {
    shard: usize,
    set: usize,
}

/// One grouped probe: the original input position and the set it hashes to.
#[derive(Debug, Clone, Copy)]
struct ShardProbe {
    item_idx: usize,
    set: usize,
}

#[inline]
fn lookup_in_set(set: &Set, scope: CacheScope, id: MetricSeriesId) -> SeriesWriteDecision {
    for (slot, entry) in set.entries.iter().enumerate() {
        if entry.scope_id == scope.id && entry.table_id == id.table_id && entry.tsid == id.tsid {
            return if set.active & (1 << slot) != 0 {
                SeriesWriteDecision::Skip
            } else {
                SeriesWriteDecision::WriteCover
            };
        }
    }
    SeriesWriteDecision::WriteTight
}

fn probe_sets(
    shards: &[RwLock<Vec<Set>>],
    sets_per_shard: usize,
    active_scopes: &HashSet<u32>,
    scope: CacheScope,
    id: MetricSeriesId,
) -> SeriesWriteDecision {
    if !active_scopes.contains(&scope.id) {
        // The window was dropped while the file was being written. Its rows are still correct,
        // they just cannot admit a skip.
        return SeriesWriteDecision::WriteTight;
    }
    let sets = shards[shard_index(scope, id)]
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let Some(set) = sets.get(set_index(scope, id, sets_per_shard)) else {
        return SeriesWriteDecision::WriteTight;
    };
    lookup_in_set(set, scope, id)
}

/// `tsid` is already an even hash; folding the scope and table id keeps sets independent.
fn hash_key(scope: CacheScope, id: MetricSeriesId) -> u64 {
    let mut value = id.tsid
        ^ (u64::from(id.table_id) << 32)
        ^ u64::from(scope.id).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    value ^= value >> 30;
    value = value.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    value ^= value >> 27;
    value = value.wrapping_mul(0x94D0_49BB_1331_11EB);
    value ^ (value >> 31)
}

fn shard_index(scope: CacheScope, id: MetricSeriesId) -> usize {
    (hash_key(scope, id) & (SHARDS as u64 - 1)) as usize
}

fn set_index(scope: CacheScope, id: MetricSeriesId, sets_per_shard: usize) -> usize {
    ((hash_key(scope, id) >> 32) % sets_per_shard as u64) as usize
}

/// Series rows written by one file that is not published yet.
///
/// The rows split by the time range they claim: a tight row keeps the actual sample range, a
/// covered row claims the whole bucket. Only covered rows may later admit a skip.
pub struct WrittenSeriesDelta {
    cache: Arc<SeriesIndexCache>,
    scope: CacheScope,
    tight: Vec<MetricSeriesId>,
    covered: Vec<MetricSeriesId>,
    /// Bytes still reserved. `commit_written` claims them so a retry record that outlives the
    /// publish does not hold the budget, and `Drop` releases whatever is left.
    charged: AtomicUsize,
    overflowed: bool,
}

impl WrittenSeriesDelta {
    /// Window the rows belong to.
    pub fn scope(&self) -> CacheScope {
        self.scope
    }

    /// Series whose index row claims the whole bucket.
    pub fn covered(&self) -> &[MetricSeriesId] {
        &self.covered
    }

    /// Series whose index row keeps the actual sample range.
    pub fn tight(&self) -> &[MetricSeriesId] {
        &self.tight
    }

    /// Whether the file wrote any row at all.
    pub fn is_empty(&self) -> bool {
        self.tight.is_empty() && self.covered.is_empty()
    }

    /// Whether a reservation failure stopped recording rows.
    pub fn overflowed(&self) -> bool {
        self.overflowed
    }

    /// Bytes charged to the pending budget.
    pub fn charged_bytes(&self) -> usize {
        self.charged.load(Ordering::Acquire)
    }

    /// Both single writes and the batch fallback must reserve against the cache
    /// that releases this delta, even if the caller holds another cache handle.
    fn push_row(&mut self, id: MetricSeriesId, decision: SeriesWriteDecision) {
        if self.overflowed {
            return;
        }
        let rows = match decision {
            SeriesWriteDecision::Skip => return,
            SeriesWriteDecision::WriteTight => &mut self.tight,
            SeriesWriteDecision::WriteCover => &mut self.covered,
        };
        let bytes = size_of::<MetricSeriesId>();
        if !self.cache.reserve_delta(bytes) {
            self.overflowed = true;
            crate::metrics::NARTHEX_SERIES_CACHE_DROPPED_DELTAS.inc();
            return;
        }
        self.charged.fetch_add(bytes, Ordering::AcqRel);
        rows.push(id);
    }

    /// Reserves the whole batch at once when it fits the pending budget.
    fn record_batch(&mut self, ids: &[MetricSeriesId], decisions: &[SeriesWriteDecision]) {
        debug_assert_eq!(ids.len(), decisions.len());
        let rows = ids.iter().zip(decisions);
        let mut skipped = 0u64;
        let mut tight_count = 0u64;
        let mut cover_count = 0u64;
        for (_, &decision) in rows.clone() {
            match decision {
                SeriesWriteDecision::Skip => skipped += 1,
                SeriesWriteDecision::WriteTight => tight_count += 1,
                SeriesWriteDecision::WriteCover => cover_count += 1,
            }
        }
        if skipped > 0 {
            self.cache.skip_counter.inc_by(skipped);
        }
        if tight_count > 0 {
            self.cache.write_tight_counter.inc_by(tight_count);
        }
        if cover_count > 0 {
            self.cache.write_cover_counter.inc_by(cover_count);
        }
        let non_skip = (tight_count + cover_count) as usize;
        if non_skip == 0 || self.overflowed {
            return;
        }
        let total_bytes = non_skip.saturating_mul(size_of::<MetricSeriesId>());
        if self.cache.reserve_delta(total_bytes) {
            self.charged.fetch_add(total_bytes, Ordering::AcqRel);
            self.tight.reserve(tight_count as usize);
            self.covered.reserve(cover_count as usize);
            for (&id, &decision) in rows {
                match decision {
                    SeriesWriteDecision::Skip => {}
                    SeriesWriteDecision::WriteTight => self.tight.push(id),
                    SeriesWriteDecision::WriteCover => self.covered.push(id),
                }
            }
            return;
        }
        // A partial batch can still fit. The counters above already include every decision.
        for (&id, &decision) in rows {
            self.push_row(id, decision);
            if self.overflowed {
                break;
            }
        }
    }

    /// Gives the pending budget back; later calls release nothing.
    fn release_pending(&self) {
        let released = self.charged.swap(0, Ordering::AcqRel);
        self.cache.release(released);
    }
}

impl std::fmt::Debug for WrittenSeriesDelta {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WrittenSeriesDelta")
            .field("scope", &self.scope)
            .field("tight", &self.tight.len())
            .field("covered", &self.covered.len())
            .field("charged", &self.charged_bytes())
            .field("overflowed", &self.overflowed)
            .finish()
    }
}

impl Drop for WrittenSeriesDelta {
    fn drop(&mut self) {
        self.release_pending();
    }
}

/// Decides and records the index rows of one write.
///
/// `bounds` is the bucket of the first batch. A row outside the bucket keeps its actual range,
/// so a source that spans two buckets stays correct and only loses the optimization for the
/// rows of the second bucket. The index file's range covers both.
#[derive(Clone)]
pub struct SeriesWriteFilter {
    cache: Arc<SeriesIndexCache>,
    scope: CacheScope,
    bounds: BucketBounds,
}

impl SeriesWriteFilter {
    /// Builds a filter over an acquired window.
    pub fn new(cache: Arc<SeriesIndexCache>, scope: CacheScope, bounds: BucketBounds) -> Self {
        Self {
            cache,
            scope,
            bounds,
        }
    }

    /// Bucket this filter stands for.
    pub fn bounds(&self) -> BucketBounds {
        self.bounds
    }

    /// Window this filter stands for.
    pub fn scope(&self) -> CacheScope {
        self.scope
    }

    /// Decision for a series whose rows span `range` in this write.
    pub fn decide(&self, id: MetricSeriesId, range: FileTimeRange) -> SeriesWriteDecision {
        if !self.contains(range) {
            return SeriesWriteDecision::WriteTight;
        }
        self.probe(id)
    }

    /// Decision for a series whose bounds the writer already rounded outward.
    pub fn decide_rounded(&self, id: MetricSeriesId, range: FileTimeRange) -> SeriesWriteDecision {
        if !self.contains_rounded(range) {
            return SeriesWriteDecision::WriteTight;
        }
        self.probe(id)
    }

    /// Records the rows a file is about to publish.
    pub fn new_delta(&self) -> WrittenSeriesDelta {
        self.cache.new_delta(self.scope)
    }

    /// Records one written row.
    pub fn record(
        &self,
        delta: &mut WrittenSeriesDelta,
        id: MetricSeriesId,
        decision: SeriesWriteDecision,
    ) {
        self.cache.record(delta, id, decision);
    }

    /// Whether `range` lies inside the bucket this filter stands for.
    fn contains(&self, range: FileTimeRange) -> bool {
        self.bounds.contains(range)
    }

    /// Whether the writer's outward-rounded `range` still lies inside this bucket.
    fn contains_rounded(&self, range: FileTimeRange) -> bool {
        self.bounds.contains_rounded(range)
    }

    /// Probes one series whose range is already known to be inside the bucket.
    fn probe(&self, id: MetricSeriesId) -> SeriesWriteDecision {
        self.cache.probe(self.scope, id)
    }

    /// Probes already-filtered in-bucket series in bulk.
    fn probe_batch(&self, ids: &[MetricSeriesId], out: &mut Vec<SeriesWriteDecision>) {
        self.cache.probe_batch(self.scope, ids, out);
    }
}

/// Decides which series rows to write and records pending cache updates for one index file.
///
/// Use the same selection for all batches of the file. A series that spans
/// multiple batches contributes at most one entry to the delta.
///
/// ```
/// use common_time::Timestamp;
/// use common_time::timestamp::TimeUnit;
/// use mito2::series_index::MetricSeriesId;
/// use mito2::series_index::cache::{
///     SeriesIndexCache, SeriesSelection, SeriesWriteDecision, SeriesWriteFilter,
/// };
///
/// let cache = SeriesIndexCache::new(1 << 20, 3600, "frontend").unwrap();
/// let scope = cache.acquire_scope(1, 0, 0).unwrap();
/// let bounds = cache.bucket().bounds(0, TimeUnit::Millisecond).unwrap();
/// let filter = SeriesWriteFilter::new(cache.clone(), scope, bounds);
/// let mut selection = SeriesSelection::new(filter);
/// let id = MetricSeriesId { table_id: 7, tsid: 42 };
/// let mut decisions = Vec::new();
/// for ts in [1, 2].map(Timestamp::new_millisecond) {
///     selection.decide_batch(&[(id, (ts, ts))], &mut decisions);
///     assert_eq!(decisions, [SeriesWriteDecision::WriteTight]);
/// }
/// let delta = selection.into_delta().unwrap();
/// assert_eq!(delta.tight(), &[id]);
/// assert_eq!(cache.probe(scope, id), SeriesWriteDecision::WriteTight);
/// ```
pub struct SeriesSelection {
    filter: Option<SeriesWriteFilter>,
    delta: Option<WrittenSeriesDelta>,
    /// Set by the first row written with the whole bucket, even when recording the row fails.
    covered: bool,
    /// Decision already taken for the series whose run the writer is in.
    ///
    /// A series that continues across batches or pages keeps the decision of its first row: the
    /// probe runs once and the row is recorded once, so one index row costs one delta entry.
    last: Option<(MetricSeriesId, SeriesWriteDecision)>,
}

impl SeriesSelection {
    /// Selection that writes every row with its actual range.
    pub(crate) fn disabled() -> Self {
        Self {
            filter: None,
            delta: None,
            covered: false,
            last: None,
        }
    }

    /// Starts a selection for one index file using the filter's cache window.
    pub fn new(filter: SeriesWriteFilter) -> Self {
        let delta = filter.new_delta();
        Self {
            filter: Some(filter),
            delta: Some(delta),
            covered: false,
            last: None,
        }
    }

    /// Decision for one series row and its sample range, recorded for the commit.
    pub(crate) fn decide(
        &mut self,
        id: MetricSeriesId,
        range: FileTimeRange,
    ) -> SeriesWriteDecision {
        let Some(filter) = &self.filter else {
            return SeriesWriteDecision::WriteTight;
        };
        // A row outside the bucket keeps its actual range and says nothing about the bucket,
        // so it must not install an entry for it, nor inherit the bucket's decision.
        if !filter.contains(range) {
            return SeriesWriteDecision::WriteTight;
        }
        if let Some((last, decision)) = self.last
            && last == id
        {
            return decision;
        }
        let decision = filter.probe(id);
        self.record(id, decision);
        self.last = Some((id, decision));
        decision
    }

    /// Replaces `out` with one decision per `(series ID, sample range)` in input order.
    ///
    /// Supply runs in series order across calls. Consecutive in-bucket runs of the
    /// same series share the first decision. A range extending outside the bucket
    /// gets [`SeriesWriteDecision::WriteTight`] without changing the pending delta
    /// or the last in-bucket decision.
    pub fn decide_batch(
        &mut self,
        items: &[(MetricSeriesId, FileTimeRange)],
        out: &mut Vec<SeriesWriteDecision>,
    ) {
        out.clear();
        out.resize(items.len(), SeriesWriteDecision::WriteTight);
        let Some(filter) = &self.filter else {
            return;
        };
        if items.len() < BATCH_PROBE_THRESHOLD {
            for (decision, &(id, range)) in out.iter_mut().zip(items) {
                *decision = self.decide(id, range);
            }
            return;
        }
        // Track which items need probing (distinct in-bucket series runs) vs
        // items that continue the preceding in-bucket series decision.
        let mut probe_ids = Vec::with_capacity(items.len());
        // For each item in `items`: `Some(pos)` means its decision comes from
        // `probe_out[pos]` (possibly shared by consecutive runs of the same id),
        // `None` means it stays `WriteTight` or inherited `self.last`.
        let mut item_probe_pos: Vec<Option<usize>> = vec![None; items.len()];
        let mut last_in_bucket_id = self.last.map(|(id, _)| id);
        let mut last_in_bucket_probe_pos: Option<usize> = None;

        for (idx, &(id, range)) in items.iter().enumerate() {
            if !filter.contains(range) {
                continue;
            }
            if last_in_bucket_id == Some(id) {
                if let Some(pos) = last_in_bucket_probe_pos {
                    item_probe_pos[idx] = Some(pos);
                } else if let Some((_, decision)) = self.last {
                    out[idx] = decision;
                }
                continue;
            }
            let pos = probe_ids.len();
            probe_ids.push(id);
            item_probe_pos[idx] = Some(pos);
            last_in_bucket_id = Some(id);
            last_in_bucket_probe_pos = Some(pos);
        }

        if probe_ids.is_empty() {
            return;
        }
        let mut probe_out = Vec::with_capacity(probe_ids.len());
        filter.probe_batch(&probe_ids, &mut probe_out);
        for &decision in &probe_out {
            if decision == SeriesWriteDecision::WriteCover {
                self.covered = true;
                break;
            }
        }
        if let Some(delta) = self.delta.as_mut() {
            delta.record_batch(&probe_ids, &probe_out);
        }
        for (idx, maybe_pos) in item_probe_pos.into_iter().enumerate() {
            if let Some(pos) = maybe_pos {
                out[idx] = probe_out[pos];
            }
        }
        if let (Some(&last_id), Some(&last_decision)) = (probe_ids.last(), probe_out.last()) {
            self.last = Some((last_id, last_decision));
        }
    }

    /// Decision for a row whose bounds the writer already rounded to the index granularity.
    pub(crate) fn decide_rounded(
        &mut self,
        id: MetricSeriesId,
        range: FileTimeRange,
    ) -> SeriesWriteDecision {
        let Some(filter) = &self.filter else {
            return SeriesWriteDecision::WriteTight;
        };
        if !filter.contains_rounded(range) {
            return SeriesWriteDecision::WriteTight;
        }
        if let Some((last, decision)) = self.last
            && last == id
        {
            return decision;
        }
        let decision = filter.probe(id);
        self.record(id, decision);
        self.last = Some((id, decision));
        decision
    }

    fn record(&mut self, id: MetricSeriesId, decision: SeriesWriteDecision) {
        let Some(filter) = &self.filter else {
            return;
        };
        if decision == SeriesWriteDecision::WriteCover {
            self.covered = true;
        }
        if let Some(delta) = self.delta.as_mut() {
            filter.record(delta, id, decision);
        }
    }

    /// Bucket the file claims, when it has a selection.
    pub(crate) fn bounds(&self) -> Option<BucketBounds> {
        self.filter.as_ref().map(SeriesWriteFilter::bounds)
    }

    /// Whether any row of the file claims the whole bucket.
    pub(crate) fn covers_bucket(&self) -> bool {
        self.covered
    }

    /// Metric label of the write path, when the file uses the cache.
    pub(crate) fn role(&self) -> Option<&'static str> {
        self.filter.as_ref().map(|filter| filter.cache.role())
    }

    /// Returns the pending cache updates, if any, within the cache's memory budget.
    ///
    /// Pass the delta to [`SeriesIndexCache::commit_written`] on the original cache
    /// only after publishing the index. Drop it if publication fails.
    pub fn into_delta(self) -> Option<WrittenSeriesDelta> {
        self.delta.filter(|delta| !delta.is_empty())
    }
}

/// Owner key of a region in the cache.
pub fn region_owner(region_id: RegionId) -> u64 {
    region_id.as_u64()
}

#[cfg(test)]
mod tests {
    use common_time::Timestamp;
    use common_time::timestamp::TimeUnit;

    use super::*;

    const HOUR: i64 = 3_600;

    fn cache() -> Arc<SeriesIndexCache> {
        SeriesIndexCache::new(64 * 1024, HOUR, "datanode").unwrap()
    }

    fn scope(cache: &SeriesIndexCache, bucket: i64) -> CacheScope {
        cache.acquire_scope(1, 0, bucket).unwrap()
    }

    fn id(tsid: u64) -> MetricSeriesId {
        MetricSeriesId { table_id: 7, tsid }
    }

    fn commit(cache: &Arc<SeriesIndexCache>, filter: &SeriesWriteFilter, rows: &[(u64, bool)]) {
        let mut delta = filter.new_delta();
        for (tsid, covered) in rows {
            let decision = if *covered {
                SeriesWriteDecision::WriteCover
            } else {
                SeriesWriteDecision::WriteTight
            };
            filter.record(&mut delta, id(*tsid), decision);
        }
        cache.commit_written(&delta);
    }

    fn filter(cache: &Arc<SeriesIndexCache>, bucket: i64) -> SeriesWriteFilter {
        let scope = scope(cache, bucket);
        let bounds = cache
            .bucket()
            .bounds(bucket, TimeUnit::Millisecond)
            .unwrap();
        SeriesWriteFilter::new(Arc::clone(cache), scope, bounds)
    }

    #[test]
    fn empty_cache_writes_tight_rows() {
        let cache = cache();
        let filter = filter(&cache, 0);
        assert_eq!(
            SeriesWriteDecision::WriteTight,
            filter.decide(id(1), (ts(0), ts(1)))
        );
    }

    #[test]
    fn a_tight_row_admits_only_a_covering_row() {
        let cache = cache();
        let filter = filter(&cache, 0);
        commit(&cache, &filter, &[(1, false)]);
        assert_eq!(
            SeriesWriteDecision::WriteCover,
            filter.decide(id(1), (ts(0), ts(1)))
        );
        // Another series of the same write is unaffected.
        assert_eq!(
            SeriesWriteDecision::WriteTight,
            filter.decide(id(2), (ts(0), ts(1)))
        );
    }

    #[test]
    fn a_covering_row_admits_a_skip() {
        let cache = cache();
        let filter = filter(&cache, 0);
        commit(&cache, &filter, &[(1, true)]);
        assert_eq!(
            SeriesWriteDecision::Skip,
            filter.decide(id(1), (ts(0), ts(1)))
        );
        assert_eq!(1, cache.active_entries());
    }

    #[test]
    fn a_late_tight_row_keeps_the_entry_active() {
        let cache = cache();
        let filter = filter(&cache, 0);
        commit(&cache, &filter, &[(1, true)]);
        // A concurrent writer that still saw an empty cache publishes after the covering row.
        commit(&cache, &filter, &[(1, false)]);
        assert_eq!(
            SeriesWriteDecision::Skip,
            filter.decide(id(1), (ts(0), ts(1)))
        );
    }

    #[test]
    fn rows_outside_the_bucket_keep_their_actual_range() {
        let cache = cache();
        let filter = filter(&cache, 0);
        let next = ts(HOUR * 1_000);
        assert_eq!(
            SeriesWriteDecision::WriteTight,
            filter.decide(id(1), (next, next))
        );
        commit(&cache, &filter, &[(1, true)]);
        assert_eq!(
            SeriesWriteDecision::Skip,
            filter.decide(id(1), (ts(0), ts(1)))
        );
        assert_eq!(
            SeriesWriteDecision::WriteTight,
            filter.decide(id(1), (next, next))
        );
    }

    #[test]
    fn buckets_are_isolated() {
        let cache = cache();
        let first = filter(&cache, 0);
        commit(&cache, &first, &[(1, true)]);
        let second = filter(&cache, 1);
        assert_eq!(
            SeriesWriteDecision::WriteTight,
            second.decide(id(1), (ts(HOUR * 1_000), ts(HOUR * 1_000)))
        );
    }

    #[test]
    fn a_new_version_drops_the_previous_scopes() {
        let cache = cache();
        let old = cache.acquire_scope(1, 0, 0).unwrap();
        let new = cache.acquire_scope(1, 5, 0).unwrap();
        assert!(old.id() != new.id());
        assert!(!cache.scope_is_active(old));
        assert!(cache.scope_is_active(new));
        assert_eq!(1, cache.owners());
    }

    #[test]
    fn an_owner_keeps_two_buckets_only() {
        let cache = cache();
        assert!(cache.acquire_scope(1, 0, 10).is_some());
        let current = cache.acquire_scope(1, 0, 11).unwrap();
        let previous = cache.acquire_scope(1, 0, 10).unwrap();
        assert!(cache.scope_is_active(previous));
        // Two buckets behind the newest one is a backfill.
        assert!(cache.acquire_scope(1, 0, 9).is_none());
        assert!(cache.acquire_scope(1, 0, 12).is_some());
        assert!(!cache.scope_is_active(previous));
        assert!(cache.scope_is_active(current));
    }

    #[test]
    fn an_invalidated_owner_writes_tight_rows() {
        let cache = cache();
        let filter = filter(&cache, 0);
        commit(&cache, &filter, &[(1, true)]);
        cache.invalidate_owner(1);
        assert_eq!(0, cache.owners());
        assert_eq!(
            SeriesWriteDecision::WriteTight,
            filter.decide(id(1), (ts(0), ts(1)))
        );
        commit(&cache, &filter, &[(1, true)]);
        assert_eq!(0, cache.active_entries());
    }

    #[test]
    fn invalidate_buckets_selects_windows() {
        let cache = cache();
        let first = filter(&cache, 0);
        commit(&cache, &first, &[(1, true)]);
        let second = filter(&cache, 1);
        commit(&cache, &second, &[(2, true)]);

        cache.invalidate_buckets(1, |bucket| bucket == 0);
        assert_eq!(
            SeriesWriteDecision::WriteTight,
            first.decide(id(1), (ts(0), ts(1)))
        );
        assert_eq!(
            SeriesWriteDecision::Skip,
            second.decide(id(2), (ts(HOUR * 1_000), ts(HOUR * 1_000)))
        );
    }

    #[test]
    fn a_committed_delta_releases_its_reservation() {
        let cache = cache();
        let filter = filter(&cache, 0);
        let mut delta = filter.new_delta();
        filter.record(&mut delta, id(1), SeriesWriteDecision::WriteCover);
        filter.record(&mut delta, id(2), SeriesWriteDecision::WriteTight);
        filter.record(&mut delta, id(3), SeriesWriteDecision::Skip);
        let charged = delta.charged_bytes();
        assert_eq!(2 * size_of::<MetricSeriesId>(), charged);
        assert_eq!(charged, cache.pending_bytes());
        cache.commit_written(&delta);
        drop(delta);
        assert_eq!(0, cache.pending_bytes());
    }

    #[test]
    fn the_registry_capacity_stops_new_owners() {
        let cache = SeriesIndexCache::new(MIN_CACHE_BYTES, HOUR, "datanode").unwrap();
        let capacity = cache.owner_capacity;
        assert!(capacity > 0);
        for owner in 0..capacity as u64 {
            assert!(cache.acquire_scope(owner, 0, 0).is_some(), "{owner}");
        }
        assert!(cache.acquire_scope(capacity as u64, 0, 0).is_none());
        // A known owner keeps working.
        assert!(cache.acquire_scope(0, 0, 1).is_some());

        // Revoking one owner's windows releases its slot, so a new owner can take it.
        cache.invalidate_buckets(0, |_| true);
        assert_eq!(capacity - 1, cache.owners());
        assert!(cache.acquire_scope(capacity as u64, 0, 0).is_some());
        assert_eq!(capacity, cache.owners());
    }

    /// Revoking every window of an owner drops it instead of leaving an empty entry behind.
    #[test]
    fn revoking_the_last_window_drops_the_owner() {
        let cache = cache();
        let first = scope(&cache, 0);
        let second = scope(&cache, 1);
        assert_eq!(1, cache.owners());
        assert_eq!(2, cache.scopes());

        // One window left keeps the owner.
        cache.invalidate_buckets(1, |bucket| bucket == 0);
        assert_eq!(1, cache.owners());
        assert_eq!(1, cache.scopes());
        assert!(!cache.scope_is_active(first));
        assert!(cache.scope_is_active(second));

        cache.invalidate_buckets(1, |bucket| bucket == 1);
        assert_eq!(0, cache.owners());
        assert_eq!(0, cache.scopes());
        assert!(!cache.scope_is_active(second));
        let occupancy = cache.refresh_occupancy();
        assert_eq!(0, occupancy.live);
        assert_eq!(0, occupancy.owners);
    }

    #[test]
    fn scope_ids_are_never_reused_after_exhaustion() {
        let cache = SeriesIndexCache::new(MIN_CACHE_BYTES, HOUR, "datanode").unwrap();
        cache
            .registry
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .next_id = u32::MAX;
        assert!(cache.acquire_scope(1, 0, 0).is_some());
        assert!(cache.acquire_scope(1, 0, 1).is_none());
        assert!(
            cache
                .registry
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .exhausted
        );
    }

    /// A stored bound rounds the last index granularity of a bucket up to the bucket end.
    #[test]
    fn a_row_in_the_last_granularity_is_eligible() {
        let cache = cache();
        let end = HOUR * 1_000;
        let last_minute = (ts(end - 60_000), ts(end));
        let mut selection = SeriesSelection::new(filter(&cache, 0));
        assert_eq!(
            SeriesWriteDecision::WriteTight,
            selection.decide_rounded(id(1), last_minute)
        );
        let delta = selection
            .into_delta()
            .expect("the row is inside the bucket and is recorded");
        assert_eq!(1, delta.tight().len());

        // A row strictly in the next bucket rounds to a later bound and is not recorded.
        let next = (ts(end), ts(end + 60_000));
        let mut selection = SeriesSelection::new(filter(&cache, 0));
        assert_eq!(
            SeriesWriteDecision::WriteTight,
            selection.decide_rounded(id(1), next)
        );
        assert!(selection.into_delta().is_none());
    }

    /// The file claims the bucket because of the rows it decided, not because of the delta
    /// that may have hit its budget.
    #[test]
    fn a_covering_row_claims_the_bucket() {
        let cache = cache();
        let filter = filter(&cache, 0);
        commit(&cache, &filter, &[(1, false)]);
        let mut selection = SeriesSelection::new(filter);
        assert!(!selection.covers_bucket());
        assert_eq!(
            SeriesWriteDecision::WriteCover,
            selection.decide(id(1), (ts(0), ts(1)))
        );
        assert!(selection.covers_bucket());
    }

    #[test]
    fn a_delta_stops_recording_past_the_budget() {
        let cache = SeriesIndexCache::new(MIN_CACHE_BYTES, HOUR, "datanode").unwrap();
        let filter = filter(&cache, 0);
        let mut delta = filter.new_delta();
        for tsid in 0..10_000 {
            filter.record(&mut delta, id(tsid), SeriesWriteDecision::WriteCover);
        }
        assert!(delta.overflowed());
        assert!(delta.charged_bytes() <= cache.pending_limit);
        drop(delta);
        assert_eq!(0, cache.pending_bytes());
    }

    #[test]
    fn capacity_is_bounded_by_the_budget() {
        for bytes in [MIN_CACHE_BYTES, 64 * 1024, 1024 * 1024, 128 * 1024 * 1024] {
            let budget = CacheBudget::compute(bytes);
            let cache = SeriesIndexCache::new(bytes, HOUR, "datanode").unwrap();
            assert!(
                cache.table_bytes() + budget.registry_bytes + cache.pending_limit <= bytes,
                "{bytes}"
            );
            assert!(cache.sets_per_shard >= 1, "{bytes}");
            assert!(cache.capacity() >= WAYS);
            assert_eq!(size_of::<Set>(), 136);
        }
    }

    #[test]
    fn large_budget_allocates_almost_all_memory_to_sets() {
        let capacity_bytes = 8 * 1024 * 1024 * 1024usize;
        let budget = CacheBudget::compute(capacity_bytes);
        let table_bytes = budget.sets_per_shard * SHARDS * size_of::<Set>();
        let slots = budget.sets_per_shard * SHARDS * WAYS;
        assert_eq!(budget.owner_capacity, MAX_REGISTRY_OWNERS);
        assert_eq!(budget.registry_bytes, MAX_REGISTRY_RESERVE_BYTES);
        assert_eq!(budget.pending_limit, MAX_PENDING_RESERVE_BYTES);
        assert!(table_bytes + budget.registry_bytes + budget.pending_limit <= capacity_bytes);
        // >98% of an 8 GiB cache goes directly into series slots (~497M slots vs 252M before).
        assert!(table_bytes * 100 / capacity_bytes >= 98);
        assert!(slots >= 490_000_000, "unexpected slot count: {slots}");
    }

    /// The occupancy snapshot separates the slots that still have a published row underneath.
    #[test]
    fn occupancy_counts_live_and_stale_slots() {
        let cache = cache();
        let first = filter(&cache, 0);
        commit(&cache, &first, &[(1, false), (2, true)]);
        let occupied = cache.refresh_occupancy();
        assert_eq!(2, occupied.live);
        assert_eq!(0, occupied.stale);
        assert_eq!(cache.capacity(), occupied.capacity);
        assert_eq!(1, occupied.owners);
        assert_eq!(1, occupied.scopes);

        // A revoked window leaves its slots in place. They report stale, not empty, until a later
        // row hashes into the same set and reuses them.
        cache.invalidate_owner(1);
        let revoked = cache.refresh_occupancy();
        assert_eq!(0, revoked.live);
        assert_eq!(2, revoked.stale);
        assert_eq!(0, revoked.owners);
        assert_eq!(0, revoked.scopes);

        // Rows of a new window count as live, and they can only shrink the stale part.
        let renewed = filter(&cache, 0);
        let rows: Vec<(u64, bool)> = (10..510).map(|tsid| (tsid, true)).collect();
        commit(&cache, &renewed, &rows);
        let filled = cache.refresh_occupancy();
        assert_eq!(rows.len(), filled.live);
        assert!(filled.stale <= 2, "{}", filled.stale);
        assert_eq!(1, filled.scopes);
    }

    /// A sparse or interrupted writer cannot keep an old window alive by asking for it again.
    #[test]
    fn a_gap_retires_the_older_window() {
        let cache = cache();
        let old = cache.acquire_scope(1, 0, 10).unwrap();
        let newest = cache.acquire_scope(1, 0, 13).unwrap();
        assert!(cache.scope_is_active(newest));
        assert!(cache.acquire_scope(1, 0, 10).is_none());
        assert!(!cache.scope_is_active(old));
        // The previous bucket of the newest one is still admissible.
        assert!(cache.acquire_scope(1, 0, 12).is_some());
    }

    /// Filling a free slot is not an eviction.
    #[test]
    fn empty_slots_are_not_evictions() {
        let cache = cache();
        let filter = filter(&cache, 0);
        let before = crate::metrics::NARTHEX_SERIES_CACHE_EVICTIONS
            .with_label_values(&["datanode", "reclaimed"])
            .get();
        commit(&cache, &filter, &[(1, false), (2, false), (3, false)]);
        assert_eq!(
            before,
            crate::metrics::NARTHEX_SERIES_CACHE_EVICTIONS
                .with_label_values(&["datanode", "reclaimed"])
                .get()
        );
    }

    /// One series that spans several runs is probed and recorded once.
    #[test]
    fn a_series_run_is_recorded_once() {
        let cache = cache();
        let mut selection = SeriesSelection::new(filter(&cache, 0));
        for minute in 1..4 {
            let at = HOUR * minute;
            assert_eq!(
                SeriesWriteDecision::WriteTight,
                selection.decide(id(1), (ts(at), ts(at + 1_000)))
            );
        }
        let delta = selection.into_delta().expect("the run is recorded");
        assert_eq!(1, delta.tight().len());
        cache.commit_written(&delta);
        // The second visit writes the whole bucket and is recorded once as well.
        let mut selection = SeriesSelection::new(filter(&cache, 0));
        assert_eq!(
            SeriesWriteDecision::WriteCover,
            selection.decide(id(1), (ts(1_000), ts(2_000)))
        );
        assert_eq!(
            SeriesWriteDecision::WriteCover,
            selection.decide(id(1), (ts(3_000), ts(4_000)))
        );
        let delta = selection
            .into_delta()
            .expect("the covering run is recorded");
        assert_eq!(1, delta.covered().len());
    }

    /// A budget that cannot hold the shard floor is refused instead of being exceeded.
    #[test]
    fn a_tiny_budget_is_rejected() {
        assert!(SeriesIndexCache::new(MIN_CACHE_BYTES - 1, HOUR, "datanode").is_err());
        assert!(SeriesIndexCache::new(MIN_CACHE_BYTES, HOUR, "datanode").is_ok());
    }

    #[test]
    fn probe_batch_matches_individual_probes() {
        let cache = SeriesIndexCache::new(1024 * 1024, HOUR, "datanode").unwrap();
        let filter = filter(&cache, 0);
        // Mix states across >1024 distinct series (crossing PROBE_CHUNK and all 64 shards):
        // - 0..400: Active (Skip)
        // - 400..800: Probation (WriteCover)
        // - 800..1300: Absent (WriteTight)
        let active_rows: Vec<(u64, bool)> = (0..400).map(|i| (i, true)).collect();
        let probation_rows: Vec<(u64, bool)> = (400..800).map(|i| (i, false)).collect();
        commit(&cache, &filter, &active_rows);
        commit(&cache, &filter, &probation_rows);

        let ids: Vec<MetricSeriesId> = (0..1300).map(id).collect();
        let mut batched = Vec::new();
        for count in [0, 15, 16, 1025, ids.len()] {
            cache.probe_batch(filter.scope(), &ids[..count], &mut batched);
            assert_eq!(batched.len(), count);
            for (i, &decision) in batched.iter().enumerate() {
                assert_eq!(decision, cache.probe(filter.scope(), ids[i]), "series {i}");
            }
        }

        // Invalidating the owner forces probe_batch to return all WriteTight.
        cache.invalidate_owner(1);
        cache.probe_batch(filter.scope(), &ids, &mut batched);
        assert!(
            batched
                .iter()
                .all(|&d| d == SeriesWriteDecision::WriteTight)
        );
    }

    #[test]
    fn selection_records_each_run_once_across_batch_sizes() {
        use SeriesWriteDecision::{Skip, WriteCover, WriteTight};

        let cache = cache();
        let filter = filter(&cache, 0);
        commit(&cache, &filter, &[(1, true), (2, false)]);
        let inside = (ts(1_000), ts(2_000));
        let outside = (ts(HOUR * 1_000 + 1), ts(HOUR * 1_000 + 2));
        let mut rows = vec![
            (id(1), inside),
            (id(1), inside),
            (id(2), inside),
            (id(2), inside),
            (id(2), outside),
            (id(2), inside),
        ];
        rows.extend((3..40).map(|i| (id(i), inside)));
        // A three-row batch splits the run of series 2 across calls, and the out-of-bucket
        // row keeps WriteTight without discarding the in-bucket decision of its series.
        let mut expected = vec![Skip, Skip, WriteCover, WriteCover, WriteTight, WriteCover];
        expected.resize(rows.len(), WriteTight);
        for chunk_size in [3, 15, 16, rows.len()] {
            let mut selection = SeriesSelection::new(filter.clone());
            let mut decisions = Vec::new();
            let mut actual = Vec::new();
            for chunk in rows.chunks(chunk_size) {
                selection.decide_batch(chunk, &mut decisions);
                actual.extend_from_slice(&decisions);
            }
            assert_eq!(actual, expected, "chunk size {chunk_size}");
            assert!(selection.covers_bucket());
            let delta = selection.into_delta().unwrap();
            assert_eq!(delta.covered(), &[id(2)]);
            assert_eq!(delta.tight(), (3..40).map(id).collect::<Vec<_>>());
        }
    }

    /// A large batch whose whole size cannot be reserved falls back per row and
    /// stops at the budget ceiling.
    #[test]
    fn large_selection_batch_over_budget_falls_back_per_row() {
        let cache = SeriesIndexCache::new(MIN_CACHE_BYTES, HOUR, "datanode").unwrap();
        let per_id = size_of::<MetricSeriesId>();
        let capacity = cache.pending_limit / per_id;
        let rows = capacity + 1;
        let items: Vec<(MetricSeriesId, FileTimeRange)> = (0..rows as u64)
            .map(|i| (id(i), (ts(1_000), ts(2_000))))
            .collect();

        let mut selection = SeriesSelection::new(filter(&cache, 0));
        let mut decisions = Vec::new();
        selection.decide_batch(&items, &mut decisions);
        assert!(
            decisions
                .iter()
                .all(|&d| d == SeriesWriteDecision::WriteTight)
        );

        let delta = selection.into_delta().unwrap();
        assert!(delta.overflowed());
        assert_eq!(delta.tight().len(), capacity);
        assert_eq!(cache.pending_bytes(), capacity * per_id);
        drop(delta);
        assert_eq!(cache.pending_bytes(), 0);
    }

    #[test]
    fn single_and_batched_writes_charge_the_delta_owner() {
        let owner = cache();
        let other = cache();
        let mut delta = filter(&owner, 0).new_delta();
        delta.record_batch(
            &[id(1), id(2)],
            &[SeriesWriteDecision::WriteTight, SeriesWriteDecision::Skip],
        );
        other.record(&mut delta, id(3), SeriesWriteDecision::WriteCover);
        assert_eq!(owner.pending_bytes(), 2 * size_of::<MetricSeriesId>());
        assert_eq!(other.pending_bytes(), 0);
        drop(delta);
        assert_eq!(owner.pending_bytes(), 0);
        assert_eq!(other.pending_bytes(), 0);
    }

    fn find_tsids_in_same_set(
        cache: &SeriesIndexCache,
        scope: CacheScope,
        target_shard: usize,
        target_set: usize,
        count: usize,
        start_tsid: u64,
    ) -> Vec<u64> {
        let mut found = Vec::with_capacity(count);
        let mut tsid = start_tsid;
        while found.len() < count {
            let sid = id(tsid);
            if shard_index(scope, sid) == target_shard
                && set_index(scope, sid, cache.sets_per_shard) == target_set
            {
                found.push(tsid);
            }
            tsid += 1;
        }
        found
    }

    #[test]
    fn conflict_eviction_prefers_previous_bucket_and_probation_over_current_active() {
        let cache = SeriesIndexCache::new(MIN_CACHE_BYTES, HOUR, "datanode").unwrap();
        let prev = filter(&cache, 0);
        let curr = filter(&cache, 1);

        let target_shard = 0;
        let target_set = 0;
        // Fill all 8 ways of (shard 0, set 0) with:
        //   - 5 current-bucket Active
        //   - 1 current-bucket Probation
        //   - 1 previous-bucket Active
        //   - 1 previous-bucket Probation
        let curr_ids = find_tsids_in_same_set(&cache, curr.scope(), target_shard, target_set, 9, 1);
        let prev_ids =
            find_tsids_in_same_set(&cache, prev.scope(), target_shard, target_set, 2, 100_000);

        // Insert current-bucket Active entries first so they occupy the earliest slots.
        for &tsid in &curr_ids[0..5] {
            commit(&cache, &curr, &[(tsid, true)]);
        }
        let curr_prob = curr_ids[5];
        commit(&cache, &curr, &[(curr_prob, false)]);
        let prev_active = prev_ids[0];
        commit(&cache, &prev, &[(prev_active, true)]);
        let prev_prob = prev_ids[1];
        commit(&cache, &prev, &[(prev_prob, false)]);

        // 1st eviction must drop previous-bucket Probation first.
        commit(&cache, &curr, &[(curr_ids[6], true)]);
        assert_eq!(
            cache.probe(prev.scope(), id(prev_prob)),
            SeriesWriteDecision::WriteTight
        );
        assert_eq!(
            cache.probe(prev.scope(), id(prev_active)),
            SeriesWriteDecision::Skip
        );
        assert_eq!(
            cache.probe(curr.scope(), id(curr_prob)),
            SeriesWriteDecision::WriteCover
        );
        for &tsid in &curr_ids[0..5] {
            assert_eq!(
                cache.probe(curr.scope(), id(tsid)),
                SeriesWriteDecision::Skip
            );
        }

        // 2nd eviction must drop previous-bucket Active next.
        commit(&cache, &curr, &[(curr_ids[7], true)]);
        assert_eq!(
            cache.probe(prev.scope(), id(prev_active)),
            SeriesWriteDecision::WriteTight
        );
        assert_eq!(
            cache.probe(curr.scope(), id(curr_prob)),
            SeriesWriteDecision::WriteCover
        );
        for &tsid in &curr_ids[0..5] {
            assert_eq!(
                cache.probe(curr.scope(), id(tsid)),
                SeriesWriteDecision::Skip
            );
        }

        // 3rd eviction must drop current-bucket Probation before any current-bucket Active.
        commit(&cache, &curr, &[(curr_ids[8], true)]);
        assert_eq!(
            cache.probe(curr.scope(), id(curr_prob)),
            SeriesWriteDecision::WriteTight
        );
        for &tsid in &curr_ids[0..5] {
            assert_eq!(
                cache.probe(curr.scope(), id(tsid)),
                SeriesWriteDecision::Skip
            );
        }
    }

    #[test]
    fn previous_bucket_insert_does_not_evict_current_bucket_active() {
        let cache = SeriesIndexCache::new(MIN_CACHE_BYTES, HOUR, "datanode").unwrap();
        let prev = filter(&cache, 0);
        let curr = filter(&cache, 1);

        let curr_ids = find_tsids_in_same_set(&cache, curr.scope(), 0, 0, WAYS, 1);
        for &tsid in &curr_ids {
            commit(&cache, &curr, &[(tsid, true)]);
        }

        let late_prev = find_tsids_in_same_set(&cache, prev.scope(), 0, 0, 1, 500_000)[0];
        commit(&cache, &prev, &[(late_prev, true)]);

        // All 8 current-bucket Active entries remain intact.
        for &tsid in &curr_ids {
            assert_eq!(
                cache.probe(curr.scope(), id(tsid)),
                SeriesWriteDecision::Skip
            );
        }
        assert_eq!(
            cache.probe(prev.scope(), id(late_prev)),
            SeriesWriteDecision::WriteTight
        );
    }

    fn ts(value: i64) -> Timestamp {
        Timestamp::new(value, TimeUnit::Millisecond)
    }
}
