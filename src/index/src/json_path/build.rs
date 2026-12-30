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

//! Row-wise construction of a JSON path index blob.

use std::collections::HashMap;
use std::fmt;

use crate::json_path::Directory;
use crate::json_path::Edge;
use crate::json_path::encode::{OutBlob, OutNode, estimate_peak, serialize};
use crate::json_path::format::{self, NODE_ARRAY, NODE_FIELD, NODE_ROOT};
use crate::json_path::read::{MAX_DECODE_SEGMENTS, Posting};

/// Approximation of the bookkeeping bytes a hash map entry costs on top of its
/// key and value.
const MAP_ENTRY_OVERHEAD: usize = 16;

/// First non-zero capacity a `Vec<u32>` allocates when it grows from empty.
const MIN_POSTING_CAPACITY: usize = 4;

/// Why a build was abandoned.
///
/// An abandoned build produces no blob, so the caller must fall back to a full
/// scan for that column. The reason is kept for metrics and logs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AbandonReason {
    /// The build state grew past the memory budget.
    BudgetExceeded,
    /// The build state plus the peak of the serialization grew past the budget.
    SerializeBudgetExceeded,
    /// A child was requested from a parent id that does not exist or was not
    /// reported in the current segment.
    InvalidParent,
    /// The row or segment count does not fit the format.
    RowOverflow,
    /// The description does not fit the format limits, or violates a layout invariant.
    BlobTooLarge,
}

impl fmt::Display for AbandonReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let reason = match self {
            AbandonReason::BudgetExceeded => "memory budget exceeded",
            AbandonReason::SerializeBudgetExceeded => "serialization budget exceeded",
            AbandonReason::InvalidParent => "invalid parent node",
            AbandonReason::RowOverflow => "row or segment count overflow",
            AbandonReason::BlobTooLarge => "blob exceeds format limits",
        };
        f.write_str(reason)
    }
}

#[cfg(test)]
#[derive(Debug, Clone)]
pub(super) struct BuildStats {
    pub budget: usize,
    pub rows: u64,
    pub fields: u32,
    pub peak_memory: usize,
    pub abandoned: Option<AbandonReason>,
}

#[cfg(test)]
#[derive(Debug, Clone)]
pub(super) struct BuildOutcome {
    pub blob: Option<Vec<u8>>,
    pub stats: BuildStats,
}

/// One trie node under construction.
struct BuildNode {
    kind: u8,
    /// Key id in the build-time interner; meaningful for field edges only.
    key: u32,
    /// Ascending segments in which the path was seen.
    segments: Vec<u32>,
    /// Last segment touched, so a node is updated once per segment.
    last_segment: u32,
}

/// Identity of an edge during construction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct EdgeKey {
    parent: u32,
    kind: u8,
    key: u32,
}

/// Builds the JSON path index of one column of one SST.
///
/// Rows are reported in write order: for each row the caller walks the JSON
/// document and reports every edge it descends through with [`Builder::child`],
/// then closes the row with [`Builder::finish_row`]. Rows without any key must
/// still be closed, so the row count — and therefore the segment geometry —
/// stays aligned with the SST.
///
/// The trie, the field dictionary and the postings live in memory; the build is
/// abandoned as soon as they grow past `budget`, and the memory needed to
/// serialize the blob is charged to the same budget. An abandoned build
/// releases its buffers immediately.
pub struct Builder {
    column_id: u32,
    granularity: u32,
    budget: usize,
    rows: u64,
    nodes: Vec<BuildNode>,
    edges: HashMap<EdgeKey, u32>,
    /// Field name to build-time key id.
    fields: HashMap<String, u32>,
    /// Sum of the field name lengths.
    field_bytes: usize,
    /// Slots allocated by the segment lists of the nodes.
    posting_slots: usize,
    #[cfg(test)]
    peak_memory: usize,
    abandoned: Option<AbandonReason>,
}

impl Builder {
    /// Starts the build of the index of `column_id`.
    ///
    /// `granularity` is the number of rows per segment and must be at least one;
    /// `budget` bounds the memory of the build including the serialization
    /// scratch space.
    pub fn new(column_id: u32, granularity: u32, budget: usize) -> Option<Self> {
        if granularity == 0 {
            return None;
        }
        Some(Builder {
            column_id,
            granularity,
            budget,
            rows: 0,
            nodes: vec![BuildNode {
                kind: NODE_ROOT,
                key: 0,
                segments: Vec::new(),
                last_segment: u32::MAX,
            }],
            edges: HashMap::new(),
            fields: HashMap::new(),
            field_bytes: 0,
            posting_slots: 0,
            #[cfg(test)]
            peak_memory: 0,
            abandoned: None,
        })
    }

    /// Reports that the current row has the path `parent` + `edge`, and returns
    /// the node of that path.
    ///
    /// `parent` is a node id returned by an earlier call for the same row, or
    /// zero for the root. The call both creates the node when it is new and
    /// records the current segment in its posting, so the caller only reports
    /// edges, never whole paths.
    ///
    /// Returns `None` when the parent id is unknown, was not reported in the
    /// current segment, or when the build has been abandoned; an abandoned
    /// build never emits a blob.
    pub fn child(&mut self, parent: u32, edge: Edge<'_>) -> Option<u32> {
        if self.abandoned.is_some() {
            return None;
        }
        if parent as usize >= self.nodes.len() {
            return self.abandon(AbandonReason::InvalidParent);
        }
        let Ok(segment) = u32::try_from(self.rows / self.granularity as u64) else {
            return self.abandon(AbandonReason::RowOverflow);
        };
        if parent != 0 && self.nodes[parent as usize].last_segment != segment {
            return self.abandon(AbandonReason::InvalidParent);
        }
        let (kind, key) = match edge {
            Edge::Field(name) => match self.field_id(name) {
                Ok(id) => (NODE_FIELD, id),
                Err(reason) => return self.abandon(reason),
            },
            Edge::ArrayElement => (NODE_ARRAY, 0),
        };
        let node = match self.edge_node(parent, kind, key) {
            Ok(node) => node,
            Err(reason) => return self.abandon(reason),
        };
        if let Err(reason) = self.touch(node, segment) {
            return self.abandon(reason);
        }
        if !self.charge() {
            return None;
        }
        Some(node)
    }

    /// Returns the current row's segment, if it is representable.
    pub fn current_segment(&self) -> Option<u32> {
        u32::try_from(self.rows / u64::from(self.granularity)).ok()
    }

    /// Closes the current row and advances to the next one.
    ///
    /// Rows without keys must be closed too. Returns `false` once the build has
    /// been abandoned.
    pub fn finish_row(&mut self) -> bool {
        if self.abandoned.is_some() {
            return false;
        }
        self.rows = match self.rows.checked_add(1) {
            Some(rows) => rows,
            None => {
                self.set_abandoned(AbandonReason::RowOverflow);
                return false;
            }
        };
        if format::segment_count(self.rows, self.granularity).is_none() {
            self.set_abandoned(AbandonReason::RowOverflow);
            return false;
        }
        self.charge()
    }

    /// Appends every path and segment of `directory` after the rows already built.
    ///
    /// The directory and the builder must index the same column with the same
    /// granularity, and the builder must sit on a segment boundary. The
    /// directory may end in a partial segment: its rows are added so later rows
    /// continue in that segment. Returns `false` and abandons the build when the
    /// inputs do not match, the directory has no complete postings, a posting or
    /// parent-child relation is invalid, the format limits overflow, or the
    /// budget is exceeded. An abandoned build never emits a blob.
    pub fn append_directory(&mut self, directory: &Directory<'_>) -> bool {
        if self.abandoned.is_some() {
            return false;
        }
        match self.append_directory_inner(directory) {
            Ok(()) => true,
            Err(reason) => {
                self.set_abandoned(reason);
                false
            }
        }
    }

    fn append_directory_inner(&mut self, directory: &Directory<'_>) -> Result<(), AbandonReason> {
        if directory.column_id() != self.column_id || directory.granularity() != self.granularity {
            return Err(AbandonReason::BlobTooLarge);
        }
        let granularity = u64::from(self.granularity);
        if !self.rows.is_multiple_of(granularity) || !directory.has_postings() {
            return Err(AbandonReason::BlobTooLarge);
        }
        let base =
            u32::try_from(self.rows / granularity).map_err(|_| AbandonReason::RowOverflow)?;
        let rows = self
            .rows
            .checked_add(directory.total_rows())
            .ok_or(AbandonReason::RowOverflow)?;
        let new_segment_count =
            format::segment_count(rows, self.granularity).ok_or(AbandonReason::RowOverflow)?;
        let segment_count = directory.segment_count();
        if base.checked_add(segment_count) != Some(new_segment_count) {
            return Err(AbandonReason::RowOverflow);
        }

        let mut pending = vec![(0u32, 0u32)];
        while let Some((dir_node, build_node)) = pending.pop() {
            let record = directory
                .node(dir_node)
                .ok_or(AbandonReason::BlobTooLarge)?;
            if record.child_count == 0 {
                continue;
            }
            let parent = if dir_node == 0 {
                Posting::All
            } else {
                directory
                    .posting(&record)
                    .ok_or(AbandonReason::BlobTooLarge)?
            };
            for child in record.first_child..record.first_child + record.child_count {
                let child_record = directory.node(child).ok_or(AbandonReason::BlobTooLarge)?;
                let (kind, key) = match child_record.kind {
                    NODE_FIELD => {
                        let name = directory
                            .field_key(child_record.key)
                            .ok_or(AbandonReason::BlobTooLarge)?;
                        let name =
                            std::str::from_utf8(name).map_err(|_| AbandonReason::BlobTooLarge)?;
                        (NODE_FIELD, self.field_id(name)?)
                    }
                    NODE_ARRAY => (NODE_ARRAY, 0),
                    _ => return Err(AbandonReason::BlobTooLarge),
                };
                let posting = directory
                    .posting(&child_record)
                    .ok_or(AbandonReason::BlobTooLarge)?;
                if !posting.is_subset_of(&parent, segment_count) {
                    return Err(AbandonReason::BlobTooLarge);
                }
                let build_child = self.edge_node(build_node, kind, key)?;
                self.append_posting(build_child, &posting, segment_count, base)?;
                pending.push((child, build_child));
            }
        }
        self.ensure_budget(0)?;
        self.rows = rows;
        Ok(())
    }

    /// Shifts the segments of `posting` and appends them to `node`.
    fn append_posting(
        &mut self,
        node: u32,
        posting: &Posting<'_>,
        segment_count: u32,
        base: u32,
    ) -> Result<(), AbandonReason> {
        let count = usize::try_from(posting.cardinality(segment_count))
            .map_err(|_| AbandonReason::BlobTooLarge)?;
        if count == 0 || count > MAX_DECODE_SEGMENTS {
            return Err(AbandonReason::BlobTooLarge);
        }
        let entry = &self.nodes[node as usize];
        let extra = entry
            .segments
            .len()
            .saturating_add(count)
            .saturating_sub(entry.segments.capacity())
            .saturating_mul(std::mem::size_of::<u32>());
        self.ensure_budget(extra)?;
        let mut failure = AbandonReason::BlobTooLarge;
        posting
            .for_each_segment(segment_count, |segment| {
                let shifted = segment.checked_add(base)?;
                self.touch(node, shifted)
                    .map_err(|reason| failure = reason)
                    .ok()
            })
            .ok_or(failure)?;
        self.ensure_budget(0)
    }

    /// Estimated bytes held by the build: the trie, the edge and field maps and
    /// the segment lists at their allocated capacity. An abandoned build has
    /// released its buffers.
    pub fn memory_usage(&self) -> usize {
        let mut usage = std::mem::size_of::<Builder>();
        usage = usage.saturating_add(
            self.nodes
                .capacity()
                .saturating_mul(std::mem::size_of::<BuildNode>()),
        );
        usage = usage.saturating_add(
            self.posting_slots
                .saturating_mul(std::mem::size_of::<u32>()),
        );
        usage = usage.saturating_add(self.field_bytes);
        usage = usage.saturating_add(
            self.fields
                .capacity()
                .saturating_mul(std::mem::size_of::<String>() + 4 + MAP_ENTRY_OVERHEAD),
        );
        usage.saturating_add(
            self.edges
                .capacity()
                .saturating_mul(std::mem::size_of::<EdgeKey>() + 4 + MAP_ENTRY_OVERHEAD),
        )
    }

    /// Reason the build was abandoned, if it was.
    pub fn abandoned(&self) -> Option<AbandonReason> {
        self.abandoned
    }

    /// Emits the blob, or `None` when the build was abandoned.
    pub fn finish(mut self) -> Option<Vec<u8>> {
        self.finish_inner()
    }

    /// Emits a blob covering only the first `rows` rows of the build.
    ///
    /// `rows` must be in `1..=self.rows`; otherwise this returns `None`.
    /// Segments starting after the prefix are dropped and nodes whose postings
    /// become empty are not emitted. The segment holding the last row is kept
    /// whole, so a partial last segment stays conservative.
    pub fn finish_prefix(mut self, rows: u64) -> Option<Vec<u8>> {
        if self.abandoned.is_some() || rows == 0 || rows > self.rows {
            return None;
        }
        let segment_count = format::segment_count(rows, self.granularity)?;
        for node in self.nodes.iter_mut().skip(1) {
            let kept = node
                .segments
                .partition_point(|segment| *segment < segment_count);
            node.segments.truncate(kept);
        }
        self.rows = rows;
        self.finish_inner()
    }

    fn finish_inner(&mut self) -> Option<Vec<u8>> {
        if self.abandoned.is_some() {
            None
        } else {
            self.build_blob()
        }
    }

    /// Bytes the serialization copies on top of the build state before the blob
    /// buffer exists: the drained dictionary, its remap, the dictionary
    /// references, the child lists, the breadth-first queue and the node list.
    fn serialize_buffers(&self) -> usize {
        let fields = self.fields.len();
        let nodes = self.nodes.len();
        let edges = self.edges.len();
        let mut bytes = fields.saturating_mul(std::mem::size_of::<(String, u32)>());
        bytes = bytes.saturating_add(fields.saturating_mul(std::mem::size_of::<u32>()));
        bytes = bytes.saturating_add(fields.saturating_mul(std::mem::size_of::<&[u8]>()));
        bytes = bytes.saturating_add(nodes.saturating_mul(std::mem::size_of::<Vec<u32>>()));
        bytes = bytes.saturating_add(nodes.saturating_mul(std::mem::size_of::<OutNode>()));
        bytes = bytes.saturating_add(nodes.saturating_mul(std::mem::size_of::<u32>()));
        // A child list starts at four slots and doubles while it grows.
        let slots = edges
            .saturating_mul(2)
            .saturating_add(nodes.saturating_mul(4));
        bytes.saturating_add(slots.saturating_mul(std::mem::size_of::<u32>()))
    }

    /// Serializes the trie, charging the whole serialization to the budget
    /// before anything is allocated.
    fn build_blob(&mut self) -> Option<Vec<u8>> {
        let Some(segment_count) = format::segment_count(self.rows, self.granularity) else {
            self.set_abandoned(AbandonReason::RowOverflow);
            return None;
        };
        let usage = self.memory_usage();
        let buffers = self.serialize_buffers();
        let estimate = estimate_peak(
            self.field_bytes,
            self.fields.len(),
            self.nodes.len(),
            segment_count,
            |index| (self.nodes[index].kind, self.nodes[index].segments.len()),
        );
        let peak = usage.saturating_add(buffers).saturating_add(estimate);
        #[cfg(test)]
        {
            self.peak_memory = self.peak_memory.max(peak);
        }
        if peak > self.budget {
            self.set_abandoned(AbandonReason::SerializeBudgetExceeded);
            return None;
        }

        let mut fields: Vec<(String, u32)> = self.fields.drain().collect();
        fields.sort_unstable_by(|left, right| left.0.as_bytes().cmp(right.0.as_bytes()));
        let mut remap = vec![0u32; fields.len()];
        for (sorted, (_, build)) in fields.iter().enumerate() {
            remap[*build as usize] = sorted as u32;
        }
        let dict_keys: Vec<&[u8]> = fields.iter().map(|(name, _)| name.as_bytes()).collect();

        let expected_nodes = 1 + self.nodes[1..]
            .iter()
            .filter(|node| !node.segments.is_empty())
            .count();
        let mut children: Vec<Vec<u32>> = vec![Vec::new(); self.nodes.len()];
        for (edge, node) in &self.edges {
            if !self.nodes[*node as usize].segments.is_empty() {
                children[edge.parent as usize].push(*node);
            }
        }
        for list in &mut children {
            list.sort_unstable_by_key(|node| {
                let node = &self.nodes[*node as usize];
                let key = if node.kind == NODE_FIELD {
                    remap[node.key as usize]
                } else {
                    0
                };
                (node.kind, key)
            });
        }

        let mut nodes = Vec::with_capacity(self.nodes.len());
        let mut queue = std::collections::VecDeque::with_capacity(self.nodes.len());
        queue.push_back(0u32);
        while let Some(node) = queue.pop_front() {
            let first_child = u32::try_from(nodes.len() + 1 + queue.len()).ok()?;
            let list = &children[node as usize];
            queue.extend(list.iter().copied());
            let build = &mut self.nodes[node as usize];
            nodes.push(OutNode {
                kind: build.kind,
                key: if build.kind == NODE_FIELD {
                    remap[build.key as usize]
                } else {
                    0
                },
                first_child,
                child_count: u32::try_from(list.len()).ok()?,
                segments: std::mem::take(&mut build.segments),
            });
        }
        if nodes.len() != expected_nodes {
            return None;
        }

        let out = OutBlob {
            column_id: self.column_id,
            granularity: self.granularity,
            total_rows: self.rows,
            dict_keys,
            nodes,
        };
        let blob = serialize(&out);
        if blob.is_none() {
            self.set_abandoned(AbandonReason::BlobTooLarge);
        }
        blob
    }

    /// Resolves the build-time key id of a field name, interning it when needed.
    ///
    /// A new name is budgeted before it is copied, so it is neither inserted
    /// nor counted when it does not fit.
    fn field_id(&mut self, name: &str) -> Result<u32, AbandonReason> {
        if let Some(id) = self.fields.get(name) {
            return Ok(*id);
        }
        let id = u32::try_from(self.fields.len()).map_err(|_| AbandonReason::BlobTooLarge)?;
        let field_bytes = self
            .field_bytes
            .checked_add(name.len())
            .ok_or(AbandonReason::BlobTooLarge)?;
        let usage = self.memory_usage().saturating_add(name.len());
        if usage > self.budget {
            #[cfg(test)]
            {
                self.peak_memory = self.peak_memory.max(usage);
            }
            return Err(AbandonReason::BudgetExceeded);
        }
        self.field_bytes = field_bytes;
        self.fields.insert(name.to_owned(), id);
        Ok(id)
    }

    /// Returns the node reached from `parent` through edge `(kind, key)`,
    /// creating it when needed.
    fn edge_node(&mut self, parent: u32, kind: u8, key: u32) -> Result<u32, AbandonReason> {
        let edge_key = EdgeKey { parent, kind, key };
        if let Some(node) = self.edges.get(&edge_key) {
            return Ok(*node);
        }
        let node = u32::try_from(self.nodes.len()).map_err(|_| AbandonReason::BlobTooLarge)?;
        self.nodes.push(BuildNode {
            kind,
            key,
            segments: Vec::new(),
            last_segment: u32::MAX,
        });
        self.edges.insert(edge_key, node);
        Ok(node)
    }

    /// Records `segment` in the posting of `node`, at most once per segment.
    ///
    /// The capacity the segment list would grow to is budgeted before the
    /// allocation, so an over-budget grow is abandoned without taking place.
    fn touch(&mut self, node: u32, segment: u32) -> Result<(), AbandonReason> {
        let (len, capacity) = {
            let entry = &mut self.nodes[node as usize];
            if entry.last_segment == segment || entry.segments.last() == Some(&segment) {
                entry.last_segment = segment;
                return Ok(());
            }
            (entry.segments.len(), entry.segments.capacity())
        };
        if len == capacity {
            // Mirrors the amortized growth of `Vec::push`, including the first
            // non-zero capacity of a four-byte element.
            let grown = capacity
                .saturating_mul(2)
                .max(len.saturating_add(1))
                .max(MIN_POSTING_CAPACITY);
            let added = grown
                .saturating_sub(capacity)
                .saturating_mul(std::mem::size_of::<u32>());
            self.ensure_budget(added)?;
        }
        let entry = &mut self.nodes[node as usize];
        entry.segments.push(segment);
        entry.last_segment = segment;
        self.posting_slots = self
            .posting_slots
            .saturating_add(entry.segments.capacity().saturating_sub(capacity));
        Ok(())
    }

    fn set_abandoned(&mut self, reason: AbandonReason) {
        if self.abandoned.is_none() {
            self.abandoned = Some(reason);
            self.release_buffers();
        }
    }

    /// Drops the build state so an abandoned builder retains no large buffers.
    fn release_buffers(&mut self) {
        self.nodes = Vec::new();
        self.edges = HashMap::new();
        self.fields = HashMap::new();
        self.field_bytes = 0;
        self.posting_slots = 0;
    }

    fn abandon<T>(&mut self, reason: AbandonReason) -> Option<T> {
        self.set_abandoned(reason);
        None
    }

    /// Checks that the current usage plus `extra` fits the budget.
    fn ensure_budget(&mut self, extra: usize) -> Result<(), AbandonReason> {
        let usage = self.memory_usage().saturating_add(extra);
        #[cfg(test)]
        {
            self.peak_memory = self.peak_memory.max(usage);
        }
        if usage > self.budget {
            return Err(AbandonReason::BudgetExceeded);
        }
        Ok(())
    }

    /// Stops the build when the current usage exceeds the budget.
    fn charge(&mut self) -> bool {
        match self.ensure_budget(0) {
            Ok(()) => true,
            Err(reason) => {
                self.set_abandoned(reason);
                false
            }
        }
    }
}

#[cfg(test)]
impl Builder {
    pub(super) fn into_outcome(mut self) -> BuildOutcome {
        // `build_blob` drains the field dictionary, so its size is sampled here.
        let fields = u32::try_from(self.fields.len()).unwrap_or(u32::MAX);
        let blob = self.finish_inner();
        let stats = BuildStats {
            budget: self.budget,
            rows: self.rows,
            fields,
            peak_memory: self.peak_memory,
            abandoned: self.abandoned,
        };
        BuildOutcome { blob, stats }
    }
}

#[cfg(test)]
mod tests {
    use super::super::Edge;
    use super::{AbandonReason, Builder};

    const MIB: usize = 1 << 20;
    const BUDGET: usize = MIB;

    /// Memory a build of four rows of one field holds once it is complete.
    fn filled_usage() -> usize {
        let mut builder = Builder::new(1, 4, BUDGET).expect("builder");
        for _ in 0..4 {
            assert!(builder.child(0, Edge::Field("a")).is_some());
            assert!(builder.finish_row());
        }
        builder.memory_usage()
    }

    fn build(budget: usize) -> super::BuildOutcome {
        named_rows(Edge::Field("a"), budget)
    }

    fn named_rows(edge: Edge<'_>, budget: usize) -> super::BuildOutcome {
        let mut builder = Builder::new(1, 4, budget).expect("builder");
        for _ in 0..4 {
            assert!(builder.child(0, edge).is_some());
            assert!(builder.finish_row());
        }
        builder.into_outcome()
    }

    #[test]
    fn the_serialization_scratch_space_is_charged_before_it_is_allocated() {
        let used = filled_usage();
        let outcome = build(used);
        assert_eq!(
            outcome.stats.abandoned,
            Some(AbandonReason::SerializeBudgetExceeded)
        );
        assert!(outcome.blob.is_none());
        // The peak the serialization would have reached is what does not fit.
        assert!(outcome.stats.peak_memory > outcome.stats.budget);

        let outcome = build(used + 4096);
        assert_eq!(outcome.stats.abandoned, None);
        assert!(outcome.blob.is_some());
        assert!(outcome.stats.peak_memory <= outcome.stats.budget);
    }

    #[test]
    fn the_field_count_is_kept_after_the_dictionary_is_drained() {
        let outcome = build(BUDGET);
        assert_eq!(outcome.stats.abandoned, None);
        assert!(outcome.blob.is_some());
        assert_eq!(outcome.stats.fields, 1);
    }

    #[test]
    fn a_megabyte_field_name_stays_inside_two_and_a_half_megabytes() {
        let name = "a".repeat(MIB);
        let outcome = named_rows(Edge::Field(name.as_str()), 2 * MIB + MIB / 2);
        assert_eq!(outcome.stats.abandoned, None);
        assert!(outcome.blob.is_some());
        assert_eq!(outcome.stats.fields, 1);
        assert!(outcome.stats.peak_memory <= outcome.stats.budget);

        let outcome = named_rows(Edge::Field(name.as_str()), MIB + MIB / 2);
        assert_eq!(
            outcome.stats.abandoned,
            Some(AbandonReason::SerializeBudgetExceeded)
        );
        assert!(outcome.blob.is_none());
        assert_eq!(outcome.stats.fields, 1);
    }

    #[test]
    fn a_dictionary_that_does_not_fit_is_rejected_before_it_is_copied() {
        let name = "a".repeat(MIB);
        let mut builder = Builder::new(1, 4, 4 * MIB).expect("builder");
        for _ in 0..4 {
            assert!(builder.child(0, Edge::Field(name.as_str())).is_some());
            assert!(builder.finish_row());
        }
        // The trie fits, but only a kilobyte is left for the megabyte of field
        // names the serialization would copy.
        builder.budget = builder.memory_usage() + 1024;
        let outcome = builder.into_outcome();
        assert_eq!(
            outcome.stats.abandoned,
            Some(AbandonReason::SerializeBudgetExceeded)
        );
        assert!(outcome.blob.is_none());
        assert_eq!(outcome.stats.fields, 1);
        assert!(outcome.stats.peak_memory > outcome.stats.budget);
    }

    #[test]
    fn a_posting_capacity_growth_is_charged_before_it_is_allocated() {
        const BUDGET: usize = 600 * 1024;
        let mut builder = Builder::new(1, 1, BUDGET).expect("builder");
        // The posting vector fills to 131,072 slots; the next segment doubles
        // its capacity and would retain over a megabyte past the budget.
        for _ in 0..131_072 {
            assert!(builder.child(0, Edge::Field("a")).is_some());
            assert!(builder.finish_row());
        }
        assert!(builder.memory_usage() <= BUDGET);
        assert!(builder.child(0, Edge::Field("a")).is_none());
        assert_eq!(builder.abandoned(), Some(AbandonReason::BudgetExceeded));
        // Only the fixed builder fields remain; the posting and trie buffers
        // were released on abandonment.
        assert_eq!(builder.memory_usage(), std::mem::size_of::<Builder>());
        let outcome = builder.into_outcome();
        assert_eq!(outcome.stats.abandoned, Some(AbandonReason::BudgetExceeded));
        assert!(outcome.blob.is_none());
        assert!(outcome.stats.peak_memory > outcome.stats.budget);
    }

    #[test]
    fn a_kilobyte_budget_emits_no_blob() {
        let name = "a".repeat(MIB);
        let mut builder = Builder::new(1, 4, 1024).expect("builder");
        assert!(builder.child(0, Edge::Field(name.as_str())).is_none());
        assert!(builder.fields.is_empty());
        assert_eq!(builder.field_bytes, 0);
        let outcome = builder.into_outcome();
        assert_eq!(outcome.stats.abandoned, Some(AbandonReason::BudgetExceeded));
        assert!(outcome.blob.is_none());
        assert_eq!(outcome.stats.fields, 0);
    }
}
