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

//! Segment fetching shared by local reads and remote recovery.

use std::collections::VecDeque;
use std::sync::Arc;

use futures::stream::BoxStream;
use snafu::ResultExt;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::task::AbortOnDropHandle;

use crate::error::{
    Error, InvalidWalObjectSnafu, ObjectStoreWalSnafu, Result, WalSegmentFetchSnafu,
};
use crate::object_store_wal::format::{FooterEntry, Record, decode_segment};
use crate::object_store_wal::io::WalObjectRead;

/// Number of segments a read fetches ahead of the one whose entries it
/// yields. On S3 a replay that fetched each segment after the previous one
/// spent about 30 ms per object; with eight fetches in flight a segment
/// arrives about every 4 ms. The segments fetched ahead also take their bytes
/// from [`READ_PREFETCH_BYTES`].
pub(crate) const READ_PREFETCH_DEPTH: usize = 8;
/// Number of ranges that a read of several regions fetches at a time.
pub(crate) const REGIONS_PREFETCH_DEPTH: usize = 32;
/// Most unused bytes between two segments of one object that one request
/// downloads along with them.
pub(crate) const MAX_UNUSED_GAP_BYTES: u64 = 1024 * 1024;
/// Bytes of decoded segments that all reads of one store, or of one remote
/// source prefix, together fetch ahead. A range counts as its length with its
/// compressed segments decoded, which bounds its payloads, plus a [`Record`]
/// per entry. A read with no other fetch always fetches the next range, as a
/// read that fetched one range at a time did, and a later range only while it
/// fits in what is left. So each read holds up to one range outside these
/// bytes: the read of one region a segment, up to about `max_batch_bytes` or
/// more for one oversized append, and a read of several regions a whole
/// [`SegmentRange`], the unused gaps in it included. While a fetch copies the
/// payloads out of the downloaded range it briefly holds the range's length
/// once more, and the raw bytes of one compressed segment.
pub(crate) const READ_PREFETCH_BYTES: usize = 64 * 1024 * 1024;

/// Segments of one object that one request downloads, ordered by offset.
pub(crate) struct SegmentRange {
    object_seq: u64,
    /// Not empty.
    segments: Vec<FooterEntry>,
}

impl SegmentRange {
    /// Splits `segments` of the object `object_seq` into as few ranges as
    /// [`MAX_UNUSED_GAP_BYTES`] allows.
    pub(crate) fn plan(object_seq: u64, mut segments: Vec<FooterEntry>) -> Vec<Self> {
        segments.sort_unstable_by_key(|entry| entry.segment_offset);
        segments
            .chunk_by(|entry, next| {
                next.segment_offset.saturating_sub(segment_end(entry)) <= MAX_UNUSED_GAP_BYTES
            })
            .map(|segments| Self {
                object_seq,
                segments: segments.to_vec(),
            })
            .collect()
    }

    fn offset(&self) -> u64 {
        self.segments[0].segment_offset
    }

    fn len(&self) -> u64 {
        let last = &self.segments[self.segments.len() - 1];
        segment_end(last).saturating_sub(self.offset())
    }
}

fn segment_end(entry: &FooterEntry) -> u64 {
    entry.segment_offset.saturating_add(entry.segment_len)
}

/// Fetches `range` with one request and decodes its segments. A segment that
/// does not decode is fetched once more on its own, since the download rather
/// than the object may be damaged; when it still does not decode its error is
/// [`crate::error::Error::InvalidWalObject`]. A failed fetch is returned as is.
async fn fetch_range(
    io: &dyn WalObjectRead,
    range: &SegmentRange,
) -> Result<Vec<Result<Vec<Record>>>> {
    let bytes = io
        .get_range(range.object_seq, range.offset(), range.len())
        .await?;
    // A download cut short gives a shorter segment, which does not decode.
    let position = |offset: u64| {
        usize::try_from(offset - range.offset()).map_or(bytes.len(), |at| at.min(bytes.len()))
    };
    let decode = |entry: &FooterEntry| {
        let segment = &bytes[position(entry.segment_offset)..position(segment_end(entry))];
        decode_segment(segment, entry).ok()
    };
    let decoded = range.segments.iter().map(decode).collect::<Vec<_>>();
    // Frees the download before any segment is fetched again.
    drop(bytes);
    let mut fetched = Vec::with_capacity(decoded.len());
    for (entry, records) in range.segments.iter().zip(decoded) {
        fetched.push(match records {
            Some(records) => Ok(records),
            None => refetch_segment(io, range.object_seq, entry).await,
        });
    }
    Ok(fetched)
}

async fn refetch_segment(
    io: &dyn WalObjectRead,
    object_seq: u64,
    entry: &FooterEntry,
) -> Result<Vec<Record>> {
    let segment = io
        .get_range(object_seq, entry.segment_offset, entry.segment_len)
        .await?;
    decode_segment(&segment, entry).with_context(|_| InvalidWalObjectSnafu {
        path: io.object_path(object_seq),
    })
}

/// Takes from `budget` the bytes `range` holds once decoded, if they are free:
/// its length with its compressed segments decoded plus a [`Record`] per entry.
fn try_reserve_prefetch_bytes(
    budget: &Arc<Semaphore>,
    range: &SegmentRange,
) -> Option<OwnedSemaphorePermit> {
    let decoded: u64 = range
        .segments
        .iter()
        .map(|e| e.saved_len() + u64::from(e.entry_count) * std::mem::size_of::<Record>() as u64)
        .sum();
    let bytes = u32::try_from(range.len().checked_add(decoded)?).ok()?;
    budget.clone().try_acquire_many_owned(bytes).ok()
}

/// Gives each of `count` segments the error that failed the fetch of all.
fn fail_segments(error: Error, count: usize) -> Vec<Result<Vec<Record>>> {
    if count == 1 {
        return vec![Err(error)];
    }
    let error = Arc::new(error);
    (0..count)
        .map(|_| Err(error.clone()).context(ObjectStoreWalSnafu))
        .collect()
}

/// Runs [`fetch_range`] on a task of its own, so the fetch proceeds while
/// the read is busy with earlier ranges, and returns the fetched segments with
/// `permit`. The task holds the permit, so the reserved bytes are released
/// only with the buffers of the fetch. Dropping the returned future, as a
/// dropped read does, aborts the task; a task that panics fails the fetch with
/// [`crate::error::Error::WalSegmentFetch`].
fn spawn_fetch_range(
    io: Arc<dyn WalObjectRead>,
    range: SegmentRange,
    permit: Option<OwnedSemaphorePermit>,
) -> impl Future<Output = (Vec<FetchedSegment>, Option<OwnedSemaphorePermit>)> + Send + 'static {
    let range = Arc::new(range);
    let (task_io, task_range) = (io.clone(), range.clone());
    let task = AbortOnDropHandle::new(common_runtime::spawn_global(async move {
        let fetched = fetch_range(task_io.as_ref(), &task_range).await;
        (fetched, permit)
    }));
    async move {
        let (fetched, permit) = task.await.unwrap_or_else(|error| {
            let path = io.object_path(range.object_seq);
            (Err(error).context(WalSegmentFetchSnafu { path }), None)
        });
        let segments = range.segments.iter().cloned();
        let fetched = fetched.unwrap_or_else(|error| fail_segments(error, segments.len()));
        let fetched = segments
            .zip(fetched)
            .map(|(entry, records)| (range.object_seq, entry, records))
            .collect();
        (fetched, permit)
    }
}

/// The sequence of an object, the footer entry of one of its segments and the
/// records of that segment.
pub(crate) type FetchedSegment = (u64, FooterEntry, Result<Vec<Record>>);

/// Fetches the segments with a request each, as [`ranges`] does.
pub(crate) fn segments(
    io: Arc<dyn WalObjectRead>,
    objects: Vec<(u64, FooterEntry)>,
    budget: Arc<Semaphore>,
) -> BoxStream<'static, FetchedSegment> {
    let segments = objects.into_iter().map(|(object_seq, entry)| SegmentRange {
        object_seq,
        segments: vec![entry],
    });
    ranges(io, segments, READ_PREFETCH_DEPTH, budget)
}

/// Fetches segments in order, up to `depth` ranges at a time, retaining
/// prefetch permits until the consumer advances. Errors are yielded for the
/// caller to apply its own recovery policy.
pub(crate) fn ranges(
    io: Arc<dyn WalObjectRead>,
    ranges: impl Iterator<Item = SegmentRange> + Send + 'static,
    depth: usize,
    budget: Arc<Semaphore>,
) -> BoxStream<'static, FetchedSegment> {
    Box::pin(async_stream::stream! {
        let mut ranges = ranges.peekable();
        let mut fetches = VecDeque::new();
        loop {
            while fetches.len() < depth {
                let Some(range) = ranges.peek() else { break; };
                let permit = if fetches.is_empty() { None } else {
                    match try_reserve_prefetch_bytes(&budget, range) {
                        Some(permit) => Some(permit),
                        None => break,
                    }
                };
                let Some(range) = ranges.next() else { break; };
                fetches.push_back(spawn_fetch_range(io.clone(), range, permit));
            }
            let Some(fetch) = fetches.pop_front() else { break; };
            let (fetched, _permit) = fetch.await;
            for segment in fetched {
                yield segment;
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use store_api::storage::RegionId;

    use super::*;
    use crate::object_store_wal::format::RawSegment;

    #[test]
    fn test_plan_splits_at_a_wide_gap() {
        const MIB: u64 = 1_048_576;
        let segment = |segment_offset| FooterEntry {
            region_id: RegionId::new(1, 1),
            min_entry_id: 1,
            max_entry_id: 1,
            entry_count: 1,
            segment_offset,
            segment_len: 10,
            segment_crc32: 0,
            raw: None,
        };
        let wide = 30 + 2 * MIB + 1;
        let ranges = SegmentRange::plan(1, vec![segment(wide), segment(20 + MIB), segment(10)]);
        // A range takes the gap in it and a record per entry from the budget.
        let budget = Arc::new(Semaphore::new(READ_PREFETCH_BYTES));
        let reserved = |range| {
            let permit = try_reserve_prefetch_bytes(&budget, range).unwrap();
            permit.num_permits() as u64
        };
        let record = std::mem::size_of::<Record>() as u64;
        let ranges = ranges
            .iter()
            .map(|range| (range.offset(), range.len(), reserved(range)));
        let first = 20 + MIB;
        assert_eq!(
            vec![(10, first, first + 2 * record), (wide, 10, 10 + record)],
            ranges.collect::<Vec<_>>()
        );
    }

    #[test]
    fn test_prefetch_reserves_the_decoded_length() {
        let segment = |segment_offset, segment_len, len| FooterEntry {
            region_id: RegionId::new(1, 1),
            min_entry_id: 1,
            max_entry_id: 1,
            entry_count: 1,
            segment_offset,
            segment_len,
            segment_crc32: 0,
            raw: Some(RawSegment { len, crc32: 0 }),
        };
        let record = std::mem::size_of::<Record>() as u32;
        let budget = Arc::new(Semaphore::new(6000));
        // A compressed segment, a gap of 10 bytes and a raw segment.
        let segments = vec![segment(100, 50, 5000), segment(160, 40, 40)];
        let range = SegmentRange::plan(1, segments).pop().unwrap();
        let permit = try_reserve_prefetch_bytes(&budget, &range).unwrap();
        assert_eq!(5000 + 10 + 40 + 2 * record, permit.num_permits() as u32);
        // The download would fit in what is left, the decoded segments do not.
        assert!(try_reserve_prefetch_bytes(&budget, &range).is_none());
    }
}
