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

//! The shard cursors of a physical-sequence read.
//!
//! Such a read decides each row against the cursor of the shard its tag values fall into. One
//! rule answers the batches and files it cannot resolve that way: the rows every candidate shard
//! owes, which exist only when they all owe the same ones.

use common_telemetry::debug;
use store_api::storage::{CursorShard, RegionId, SequenceNumber, SequenceRange};

use crate::error::{Result, SequenceRangeUnsupportedSnafu};
use crate::sst::parquet::file_range::CreatorSliceFilter;

/// A candidate shard of a physical-sequence read, whose still-unresolved cursor decides which
/// rows of one batch or file it owes.
pub(crate) trait ShardCursorBound {
    /// The rows the shard still owes: `cursor < number <= until`, or `cursor < number` when the
    /// shard states no upper bound.
    fn rows_owed(&self) -> SequenceRange;
}

impl ShardCursorBound for CursorShard {
    fn rows_owed(&self) -> SequenceRange {
        match self.until {
            Some(max) => SequenceRange::GtLtEq { min: self.seq, max },
            None => SequenceRange::Gt { min: self.seq },
        }
    }
}

impl ShardCursorBound for CreatorSliceFilter {
    fn rows_owed(&self) -> SequenceRange {
        self.range
    }
}

/// The rows every candidate shard owes, when they all owe the same ones.
///
/// `None` when the set is empty or when the shards disagree.
pub(crate) fn agreed_shard_rows(shards: &[impl ShardCursorBound]) -> Option<SequenceRange> {
    let first = shards.first()?.rows_owed();
    shards
        .iter()
        .all(|shard| shard.rows_owed() == first)
        .then_some(first)
}

/// [`agreed_shard_rows`], refusing the read instead of answering `None` when the candidates
/// disagree on the rows they owe: bounding by the least advanced cursor would deliver the rows a
/// more advanced shard has already consumed.
///
/// `target` names what the read could not resolve, and `detail` says why it cannot be resolved per
/// shard. `Ok(None)` means `shards` is empty: there is nothing to decide and nothing to refuse.
pub(crate) fn agreed_shard_rows_or_refuse(
    region_id: RegionId,
    target: &str,
    shards: &[impl ShardCursorBound],
    detail: &str,
) -> Result<Option<SequenceRange>> {
    if let Some(agreed) = agreed_shard_rows(shards) {
        return Ok(Some(agreed));
    }
    if shards.is_empty() {
        return Ok(None);
    }

    let (min, max) = shard_cursor_span(shards);
    debug!(
        "Cannot resolve the shard cursors of {} of region {} (candidates {}..={}), detail: {}",
        target, region_id, min, max, detail
    );
    let mut reason = format!(
        "the physical-sequence read of {target} cannot resolve a per-shard cursor while the \
         candidate shards of the region that allocated its rows disagree on the rows they owe \
         (cursors {min}..={max}): bounding it by the least advanced cursor {min} would deliver the \
         rows a more advanced shard has already consumed."
    );
    if !detail.is_empty() {
        reason.push(' ');
        reason.push_str(detail);
    }
    SequenceRangeUnsupportedSnafu {
        region_id,
        min_seq: min,
        max_seq: max,
        reason,
    }
    .fail()
}

/// The least and the greatest cursor value of a shard set.
fn shard_cursor_span(shards: &[impl ShardCursorBound]) -> (SequenceNumber, SequenceNumber) {
    let mut span: Option<(SequenceNumber, SequenceNumber)> = None;
    for shard in shards {
        let cursor = lower_bound(shard.rows_owed());
        span = Some(match span {
            None => (cursor, cursor),
            Some((min, max)) => (min.min(cursor), max.max(cursor)),
        });
    }
    span.unwrap_or_default()
}

fn lower_bound(rows_owed: SequenceRange) -> SequenceNumber {
    match rows_owed {
        SequenceRange::Gt { min } | SequenceRange::GtLtEq { min, .. } => min,
        SequenceRange::LtEq { .. } => 0,
    }
}
