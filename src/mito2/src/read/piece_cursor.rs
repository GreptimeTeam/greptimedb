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

//! The piece cursors of a physical-sequence read.
//!
//! Such a read decides each row against the cursor of the piece its tag values fall into. One
//! rule answers the batches and files it cannot resolve that way: the rows every candidate piece
//! owes, which exist only when they all owe the same ones.

use std::ops::BitAnd;

use common_telemetry::debug;
use datafusion::physical_plan::PhysicalExpr;
use datatypes::arrow::array::{Array, BooleanArray};
use datatypes::arrow::record_batch::RecordBatch;
use snafu::{OptionExt, ResultExt};
use store_api::storage::{CursorShard, RegionId, SequenceNumber, SequenceRange};

use crate::error::{
    EvalPartitionFilterSnafu, Result, SequenceRangeUnsupportedSnafu, UnexpectedSnafu,
};
use crate::memtable::PieceCursor;
use crate::sst::parquet::file_range::CreatorSliceFilter;

/// A candidate piece of a physical-sequence read, whose still-unresolved cursor decides which
/// rows of one batch or file it owes.
pub(crate) trait PieceCursorBound {
    /// The rows the piece still owes: `cursor < number <= until`, or `cursor < number` when the
    /// piece states no upper bound.
    fn rows_owed(&self) -> SequenceRange;
}

impl PieceCursorBound for CursorShard {
    fn rows_owed(&self) -> SequenceRange {
        match self.until {
            Some(max) => SequenceRange::GtLtEq { min: self.seq, max },
            None => SequenceRange::Gt { min: self.seq },
        }
    }
}

impl PieceCursorBound for PieceCursor {
    fn rows_owed(&self) -> SequenceRange {
        PieceCursor::rows_owed(self)
    }
}

impl PieceCursorBound for CreatorSliceFilter {
    fn rows_owed(&self) -> SequenceRange {
        self.range
    }
}

/// The rows every candidate piece owes, when they all owe the same ones.
///
/// `None` when the set is empty or when the pieces disagree.
pub(crate) fn agreed_piece_rows(pieces: &[impl PieceCursorBound]) -> Option<SequenceRange> {
    let first = pieces.first()?.rows_owed();
    pieces
        .iter()
        .all(|piece| piece.rows_owed() == first)
        .then_some(first)
}

/// [`agreed_piece_rows`], refusing the read instead of answering `None` when the candidates
/// disagree on the rows they owe: bounding by the least advanced cursor would deliver the rows a
/// more advanced piece has already consumed.
///
/// `target` names what the read could not resolve, and `detail` says why it cannot be resolved per
/// piece. `Ok(None)` means `pieces` is empty: there is nothing to decide and nothing to refuse.
pub(crate) fn agreed_piece_rows_or_refuse(
    region_id: RegionId,
    target: &str,
    pieces: &[impl PieceCursorBound],
    detail: &str,
) -> Result<Option<SequenceRange>> {
    if let Some(agreed) = agreed_piece_rows(pieces) {
        return Ok(Some(agreed));
    }
    if pieces.is_empty() {
        return Ok(None);
    }

    let (min, max) = piece_cursor_span(pieces);
    debug!(
        "Cannot resolve the piece cursors of {} of region {} (candidates {}..={}), detail: {}",
        target, region_id, min, max, detail
    );
    let mut reason = format!(
        "the physical-sequence read of {target} cannot resolve a per-piece cursor while the \
         candidate pieces of the region that allocated its rows disagree on the rows they owe \
         (cursors {min}..={max}): bounding it by the least advanced cursor {min} would deliver the \
         rows a more advanced piece has already consumed."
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

/// The least and the greatest cursor value of a piece set.
fn piece_cursor_span(pieces: &[impl PieceCursorBound]) -> (SequenceNumber, SequenceNumber) {
    let mut span: Option<(SequenceNumber, SequenceNumber)> = None;
    for piece in pieces {
        let cursor = lower_bound(piece.rows_owed());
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

/// Evaluates one piece expression against a probe batch, treating a null result as "not selected"
/// (the same rule the region partition filter applies).
pub(crate) fn evaluate_piece_filter(
    filter: &dyn PhysicalExpr,
    probe: &RecordBatch,
) -> Result<BooleanArray> {
    let columnar_value = filter.evaluate(probe).context(EvalPartitionFilterSnafu)?;
    let array = columnar_value
        .into_array(probe.num_rows())
        .context(EvalPartitionFilterSnafu)?;
    let boolean = array
        .as_any()
        .downcast_ref::<BooleanArray>()
        .context(UnexpectedSnafu {
            reason: format!(
                "a partition expression must evaluate to a boolean array, got {:?}",
                array.data_type()
            ),
        })?;
    let mut selected = boolean.values().clone();
    if let Some(nulls) = boolean.nulls() {
        selected = selected.bitand(nulls.inner());
    }

    Ok(BooleanArray::from(selected))
}
