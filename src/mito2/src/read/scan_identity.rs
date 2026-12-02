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

//! What a region scan observed while reading, carried back to its caller.

use std::collections::BTreeSet;
use std::pin::Pin;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};

use common_recordbatch::adapter::{ObservedPartitionExpr, RecordBatchMetrics};
use common_recordbatch::{RecordBatchStream, SendableRecordBatchStream};
use datatypes::schema::SchemaRef;
use futures::Stream;
use partition::expr::PartitionExpr;
use snafu::ResultExt;

use crate::error::{Result, SerializePartitionExprSnafu};

/// Accumulates the partition expressions of the regions a physical-sequence read observed, one
/// [`ObservedPartitionExpr`] per `(region, partition expression)` pair.
///
/// Shared by every reader of one scan and deduplicated on insert.
#[derive(Debug, Default)]
pub(crate) struct ObservedPartitionExprs {
    slices: Mutex<BTreeSet<ObservedPartitionExpr>>,
}

pub(crate) type ObservedPartitionExprsRef = std::sync::Arc<ObservedPartitionExprs>;

impl ObservedPartitionExprs {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Records that rows of `(region_id, partition_expr)` were read.
    ///
    /// The expression is stored as its canonical identity (`PartitionExpr::as_json_str()`), which
    /// is the form a cursor entry carries. `None` is the region's complete value domain.
    pub(crate) fn record(
        &self,
        region_id: u64,
        partition_expr: Option<&PartitionExpr>,
    ) -> Result<()> {
        let partition_expr = partition_expr
            .map(|expr| expr.clone().canonicalize().as_json_str())
            .transpose()
            .context(SerializePartitionExprSnafu)?;
        // A poisoned lock cannot leave the set inconsistent (an insert is the only mutation), so
        // it is recovered instead of failing the scan.
        self.slices
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(ObservedPartitionExpr::new(region_id, partition_expr));
        Ok(())
    }

    /// Returns the observed pairs, sorted and deduplicated.
    pub(crate) fn entries(&self) -> Vec<ObservedPartitionExpr> {
        self.slices
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .cloned()
            .collect()
    }
}

/// Accumulates the creator regions of the adopted files this scan delivered rows from, i.e. the
/// regions that created a file whose rows reached this scan's output.
///
/// Shared by every reader of one scan and deduplicated on insert.
#[derive(Debug, Default)]
pub(crate) struct ForeignFileRowCreators {
    creators: Mutex<BTreeSet<u64>>,
    /// Set when rows reached this scan's output without passing a reader that records them, so the
    /// recorded set does not describe everything the scan delivered.
    replay_unknown: AtomicBool,
}

pub(crate) type ForeignFileRowCreatorsRef = std::sync::Arc<ForeignFileRowCreators>;

impl ForeignFileRowCreators {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Records that at least one row of a file `creator_region_id` created survived this region's
    /// own row filters and entered the scan's output.
    ///
    /// The evidence is reported per creator region rather than per file because a caller can only
    /// act on the creator: the numbers in the row are the creator's, and it is the creator's
    /// watermark that has to cover them.
    pub(crate) fn record(&self, creator_region_id: u64) {
        // A poisoned lock cannot leave the set inconsistent (an insert is the only mutation), so
        // it is recovered instead of failing the scan.
        self.creators
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(creator_region_id);
    }

    /// Records that this scan delivered rows this accumulator cannot speak for, so its answer is
    /// unknown instead of "delivered none".
    ///
    /// A range result replayed from the range cache, or read from a range another scan's source
    /// produced, was decoded by a reader of that other scan: no file of this scan's read was
    /// opened, so nothing here names the creators of the rows it delivered. The rows are real, and
    /// a consumer must not hear that none of them came from another region.
    pub(crate) fn record_replay_unknown(&self) {
        self.replay_unknown.store(true, Ordering::Relaxed);
    }

    /// Returns the recorded creator regions, sorted and deduplicated.
    pub(crate) fn entries(&self) -> Vec<u64> {
        self.creators
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .copied()
            .collect()
    }

    /// Returns the answer this scan states: the creator regions whose rows it delivered, or `None`
    /// when it cannot say which those were.
    pub(crate) fn answer(&self) -> Option<Vec<u64>> {
        if self.replay_unknown.load(Ordering::Relaxed) {
            return None;
        }
        Some(self.entries())
    }
}

/// Wraps a scan stream so its terminal metrics carry the slices the scan read and which adopted
/// files it delivered rows from.
///
/// Mirrors how a region reports its snapshot watermark: the facts travel with the result instead
/// of a side channel, so a caller that stops reading early never observes a statement about rows
/// it did not receive.
pub(crate) struct ScanIdentityStream {
    stream: SendableRecordBatchStream,
    observed_slices: Option<ObservedPartitionExprsRef>,
    foreign_file_row_creators: Option<ForeignFileRowCreatorsRef>,
}

impl ScanIdentityStream {
    /// Wraps `stream`, or returns it unchanged when the scan reports neither fact.
    pub(crate) fn wrap(
        stream: SendableRecordBatchStream,
        observed_slices: Option<ObservedPartitionExprsRef>,
        foreign_file_row_creators: Option<ForeignFileRowCreatorsRef>,
    ) -> SendableRecordBatchStream {
        if observed_slices.is_none() && foreign_file_row_creators.is_none() {
            return stream;
        }
        Box::pin(Self {
            stream,
            observed_slices,
            foreign_file_row_creators,
        })
    }
}

impl RecordBatchStream for ScanIdentityStream {
    fn name(&self) -> &str {
        self.stream.name()
    }

    fn schema(&self) -> SchemaRef {
        self.stream.schema()
    }

    fn output_ordering(&self) -> Option<&[common_recordbatch::OrderOption]> {
        self.stream.output_ordering()
    }

    fn metrics(&self) -> Option<RecordBatchMetrics> {
        let mut metrics = self.stream.metrics().unwrap_or_default();
        if let Some(observed) = &self.observed_slices {
            let slices = observed.entries();
            if !slices.is_empty() {
                metrics.observed_slices = slices;
            }
        }
        // An answer, not an absence: this read states which adopted files it delivered rows from
        // even when that is none, so the caller can tell "delivered none" from the unknown an
        // earlier build's payload states. A read that replayed a range states nothing, because it
        // did not open the files that produced the rows.
        if let Some(creators) = &self.foreign_file_row_creators {
            metrics.foreign_file_row_creators = creators.answer();
        }
        Some(metrics)
    }
}

impl Stream for ScanIdentityStream {
    type Item = common_recordbatch::error::Result<common_recordbatch::RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.stream).poll_next(cx)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.stream.size_hint()
    }
}
