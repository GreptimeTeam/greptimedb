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

use std::collections::{BTreeMap, HashMap};
use std::fmt::{Display, Formatter};
use std::sync::Arc;

use common_recordbatch::OrderOption;
use datafusion_expr::expr::Expr;
use datatypes::types::json_type::JsonNativeType;
use itertools::Itertools;
use strum::Display;

use crate::storage::SequenceNumber;

/// A hint on how to select rows from a time-series.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Display)]
pub enum TimeSeriesRowSelector {
    /// Only keep the last row of each time-series.
    #[strum(to_string = "LastRow {{ after_merge: {after_merge} }}")]
    LastRow {
        /// Whether selection runs after cross-source merge and deduplication.
        after_merge: bool,
    },
}

/// A hint on how to distribute time-series data on the scan output.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Display)]
pub enum TimeSeriesDistribution {
    /// Data are distributed by time window first. The scanner will
    /// return all data within one time window before moving to the next one.
    TimeWindowed,
    /// Data are organized by time-series first. The scanner will return
    /// all data for one time-series before moving to the next one.
    PerSeries,
}

/// One slice of a sequence-domain cursor: the region that allocated the numbers it bounds, the
/// partition expression selecting a region's value domain, the last sequence consumed inside it,
/// and — when the producer can state it — the last sequence the slice's delta covers.
///
/// The pair bounds the rows one read owes on the slice: `seq < number <= until`. The upper end
/// matters because a row's number belongs to the domain of the region that allocated it, and a
/// read of a file **another** region created compares the row against the creator's numbers:
/// without the bound, every row the creator numbered above the delta is delivered as if it were
/// part of it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CursorShard {
    /// The region that allocated the sequence numbers this slice bounds. Every slice states it on
    /// its own: one read holds slices of several creators, and a slice is never attributed to the
    /// region that happens to execute the read.
    pub creator: u64,
    /// Identity (`PartitionExpr::as_json_str()`) of the expression selecting this slice's value
    /// domain, or `None` for the creator region's complete value domain.
    pub partition_expr: Option<String>,
    /// Last sequence consumed in the domain `partition_expr` selects (exclusive lower bound).
    pub seq: SequenceNumber,
    /// Last sequence the delta of this slice covers (inclusive upper bound), when the producer
    /// states one.
    ///
    /// `None` leaves the slice unbounded above: a row above `seq` is live until proven
    /// otherwise. `Some(until)` says a row numbered above `until` belongs to a later delta and
    /// must not be delivered by a read of this one.
    pub until: Option<SequenceNumber>,
}

/// The cursor of every shard a request reads, keyed by the region that allocated the sequence
/// numbers. Shared between the request and the reader that resolves it, so the type is named once.
pub type CreatorCursorShards = Arc<BTreeMap<u64, Vec<CursorShard>>>;

impl CursorShard {
    /// Creates a slice of `creator`'s numbers whose delta is unbounded above.
    pub fn new(creator: u64, partition_expr: Option<String>, seq: SequenceNumber) -> Self {
        Self {
            creator,
            partition_expr,
            seq,
            until: None,
        }
    }

    /// Creates the slice covering a region's complete value domain, which is what a
    /// region-keyed cursor states. The region that states it allocated the numbers, so it is its
    /// own creator.
    pub fn whole_domain(creator: u64, seq: SequenceNumber) -> Self {
        Self::new(creator, None, seq)
    }

    /// Returns this slice with `until` as the inclusive upper bound of its delta
    /// ([`CursorShard::until`]).
    pub fn with_until(mut self, until: SequenceNumber) -> Self {
        self.until = Some(until);
        self
    }
}

#[derive(Default, Clone, Debug, PartialEq)]
pub struct ScanRequest {
    /// Requests bounded asynchronous exact-count preparation for a scalar COUNT.
    /// This is an optimization hint; unsupported scans retain normal execution.
    pub metadata_aggr_hint: bool,
    /// Optional projection information for the scan. `None` reads all root
    /// columns.
    pub projection: Option<Vec<usize>>,
    /// Filters pushed down
    pub filters: Vec<Expr>,
    /// Expected output ordering. This is only a hint and isn't guaranteed.
    pub output_ordering: Option<Vec<OrderOption>>,
    /// limit can be used to reduce the amount scanned
    /// from the datasource as a performance optimization.
    /// If set, it contains the amount of rows needed by the caller,
    /// The data source should return *at least* this number of rows if available.
    pub limit: Option<usize>,
    /// Optional hint to select rows from time-series.
    pub series_row_selector: Option<TimeSeriesRowSelector>,
    /// Optional constraint on the sequence number of the rows to read.
    /// If set, only rows with a sequence number **lesser or equal** to this value
    /// will be returned.
    /// This is the effective memtable upper bound used by the scan, whether provided
    /// explicitly or bound on scan open.
    pub memtable_max_sequence: Option<SequenceNumber>,
    /// Optional constraint on the minimal sequence number in the memtable.
    /// If set, only the memtables that contain sequences **greater than** this value will be scanned
    pub memtable_min_sequence: Option<SequenceNumber>,
    /// Optional constraint on the minimal sequence number in the SST files.
    /// If set, only the SST files that contain sequences greater than this value will be scanned.
    pub sst_min_sequence: Option<SequenceNumber>,
    /// Whether to skip all SST files.
    /// This is stronger than `sst_min_sequence` and also skips SST files without sequence metadata.
    pub skip_sst_files: bool,
    /// Whether to bind the effective snapshot upper bound when opening the scan.
    pub snapshot_on_scan: bool,
    /// Explicit intent to read an exact row-level sequence delta `(min, max]`
    /// across memtables and all SST files (Flow's `sequence_range` incremental
    /// mode). The engine performs exact row-level filtering only when the region
    /// preserves per-row sequences and every participating SST file is trusted;
    /// otherwise it returns a structured stale/unsupported error so the caller
    /// falls back instead of silently approximating.
    ///
    /// Historical `memtable_only` reads must never set this flag.
    pub exact_sequence_range: bool,
    /// Whether this scan reads the **physical** `__sequence` column of a file instead of
    /// virtualizing every row to the handle's admission barrier.
    ///
    /// Only a file that proves its bytes carry the numbers its allocating region assigned is
    /// compared. Every file the time range selects must state that proof, and a file whose column
    /// is a uniform barrier, a folded version, or an unproved legacy encoding **fails closed**
    /// with `SequenceRangeUnsupported` before it is pruned or a row of it is compared: the
    /// barrier, the target-effective marker and the dedup markers state nothing about the encoded
    /// numbers.
    ///
    /// A proved file of another region is filtered by [`Self::creator_cursor_shards`]: its
    /// numbers belong to the domain of the region that allocated them, so neither this region's
    /// own delta `(C, H]` — `C` its [`Self::memtable_min_sequence`], `H` its
    /// [`Self::memtable_max_sequence`] — nor the file's barrier bounds them. A proved file of this
    /// region is filtered by its own slices and, when it states none, by that delta. The read
    /// neither cuts a file's numbers at its barrier nor reports what such a cut would leave: the
    /// slices' `seq` and `until` — and, for this region's own rows, `(C, H]` — are the only bounds
    /// it applies, and its output is just the rows. Every other reader, compaction included,
    /// leaves this `false`.
    ///
    /// Such a read is a row-level form of an exact request, so it must also prove one and state
    /// at least one cursor shard; an engine that cannot prove either **fails closed** with
    /// `SequenceRangeUnsupported` instead of reading through the non-exact path.
    pub read_row_sequence: bool,
    /// Per-creator-region cursor slices a physical-sequence read filters with
    /// ([`Self::read_row_sequence`]), keyed by the region that allocated the numbers.
    ///
    /// A scan of one region may hold files it adopted from others, and a row's number then
    /// belongs to the creator's domain. The reader looks a file's
    /// `FileMeta::region_id` up here and keeps the slices whose partition expression may hold
    /// a row of the file, then compares every row against the cursor of the slice its own
    /// partition expression selects. Only a file that proved its numbers belong to the region
    /// this map keys it under is looked up at all: one without the proof of
    /// [`Self::read_row_sequence`] fails closed before any slice of it applies.
    ///
    /// The slices bound rows only. The reader neither cuts a file's numbers at its barrier nor
    /// reports which rows it delivered, so a caller must not read a new cursor out of the result:
    /// what an adopted file's rows are compared against is exactly what this map states.
    ///
    /// Empty or absent means no cursor of the file's creator domain is known, and an adopted
    /// file then **fails closed** with `SequenceRangeUnsupported`: comparing its numbers with a
    /// bound of another domain drops live rows, and reading it unfiltered delivers every
    /// already consumed row again. Every reader but a physical-sequence incremental delta
    /// leaves it `None`.
    ///
    /// The shards of the scanned region itself describe this region's own numbering, so they are
    /// bounded by the request's own snapshot upper bound and must not state a floor below the
    /// request's `memtable_min_sequence`: that floor prunes files before any row is read, and a
    /// shard consumed less than it still owes the rows in between. A shard of any region whose
    /// upper bound sits below its own cursor owes no row at all and is an invalid request.
    pub creator_cursor_shards: Option<CreatorCursorShards>,
    /// Optional hint for the distribution of time-series data.
    pub distribution: Option<TimeSeriesDistribution>,
    /// Optional hint from query-driven JSON type concretization.
    pub json_type_hint: HashMap<String, JsonNativeType>,
    /// Whether Mito should keep string primary-key columns dictionary encoded in its output.
    pub preserve_pk_dictionary_encoding: bool,
}

impl Display for ScanRequest {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        enum Delimiter {
            None,
            Init,
        }

        impl Delimiter {
            fn as_str(&mut self) -> &str {
                match self {
                    Delimiter::None => {
                        *self = Delimiter::Init;
                        ""
                    }
                    Delimiter::Init => ", ",
                }
            }
        }

        let mut delimiter = Delimiter::None;

        write!(f, "ScanRequest {{ ")?;
        if let Some(projection) = &self.projection {
            write!(f, "{}projection: {:?}", delimiter.as_str(), projection)?;
        }
        if !self.filters.is_empty() {
            write!(
                f,
                "{}filters: [{}]",
                delimiter.as_str(),
                self.filters
                    .iter()
                    .map(|f| f.to_string())
                    .collect::<Vec<_>>()
                    .join(", ")
            )?;
        }
        if let Some(output_ordering) = &self.output_ordering {
            write!(
                f,
                "{}output_ordering: {:?}",
                delimiter.as_str(),
                output_ordering
            )?;
        }
        if let Some(limit) = &self.limit {
            write!(f, "{}limit: {}", delimiter.as_str(), limit)?;
        }
        if let Some(series_row_selector) = &self.series_row_selector {
            write!(
                f,
                "{}series_row_selector: {}",
                delimiter.as_str(),
                series_row_selector
            )?;
        }
        if let Some(sequence) = &self.memtable_max_sequence {
            write!(f, "{}sequence: {}", delimiter.as_str(), sequence)?;
        }
        if let Some(sst_min_sequence) = &self.sst_min_sequence {
            write!(
                f,
                "{}sst_min_sequence: {}",
                delimiter.as_str(),
                sst_min_sequence
            )?;
        }
        if self.skip_sst_files {
            write!(
                f,
                "{}skip_sst_files: {}",
                delimiter.as_str(),
                self.skip_sst_files
            )?;
        }
        if self.snapshot_on_scan {
            write!(
                f,
                "{}snapshot_on_scan: {}",
                delimiter.as_str(),
                self.snapshot_on_scan
            )?;
        }
        if self.exact_sequence_range {
            write!(f, "{}exact_sequence_range: true", delimiter.as_str())?;
        }
        if self.read_row_sequence {
            write!(f, "{}read_row_sequence: true", delimiter.as_str())?;
        }
        if self.preserve_pk_dictionary_encoding {
            write!(
                f,
                "{}preserve_pk_dictionary_encoding: true",
                delimiter.as_str()
            )?;
        }
        if let Some(distribution) = &self.distribution {
            write!(f, "{}distribution: {}", delimiter.as_str(), distribution)?;
        }
        if !self.json_type_hint.is_empty() {
            write!(
                f,
                "{}json_type_hint: {}",
                delimiter.as_str(),
                self.json_type_hint
                    .iter()
                    .map(|(column, json_type)| format!("({column}: {json_type})"))
                    .join(", ")
            )?;
        }
        write!(f, " }}")
    }
}

#[cfg(test)]
mod tests {
    use datafusion_expr::{Operator, binary_expr, col, lit};

    use super::*;

    #[test]
    fn test_display_scan_request() {
        let request = ScanRequest {
            ..Default::default()
        };
        assert_eq!(request.to_string(), "ScanRequest {  }");

        let request = ScanRequest {
            read_row_sequence: true,
            ..Default::default()
        };
        assert_eq!(
            request.to_string(),
            "ScanRequest { read_row_sequence: true }"
        );

        let projection = Some(vec![1, 2]);
        let request = ScanRequest {
            projection,
            filters: vec![
                binary_expr(col("i"), Operator::Gt, lit(1)),
                binary_expr(col("s"), Operator::Eq, lit("x")),
            ],
            limit: Some(10),
            ..Default::default()
        };
        assert_eq!(
            request.to_string(),
            r#"ScanRequest { projection: [1, 2], filters: [i > Int32(1), s = Utf8("x")], limit: 10 }"#
        );

        let request = ScanRequest {
            filters: vec![
                binary_expr(col("i"), Operator::Gt, lit(1)),
                binary_expr(col("s"), Operator::Eq, lit("x")),
            ],
            limit: Some(10),
            ..Default::default()
        };
        assert_eq!(
            request.to_string(),
            r#"ScanRequest { filters: [i > Int32(1), s = Utf8("x")], limit: 10 }"#
        );

        let projection = Some(vec![1, 2]);
        let request = ScanRequest {
            projection,
            limit: Some(10),
            ..Default::default()
        };
        assert_eq!(
            request.to_string(),
            "ScanRequest { projection: [1, 2], limit: 10 }"
        );

        let request = ScanRequest {
            series_row_selector: Some(TimeSeriesRowSelector::LastRow { after_merge: true }),
            snapshot_on_scan: true,
            exact_sequence_range: true,
            ..Default::default()
        };
        assert_eq!(
            request.to_string(),
            "ScanRequest { series_row_selector: LastRow { after_merge: true }, snapshot_on_scan: true, exact_sequence_range: true }"
        );

        assert_eq!(
            TimeSeriesRowSelector::LastRow { after_merge: false }.to_string(),
            "LastRow { after_merge: false }"
        );

        let request = ScanRequest {
            skip_sst_files: true,
            ..Default::default()
        };
        assert_eq!(request.to_string(), "ScanRequest { skip_sst_files: true }");
    }
}
