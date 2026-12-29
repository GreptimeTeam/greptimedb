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

//! Memory-resident row bound and scan cost (`max_rows`, `scan_cost_bytes`)
//! over non-disjoint SSTs/row groups and time-intersecting memtables.
//!
//! Evaluates predicates directly against the pinned [`Version`] manifest view and
//! already-decoded Parquet footers in [`CacheStrategy::get_sst_meta_data_from_mem_cache`]
//! with [`PageIndexPolicy::Skip`], performing zero compact-footer decodes and zero
//! disk or object-store I/O.

use std::collections::BTreeSet;
use std::time::Instant;

use api::v1::SemanticType;
use bytes::Bytes;
use common_time::Timestamp;
use common_time::range::TimestampRange;
use common_time::timestamp::TimeUnit;
use datafusion_common::ScalarValue;
use datatypes::arrow::datatypes::DataType as ArrowDataType;
use datatypes::data_type::DataType;
use datatypes::prelude::ConcreteDataType;
use mito_codec::row_converter::{DensePrimaryKeyCodec, PrimaryKeyCodec};
use parquet::file::metadata::{PageIndexPolicy, RowGroupMetaData};
use parquet::file::statistics::Statistics as ParquetStatistics;
use store_api::codec::PrimaryKeyEncoding;
use store_api::metadata::{RegionMetadata, RegionMetadataRef};
use store_api::region_engine::{
    ExpectedScanColumn, FirstKeyRange, RegionScanBounds, RegionScanBoundsOutcome,
    RegionScanBoundsRequest,
};
use store_api::storage::ColumnId;

use crate::cache::{CacheStrategy, CachedSstMeta};
use crate::read::scan_region::aggr::{AggrFilters, KeyBoundMatch, leftmost_primary_key};
use crate::region::version::Version;
use crate::sst::FormatType;
use crate::sst::file::FileHandle;
use crate::sst::parquet::flat_format::{FlatReadFormat, sst_column_id_indices};
use crate::sst::parquet::format::scalar_leaf_index;
use crate::sst::parquet::metadata::{primary_key_leaf_index, time_index_leaf_and_unit};
use crate::sst::primary_key::PrimaryKeyRangeMapper;

/// Computes a row bound and scan cost directly against a pinned [`Version`]
/// without opening a scanner or performing any I/O.
pub(crate) async fn scan_version_bounds(
    version: &Version,
    cache_strategy: &CacheStrategy,
    has_extension_range_provider: bool,
    request: &RegionScanBoundsRequest,
) -> RegionScanBoundsOutcome {
    let mut budget = BudgetTracker::new(request.deadline, request.max_work_units);
    if !budget.check_deadline() {
        return budget.outcome(None);
    }
    if has_extension_range_provider
        || version.has_pending_tails()
        || version.options.sst_format == Some(FormatType::Narthex)
    {
        return budget.outcome(None);
    }

    let metadata = &version.metadata;
    if !expected_columns_match(metadata, &request.expected_columns) {
        return budget.outcome(None);
    }
    let mut first_key_hint = FirstKeyHintPlan::new(metadata, request);

    let Some(parsed) = AggrFilters::for_pruning(metadata, &request.filters) else {
        return budget.outcome(None);
    };
    let pruning_range = parsed.pruning_time_range();

    let mut total_rows: u64 = 0;
    let mut total_bytes: u64 = 0;

    for memtable in version.memtables.list_memtables() {
        if !budget.check_deadline() || !budget.consume(1) {
            return budget.outcome(None);
        }
        // stats() may visit more parts than it reports as ranges. Charge the
        // reported work even if we have to discard its result or prune this table.
        let stats = memtable.stats();
        if !budget.charge_ranges(stats.num_ranges) || !budget.check_deadline() {
            return budget.outcome(None);
        }
        if stats.num_rows == 0 {
            if !memtable.is_empty() {
                return budget.outcome(None);
            }
            continue;
        }
        let Some((start, end)) = stats.time_range() else {
            return budget.outcome(None);
        };
        if start > end {
            return budget.outcome(None);
        }
        if let Some(pruning_range) = &pruning_range
            && TimestampRange::new_inclusive(Some(start), Some(end)).intersects(pruning_range)
        {
            if stats.estimated_bytes == 0 {
                return budget.outcome(None);
            }
            if !parsed.is_contradictory() {
                let (Ok(mem_rows), Ok(mem_bytes)) = (
                    u64::try_from(stats.num_rows),
                    u64::try_from(stats.estimated_bytes),
                ) else {
                    return budget.outcome(None);
                };
                let (Some(next_rows), Some(next_bytes)) = (
                    total_rows.checked_add(mem_rows),
                    total_bytes.checked_add(mem_bytes),
                ) else {
                    return budget.outcome(None);
                };
                total_rows = next_rows;
                total_bytes = next_bytes;
            }
        }
    }

    let files = version
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files.values());
    let Some((sst_bounds, first_key_range)) = bound_sst_files(
        metadata,
        version.ssts.primary_key_mapper().as_ref(),
        cache_strategy,
        files,
        &parsed,
        pruning_range.as_ref(),
        &mut first_key_hint,
        &mut budget,
    )
    .await
    else {
        return budget.outcome(None);
    };

    let (Some(max_rows), Some(scan_cost_bytes)) = (
        total_rows.checked_add(sst_bounds.max_rows),
        total_bytes.checked_add(sst_bounds.scan_cost_bytes),
    ) else {
        return budget.outcome(None);
    };

    budget.outcome_with(
        Some(RegionScanBounds {
            max_rows,
            scan_cost_bytes,
        }),
        first_key_range,
    )
}

fn expected_columns_match(metadata: &RegionMetadata, expected: &[ExpectedScanColumn]) -> bool {
    expected.iter().all(|col_spec| {
        let Some(col) = metadata.column_by_name(&col_spec.name) else {
            return false;
        };
        if col.column_id != col_spec.binding.column_id
            || col.semantic_type != col_spec.binding.semantic_type
            || col.column_schema.is_nullable() != col_spec.is_nullable
        {
            return false;
        }
        let actual_arrow = col.column_schema.data_type.as_arrow_type();
        actual_arrow == col_spec.data_type
            || (col.semantic_type == SemanticType::Tag
                && actual_arrow == ArrowDataType::Utf8
                && matches!(
                    &col_spec.data_type,
                    ArrowDataType::Dictionary(k, v)
                        if k.as_ref() == &ArrowDataType::UInt32
                            && v.as_ref() == &ArrowDataType::Utf8
                ))
    })
}

struct BudgetTracker {
    deadline: Option<Instant>,
    remaining_units: Option<usize>,
    consumed_units: usize,
    steps_since_clock: usize,
}

impl BudgetTracker {
    fn new(deadline: Option<Instant>, max_work_units: Option<usize>) -> Self {
        Self {
            deadline,
            remaining_units: max_work_units,
            consumed_units: 0,
            steps_since_clock: 0,
        }
    }

    fn check_deadline(&self) -> bool {
        self.deadline.is_none_or(|d| Instant::now() < d)
    }

    fn charge_ranges(&mut self, ranges: usize) -> bool {
        self.consumed_units = self.consumed_units.saturating_add(ranges);
        if let Some(rem) = &mut self.remaining_units {
            let Some(next) = rem.checked_sub(ranges) else {
                return false;
            };
            *rem = next;
        }
        true
    }

    /// Returns whether a later `consume` of `units` can succeed, without charging
    /// or running the clock check.
    fn can_consume(&self, units: usize) -> bool {
        self.remaining_units.is_none_or(|rem| rem >= units)
    }

    fn consume(&mut self, units: usize) -> bool {
        if let Some(rem) = &mut self.remaining_units {
            let Some(next) = rem.checked_sub(units) else {
                return false;
            };
            *rem = next;
        }
        self.consumed_units = self.consumed_units.saturating_add(units);
        self.steps_since_clock = self.steps_since_clock.saturating_add(units);
        if self.steps_since_clock >= 64 {
            self.steps_since_clock = 0;
            if !self.check_deadline() {
                return false;
            }
        }
        true
    }

    fn outcome(&self, bounds: Option<RegionScanBounds>) -> RegionScanBoundsOutcome {
        self.outcome_with(bounds, None)
    }

    fn outcome_with(
        &self,
        bounds: Option<RegionScanBounds>,
        first_key_range: Option<FirstKeyRange>,
    ) -> RegionScanBoundsOutcome {
        let before_deadline = self.check_deadline();
        RegionScanBoundsOutcome {
            bounds: bounds.filter(|_| before_deadline),
            consumed_work_units: self.consumed_units,
            first_key_range: first_key_range.filter(|_| before_deadline),
        }
    }
}

/// Optional first-key range hint folded from the SSTs one bounds pass retains.
///
/// The hint only names key endpoints the SSTs are known to hold, so it may be
/// narrower than the region (memtables and unknown endpoints are not covered) and
/// must never prune a result. The fold keeps the extremes of the encoded leftmost
/// field only, so it neither copies whole composite keys nor retains per-file state.
struct FirstKeyHintPlan {
    /// Full key codec: slices and decodes the leftmost field out of one dense key.
    key_codec: DensePrimaryKeyCodec,
    data_type: ConcreteDataType,
    min: Option<Bytes>,
    max: Option<Bytes>,
    offsets: Vec<usize>,
    /// Set when the budget or deadline can no longer cover the hint.
    stopped: bool,
}

impl FirstKeyHintPlan {
    /// Plans the hint only for a requested dense leftmost primary key that the
    /// scan already binds and that holds common integer or string keys.
    fn new(metadata: &RegionMetadata, request: &RegionScanBoundsRequest) -> Option<Self> {
        let column_id = request.first_key_column_id?;
        if metadata.primary_key_encoding != PrimaryKeyEncoding::Dense {
            return None;
        }
        let column = leftmost_primary_key(metadata)?;
        if column.column_id != column_id
            || !is_hintable_first_key(&column.column_schema.data_type)
            || !request
                .expected_columns
                .iter()
                .any(|spec| spec.binding.column_id == column_id)
        {
            return None;
        }
        let data_type = column.column_schema.data_type.clone();
        Some(Self {
            key_codec: DensePrimaryKeyCodec::new(metadata),
            data_type,
            min: None,
            max: None,
            offsets: Vec::new(),
            stopped: false,
        })
    }

    /// Folds one retained SST's key bounds into the hint.
    ///
    /// The bounds come from the in-memory manifest, so a cold and a resident SST
    /// are treated alike: no footer is decoded and no scanner is opened. The fold
    /// starts only while the budget can still cover its own final visit.
    fn record(&mut self, file: &FileHandle, budget: &BudgetTracker) {
        if self.stopped {
            return;
        }
        if !budget.check_deadline() || !budget.can_consume(1) {
            self.stopped = true;
            return;
        }
        let Some((low, high)) = file.raw_primary_key_range() else {
            return;
        };
        self.observe(&low, true);
        self.observe(&high, false);
    }

    /// Keeps the extreme encoded leftmost field of one composite key endpoint.
    ///
    /// Dense appends primary key fields after the first one, so a longer suffix
    /// never changes the compared prefix and is not validated here. The field is
    /// framed under the current codec from a capped key prefix, which keeps an
    /// overlong field from being walked in full: a field cut by the cap has no
    /// terminating marker, so `encoded_value_at` rejects it instead of returning
    /// a partial value to copy or decode.
    fn observe(&mut self, key: &[u8], is_low: bool) {
        let scanned = &key[..key.len().min(MAX_HINT_ENDPOINT_ENCODED_BYTES)];
        self.offsets.clear();
        let Ok(leftmost) = self
            .key_codec
            .encoded_value_at(scanned, 0, &mut self.offsets)
        else {
            return;
        };
        let kept = if is_low { &mut self.min } else { &mut self.max };
        let wins = match kept.as_ref() {
            Some(current) if is_low => leftmost < &current[..],
            Some(current) => leftmost > &current[..],
            None => true,
        };
        if wins {
            *kept = Some(Bytes::copy_from_slice(leftmost));
        }
    }

    /// Decodes the accumulated extremes into the reported hint.
    ///
    /// [`FirstKeyRange::new`] rejects an unusable end, including a null, another
    /// key type, and a string longer than 256 bytes.
    fn finish(self) -> Option<FirstKeyRange> {
        let min = self.decode_endpoint(self.min.as_deref()?)?;
        let max = self.decode_endpoint(self.max.as_deref()?)?;
        FirstKeyRange::new(min, max)
    }

    /// Decodes one stored leftmost endpoint, which is a complete field encoding.
    fn decode_endpoint(&self, encoded: &[u8]) -> Option<ScalarValue> {
        let value = self.key_codec.decode_leftmost(encoded).ok()??;
        value.try_to_scalar_value(&self.data_type).ok()
    }
}

/// Logical bytes of the longest accepted [`FirstKeyRange`] string end.
const MAX_HINT_STRING_BYTES: usize = 256;

/// Encoded width of the widest hintable endpoint: a dense string of
/// [`MAX_HINT_STRING_BYTES`] with its two header bytes and one 9-byte group per
/// 8 payload bytes. Longer keys are screened only up to this prefix.
const MAX_HINT_ENDPOINT_ENCODED_BYTES: usize = 2 + MAX_HINT_STRING_BYTES.div_ceil(8) * 9;

/// Only common integer and string keys get a hint; other key types stay unknown.
fn is_hintable_first_key(data_type: &ConcreteDataType) -> bool {
    matches!(
        data_type,
        ConcreteDataType::Int8(_)
            | ConcreteDataType::Int16(_)
            | ConcreteDataType::Int32(_)
            | ConcreteDataType::Int64(_)
            | ConcreteDataType::UInt8(_)
            | ConcreteDataType::UInt16(_)
            | ConcreteDataType::UInt32(_)
            | ConcreteDataType::UInt64(_)
            | ConcreteDataType::String(_)
    )
}

fn file_time_bounds_in_unit(file: &FileHandle, unit: TimeUnit) -> Option<(i64, i64)> {
    let (start, end) = file.time_range();
    if start > end || start.unit() != end.unit() || start.unit().factor() < unit.factor() {
        return None;
    }
    let min_ts = start.convert_to(unit)?.value();
    let max_ts = end.convert_to(unit)?.value();
    (min_ts <= max_ts).then_some((min_ts, max_ts))
}

struct ReconciledFooter {
    /// Per-row-group exact `(min, max)` in `target_unit` (`None` when 0 rows or non-exact stats).
    row_group_time_bounds: Vec<Option<(i64, i64)>>,
    /// Physical leaf index of `__primary_key`, if present.
    pk_leaf_idx: Option<usize>,
}

/// Validates that `sst` does not contradict `file`'s manifest row count, time column,
/// `file.time_range()`, or `file.raw_primary_key_range()`.
fn reconcile_resident_footer(
    file: &FileHandle,
    f_min: i64,
    f_max: i64,
    sst: &CachedSstMeta,
    current_metadata: &RegionMetadata,
    target_unit: TimeUnit,
) -> Option<ReconciledFooter> {
    if file.num_rows() == 0 || file.size() == 0 {
        return None;
    }
    let manifest_rows = u64::try_from(file.num_rows()).ok()?;
    let parquet_meta = sst.parquet_metadata();
    if u64::try_from(parquet_meta.file_metadata().num_rows()).ok() != Some(manifest_rows) {
        return None;
    }
    let sum_rg_rows = parquet_meta.row_groups().iter().try_fold(0u64, |acc, rg| {
        acc.checked_add(u64::try_from(rg.num_rows()).ok()?)
    })?;
    if sum_rg_rows != manifest_rows {
        return None;
    }

    let sst_region = sst.region_metadata();
    let sst_time_col = sst_region.time_index_column();
    if sst_time_col.column_id != current_metadata.time_index_column().column_id {
        return None;
    }
    let (time_leaf_idx, sst_unit) = time_index_leaf_and_unit(&parquet_meta, sst_time_col)?;
    if sst_unit.factor() < target_unit.factor() {
        return None;
    }

    let mut rg_bounds = Vec::with_capacity(parquet_meta.row_groups().len());
    for rg in parquet_meta.row_groups() {
        if rg.num_rows() == 0 {
            rg_bounds.push(None);
            continue;
        }
        match rg.column(time_leaf_idx).statistics() {
            Some(ParquetStatistics::Int64(stats)) => {
                if stats.null_count_opt().is_some_and(|n| n != 0) {
                    return None;
                }
                if let (Some(&low), Some(&high)) = (stats.min_opt(), stats.max_opt())
                    && stats.min_is_exact()
                    && stats.max_is_exact()
                {
                    if low > high {
                        return None;
                    }
                    let rg_min = Timestamp::new(low, sst_unit)
                        .convert_to(target_unit)?
                        .value();
                    let rg_max = Timestamp::new(high, sst_unit)
                        .convert_to(target_unit)?
                        .value();
                    if rg_min < f_min || rg_max > f_max {
                        return None;
                    }
                    if stats.null_count_opt() == Some(0) {
                        rg_bounds.push(Some((rg_min, rg_max)));
                    } else {
                        rg_bounds.push(None);
                    }
                } else {
                    rg_bounds.push(None);
                }
            }
            None => rg_bounds.push(None),
            Some(_) => return None,
        }
    }

    let pk_leaf_idx = primary_key_leaf_index(parquet_meta.file_metadata().schema_descr());
    if let (Some((raw_min, raw_max)), Some(pk_idx)) = (file.raw_primary_key_range(), pk_leaf_idx) {
        if raw_min > raw_max {
            return None;
        }
        for rg in parquet_meta.row_groups() {
            if rg.num_rows() == 0 {
                continue;
            }
            match rg.column(pk_idx).statistics() {
                Some(ParquetStatistics::ByteArray(stats)) => {
                    if let (Some(low), Some(high)) = (stats.min_bytes_opt(), stats.max_bytes_opt())
                        && stats.min_is_exact()
                        && stats.max_is_exact()
                        && (low > high || low < raw_min.as_ref() || high > raw_max.as_ref())
                    {
                        return None;
                    }
                }
                None => {}
                Some(_) => return None,
            }
        }
    }

    Some(ReconciledFooter {
        row_group_time_bounds: rg_bounds,
        pk_leaf_idx,
    })
}

enum NullPruningPlan {
    /// Schema evolution default proves 0 rows in this SST satisfy `IS [NOT] NULL`.
    ZeroRows,
    /// Physical Parquet leaf indices to check for all-null (`IS NOT NULL`) or zero-null (`IS NULL`).
    CheckLeaves {
        not_null_leaves: Vec<usize>,
        null_leaves: Vec<usize>,
    },
}

fn plan_null_pruning(
    sst: &CachedSstMeta,
    current_metadata: &RegionMetadata,
    required_not_null_col_ids: &BTreeSet<ColumnId>,
    required_null_col_ids: &BTreeSet<ColumnId>,
) -> NullPruningPlan {
    if required_not_null_col_ids.is_empty() && required_null_col_ids.is_empty() {
        return NullPruningPlan::CheckLeaves {
            not_null_leaves: Vec::new(),
            null_leaves: Vec::new(),
        };
    }

    let parquet_meta = sst.parquet_metadata();
    let schema_descr = parquet_meta.file_metadata().schema_descr();
    let num_root_cols = schema_descr.root_schema().get_fields().len();
    let sst_region = sst.region_metadata();
    let Ok(is_legacy) = FlatReadFormat::is_legacy_format(&sst_region, num_root_cols, "") else {
        return NullPruningPlan::CheckLeaves {
            not_null_leaves: Vec::new(),
            null_leaves: Vec::new(),
        };
    };
    let flat_indices = (!is_legacy).then(|| sst_column_id_indices(&sst_region));

    let resolve_leaf = |col_id: ColumnId, expect_not_null: bool| -> Result<Option<usize>, ()> {
        let Some(current_col) = current_metadata.column_by_id(col_id) else {
            return Ok(None);
        };
        let Some(sst_col) = sst_region.column_by_id(col_id) else {
            if let Ok(Some(default_val)) = current_col.column_schema.create_default() {
                if expect_not_null && default_val.is_null() {
                    return Err(());
                }
                if !expect_not_null && !default_val.is_null() {
                    return Err(());
                }
            }
            return Ok(None);
        };
        if sst_col.column_schema.data_type != current_col.column_schema.data_type {
            return Ok(None);
        }
        let root_idx = if is_legacy {
            match sst_col.semantic_type {
                SemanticType::Tag => return Ok(None),
                SemanticType::Field => {
                    let Some(pos) = sst_region
                        .field_columns()
                        .position(|c| c.column_id == col_id)
                    else {
                        return Ok(None);
                    };
                    pos
                }
                SemanticType::Timestamp => sst_region.field_columns().count(),
            }
        } else {
            if sst_region.primary_key_encoding == PrimaryKeyEncoding::Sparse
                && sst_col.semantic_type == SemanticType::Tag
            {
                return Ok(None);
            }
            let Some(&idx) = flat_indices.as_ref().and_then(|m| m.get(&col_id)) else {
                return Ok(None);
            };
            idx
        };
        if schema_descr
            .root_schema()
            .get_fields()
            .get(root_idx)
            .is_none_or(|f| f.name() != sst_col.column_schema.name)
        {
            return Ok(None);
        }
        Ok(scalar_leaf_index(schema_descr, root_idx))
    };

    let mut not_null_leaves = Vec::new();
    for &col_id in required_not_null_col_ids {
        match resolve_leaf(col_id, true) {
            Ok(Some(leaf)) => not_null_leaves.push(leaf),
            Ok(None) => {}
            Err(()) => return NullPruningPlan::ZeroRows,
        }
    }
    let mut null_leaves = Vec::new();
    for &col_id in required_null_col_ids {
        match resolve_leaf(col_id, false) {
            Ok(Some(leaf)) => null_leaves.push(leaf),
            Ok(None) => {}
            Err(()) => return NullPruningPlan::ZeroRows,
        }
    }

    NullPruningPlan::CheckLeaves {
        not_null_leaves,
        null_leaves,
    }
}

fn row_group_disjoint_by_null_counts(
    rg: &RowGroupMetaData,
    rg_rows: u64,
    not_null_leaves: &[usize],
    null_leaves: &[usize],
) -> bool {
    let all_null_for_not_null = not_null_leaves.iter().any(|&leaf_idx| {
        rg.column(leaf_idx)
            .statistics()
            .and_then(|s| s.null_count_opt())
            .is_some_and(|n| n == rg_rows)
    });
    if all_null_for_not_null {
        return true;
    }
    null_leaves.iter().any(|&leaf_idx| {
        rg.column(leaf_idx)
            .statistics()
            .and_then(|s| s.null_count_opt())
            .is_some_and(|n| n == 0)
    })
}

fn classify_row_group_key(
    rg: &RowGroupMetaData,
    pk_leaf_idx: Option<usize>,
    sst_region: &RegionMetadataRef,
    current_metadata: &RegionMetadata,
    mapper: &PrimaryKeyRangeMapper,
    parsed: &AggrFilters,
) -> Option<KeyBoundMatch> {
    if sst_region.primary_key_encoding != current_metadata.primary_key_encoding {
        return Some(KeyBoundMatch::PartialOrUnknown);
    }
    let (Some(sst_pk0), Some(cur_pk0), Some(pk_idx)) = (
        leftmost_primary_key(sst_region),
        leftmost_primary_key(current_metadata),
        pk_leaf_idx,
    ) else {
        return Some(KeyBoundMatch::PartialOrUnknown);
    };
    if sst_pk0.column_id != cur_pk0.column_id
        || sst_pk0.column_schema.data_type != cur_pk0.column_schema.data_type
    {
        return Some(KeyBoundMatch::PartialOrUnknown);
    }
    let Some(ParquetStatistics::ByteArray(stats)) = rg.column(pk_idx).statistics() else {
        return Some(KeyBoundMatch::PartialOrUnknown);
    };
    if !stats.min_is_exact() || !stats.max_is_exact() {
        return Some(KeyBoundMatch::PartialOrUnknown);
    }
    let (Some(min_b), Some(max_b)) = (stats.min_bytes_opt(), stats.max_bytes_opt()) else {
        return Some(KeyBoundMatch::PartialOrUnknown);
    };
    let (mapped_min, mapped_max) =
        match mapper.map((Bytes::copy_from_slice(min_b), Bytes::copy_from_slice(max_b))) {
            Ok(Some(bounds)) => bounds,
            Ok(None) => return Some(KeyBoundMatch::PartialOrUnknown),
            Err(_) => return None,
        };
    Some(parsed.classify_mapped_key_bounds(&mapped_min, &mapped_max))
}

#[allow(clippy::too_many_arguments)]
async fn bound_sst_files<'a>(
    current_metadata: &RegionMetadata,
    primary_key_mapper: &PrimaryKeyRangeMapper,
    cache_strategy: &CacheStrategy,
    files: impl Iterator<Item = &'a FileHandle>,
    parsed: &AggrFilters,
    pruning_range: Option<&TimestampRange>,
    first_key_hint: &mut Option<FirstKeyHintPlan>,
    budget: &mut BudgetTracker,
) -> Option<(RegionScanBounds, Option<FirstKeyRange>)> {
    let mut total_rows: u64 = 0;
    let mut total_bytes: u64 = 0;

    for file in files {
        if !budget.consume(1) {
            return None;
        }
        let (f_start, f_end) = file.time_range();
        if f_start > f_end {
            return None;
        }
        let Some(pruning_range) = pruning_range else {
            continue;
        };
        if !TimestampRange::new_inclusive(Some(f_start), Some(f_end)).intersects(pruning_range) {
            continue;
        }
        if !file.meta_ref().format.is_parquet() {
            return None;
        }
        let (f_min, f_max) = file_time_bounds_in_unit(file, parsed.time_unit())?;
        if !parsed.time_window().intersects_inclusive(f_min, f_max) {
            continue;
        }

        let resident = cache_strategy
            .get_sst_meta_data_from_mem_cache(file.file_id(), PageIndexPolicy::Skip)
            .await;

        let Some(sst) = resident else {
            // Cold cache: manifest primary-key Disjoint exclusion runs only under Dense encoding,
            // matching ordinary scan manifest pruning (`ScanInput::can_manifest_prune_file`).
            if current_metadata.primary_key_encoding == PrimaryKeyEncoding::Dense
                && parsed.has_key_filters()
            {
                if parsed.is_contradictory() {
                    continue;
                }
                if let Some(raw_bounds) = file.raw_primary_key_range() {
                    match primary_key_mapper.map(raw_bounds) {
                        Ok(Some((min, max))) => {
                            if parsed.classify_mapped_key_bounds(&min, &max)
                                == KeyBoundMatch::Disjoint
                            {
                                continue;
                            }
                        }
                        Ok(None) => {}
                        Err(_) => return None,
                    }
                }
            }

            // Policy 1: retained legacy SST (`num_rows == 0`) or zero-byte SST aborts with `None`.
            if file.num_rows() == 0 || file.size() == 0 {
                return None;
            }
            if parsed.is_contradictory() {
                continue;
            }

            let file_rows = u64::try_from(file.num_rows()).ok()?;
            total_rows = total_rows.checked_add(file_rows)?;
            total_bytes = total_bytes.checked_add(file.size())?;
            if let Some(plan) = first_key_hint.as_mut() {
                plan.record(file, budget);
            }
            continue;
        };

        let parquet_meta = sst.parquet_metadata();
        if !budget.consume(parquet_meta.row_groups().len()) {
            return None;
        }
        let reconciled = reconcile_resident_footer(
            file,
            f_min,
            f_max,
            &sst,
            current_metadata,
            parsed.time_unit(),
        )?;

        if parsed.is_contradictory() {
            continue;
        }

        if parsed.has_key_filters()
            && let Some(raw_bounds) = file.raw_primary_key_range()
        {
            match primary_key_mapper.map(raw_bounds) {
                Ok(Some((min, max))) => {
                    if parsed.classify_mapped_key_bounds(&min, &max) == KeyBoundMatch::Disjoint {
                        continue;
                    }
                }
                Ok(None) => {}
                Err(_) => return None,
            }
        }

        let (not_null_leaves, null_leaves) = match plan_null_pruning(
            &sst,
            current_metadata,
            parsed.required_not_null_col_ids(),
            parsed.required_null_col_ids(),
        ) {
            NullPruningPlan::ZeroRows => continue,
            NullPruningPlan::CheckLeaves {
                not_null_leaves,
                null_leaves,
            } => (not_null_leaves, null_leaves),
        };

        let mut file_surviving_rows: u64 = 0;
        let mut file_surviving_rg_bytes: u64 = 0;
        let mut pruned_any_non_empty_rg = false;
        let mut all_surviving_rg_compressed_positive = true;

        for (rg, maybe_time_bounds) in parquet_meta
            .row_groups()
            .iter()
            .zip(reconciled.row_group_time_bounds.iter())
        {
            let rg_rows = u64::try_from(rg.num_rows()).ok()?;
            if rg_rows == 0 {
                continue;
            }
            if let Some((rg_min, rg_max)) = maybe_time_bounds
                && !parsed.time_window().intersects_inclusive(*rg_min, *rg_max)
            {
                pruned_any_non_empty_rg = true;
                continue;
            }
            if parsed.has_key_filters() {
                let key_match = classify_row_group_key(
                    rg,
                    reconciled.pk_leaf_idx,
                    &sst.region_metadata(),
                    current_metadata,
                    primary_key_mapper,
                    parsed,
                )?;
                if key_match == KeyBoundMatch::Disjoint {
                    pruned_any_non_empty_rg = true;
                    continue;
                }
            }
            if row_group_disjoint_by_null_counts(rg, rg_rows, &not_null_leaves, &null_leaves) {
                pruned_any_non_empty_rg = true;
                continue;
            }

            file_surviving_rows = file_surviving_rows.checked_add(rg_rows)?;
            let compressed = rg.compressed_size();
            if compressed <= 0 {
                all_surviving_rg_compressed_positive = false;
            } else if all_surviving_rg_compressed_positive {
                let rg_bytes = u64::try_from(compressed).ok()?;
                file_surviving_rg_bytes = file_surviving_rg_bytes.checked_add(rg_bytes)?;
            }
        }

        if file_surviving_rows > 0 {
            let file_bytes = if pruned_any_non_empty_rg && all_surviving_rg_compressed_positive {
                file_surviving_rg_bytes.min(file.size())
            } else {
                file.size()
            };
            total_rows = total_rows.checked_add(file_surviving_rows)?;
            total_bytes = total_bytes.checked_add(file_bytes)?;
            if let Some(plan) = first_key_hint.as_mut() {
                plan.record(file, budget);
            }
        }
    }

    // Folding the retained endpoints is one metadata visit of its own, so a budget
    // that only covers the sources keeps the bound and drops the hint.
    let first_key_range = first_key_hint
        .take()
        .filter(|plan| plan.min.is_some() && budget.consume(1))
        .and_then(FirstKeyHintPlan::finish);

    Some((
        RegionScanBounds {
            max_rows: total_rows,
            scan_cost_bytes: total_bytes,
        },
        first_key_range,
    ))
}
