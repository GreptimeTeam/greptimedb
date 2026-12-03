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

//! Memory-resident scan cardinality estimator for append-mode Parquet SSTs.
//!
//! Reads only the pinned [`Version`] / [`ScanInput`] manifest view and already-decoded
//! Parquet footers in [`CacheStrategy::get_sst_meta_data_from_mem_cache`] with
//! [`PageIndexPolicy::Skip`], performing zero compact-footer decodes and zero
//! disk or object-store I/O.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use api::v1::SemanticType;
use bytes::Bytes;
use common_time::Timestamp;
use common_time::range::TimestampRange;
use common_time::timestamp::TimeUnit;
use datafusion_common::ScalarValue;
use datafusion_expr::{Expr, Operator};
use datatypes::arrow::datatypes::DataType as ArrowDataType;
use datatypes::data_type::DataType;
use datatypes::value::Value;
use mito_codec::row_converter::{
    DensePrimaryKeyCodec, PrimaryKeyCodec, PrimaryKeyCodecExt, SortField,
};
use parquet::file::metadata::{PageIndexPolicy, RowGroupMetaData};
use parquet::file::statistics::Statistics as ParquetStatistics;
use partition::expr::PartitionExpr;
use store_api::codec::PrimaryKeyEncoding;
use store_api::metadata::{ColumnMetadata, RegionMetadata, RegionMetadataRef};
use store_api::region_engine::{ExpectedScanColumn, RegionScanEstimateRequest};
use store_api::storage::{ColumnId, ScanRequest};

use crate::cache::{CacheStrategy, CachedSstMeta};
use crate::read::scan_region::aggr::{eq_literal, leftmost_primary_key, split_and};
use crate::read::scan_region::{ScanInput, request_preserves_rows};
use crate::region::version::Version;
use crate::sst::FormatType;
use crate::sst::file::FileHandle;
use crate::sst::parquet::flat_format::{FlatReadFormat, sst_column_ids};
use crate::sst::parquet::metadata::{primary_key_leaf_index, time_index_leaf_and_unit};
use crate::sst::primary_key::PrimaryKeyRangeMapper;

/// Fixed-point fractional scale (`10^18 < 2^60`) so `rem * SCALE` never overflows `u128`
/// for any `rem < 2^64`.
const FRAC_SCALE: u128 = 1_000_000_000_000_000_000;

/// Estimates expected output rows for a prepared [`ScanInput`] when no exact proof applies.
pub(crate) async fn estimate_scan_input(
    input: &ScanInput,
    request: &ScanRequest,
    has_time_intersecting_memtable: bool,
) -> Option<usize> {
    if !input.append_mode
        || has_time_intersecting_memtable
        || !input.memtables.is_empty()
        || !input.allows_exact_row_count()
        || !request_preserves_rows(request)
    {
        return None;
    }

    let metadata = input.region_metadata();
    let parsed = ParsedFilters::parse(metadata, &request.filters)?;
    let mut budget = BudgetTracker::unbounded();
    let rows = estimate_files(
        metadata,
        input.primary_key_mapper(),
        input.region_partition_expr.as_ref(),
        &input.cache_strategy,
        input.files.iter(),
        &parsed,
        &mut budget,
    )
    .await?;
    usize::try_from(rows).ok()
}

/// Estimates expected output rows directly against a pinned [`Version`] without opening a scanner.
pub(crate) async fn estimate_version_scan(
    version: &Version,
    cache_strategy: &CacheStrategy,
    request: &RegionScanEstimateRequest,
) -> Option<u64> {
    let mut budget = BudgetTracker::new(
        request.deadline,
        request.max_work_units,
        request.consumed_work_units.clone(),
    );
    if !budget.check_deadline() {
        return None;
    }
    if version.has_pending_tails()
        || !version.options.append_mode
        || version.options.sst_format == Some(FormatType::Narthex)
    {
        return None;
    }

    let metadata = &version.metadata;
    if !expected_columns_match(metadata, &request.expected_columns) {
        return None;
    }

    let region_partition_expr = match metadata.partition_expr.as_deref() {
        Some(expr_json) if !expr_json.is_empty() => {
            Some(PartitionExpr::from_json_str(expr_json).ok()??)
        }
        _ => None,
    };

    let parsed = ParsedFilters::parse(metadata, &request.filters)?;
    if let Some(pruning_range) = parsed.pruning_time_range() {
        for memtable in version.memtables.list_memtables() {
            if !budget.check_deadline() {
                return None;
            }
            let Some((start, end)) = memtable.stats().time_range() else {
                continue;
            };
            if TimestampRange::new_inclusive(Some(start), Some(end)).intersects(&pruning_range) {
                return None;
            }
        }
    }

    let files = version
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files.values());
    let mut rows = estimate_files(
        metadata,
        version.ssts.primary_key_mapper().as_ref(),
        region_partition_expr.as_ref(),
        cache_strategy,
        files,
        &parsed,
        &mut budget,
    )
    .await?;

    if let Some(limit) = request.limit {
        let cap = u64::try_from(limit).unwrap_or(u64::MAX);
        rows = rows.min(cap);
    }
    budget.check_deadline().then_some(rows)
}

fn expected_columns_match(metadata: &RegionMetadata, expected: &[ExpectedScanColumn]) -> bool {
    expected.iter().all(|col_spec| {
        let Some(col) = metadata.column_by_name(&col_spec.name) else {
            return false;
        };
        if col.column_id != col_spec.binding.column_id
            || col.semantic_type != col_spec.binding.semantic_type
            || col_spec.is_nullable != col.column_schema.is_nullable()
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

/// Inclusive discrete tick interval `[low, high]` in the time-index column's [`TimeUnit`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DiscreteTimeWindow {
    low: i128,
    high: i128,
}

impl Default for DiscreteTimeWindow {
    fn default() -> Self {
        Self {
            low: i128::from(i64::MIN),
            high: i128::from(i64::MAX),
        }
    }
}

impl DiscreteTimeWindow {
    fn is_empty(&self) -> bool {
        self.low > self.high
    }

    fn intersects_inclusive(&self, start: i64, end: i64) -> bool {
        !self.is_empty()
            && start <= end
            && i128::from(start) <= self.high
            && i128::from(end) >= self.low
    }

    /// Returns `(hit_ticks, total_ticks)` for an inclusive bound `[start, end]` (`start <= end`).
    fn overlap_ticks(&self, start: i64, end: i64) -> Option<(u128, u128)> {
        if start > end {
            return None;
        }
        let s = i128::from(start);
        let e = i128::from(end);
        let total = u128::try_from(e - s + 1).ok()?;
        let h_low = s.max(self.low);
        let h_high = e.min(self.high);
        let hit = if h_low <= h_high {
            u128::try_from(h_high - h_low + 1).ok()?
        } else {
            0
        };
        Some((hit, total))
    }

    fn apply_conjunct(
        &mut self,
        expr: &Expr,
        col_name: &str,
        col_arrow_type: &ArrowDataType,
    ) -> bool {
        let Expr::BinaryExpr(binary) = expr else {
            return false;
        };
        let (op, value) = match (binary.left.as_ref(), binary.right.as_ref()) {
            (Expr::Column(col), Expr::Literal(val, _)) if col.name == col_name => (binary.op, val),
            (Expr::Literal(val, _), Expr::Column(col)) if col.name == col_name => {
                let Some(flipped) = flip_comparison_op(binary.op) else {
                    return false;
                };
                (flipped, val)
            }
            _ => return false,
        };
        if !matches!(
            op,
            Operator::Eq | Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq
        ) {
            return false;
        }
        if value.is_null() || &value.data_type() != col_arrow_type {
            return false;
        }
        let Some(tick) = extract_timestamp_tick(value) else {
            return false;
        };
        let v = i128::from(tick);
        match op {
            Operator::Eq => {
                self.low = self.low.max(v);
                self.high = self.high.min(v);
            }
            Operator::GtEq => {
                self.low = self.low.max(v);
            }
            Operator::Gt => {
                self.low = self.low.max(v + 1);
            }
            Operator::LtEq => {
                self.high = self.high.min(v);
            }
            Operator::Lt => {
                self.high = self.high.min(v - 1);
            }
            _ => unreachable!(),
        }
        true
    }
}

fn flip_comparison_op(op: Operator) -> Option<Operator> {
    match op {
        Operator::Eq => Some(Operator::Eq),
        Operator::Lt => Some(Operator::Gt),
        Operator::LtEq => Some(Operator::GtEq),
        Operator::Gt => Some(Operator::Lt),
        Operator::GtEq => Some(Operator::LtEq),
        _ => None,
    }
}

fn extract_timestamp_tick(scalar: &ScalarValue) -> Option<i64> {
    match scalar {
        ScalarValue::TimestampSecond(Some(v), _)
        | ScalarValue::TimestampMillisecond(Some(v), _)
        | ScalarValue::TimestampMicrosecond(Some(v), _)
        | ScalarValue::TimestampNanosecond(Some(v), _) => Some(*v),
        _ => None,
    }
}

/// Equality predicate on the dense leftmost primary key column.
struct LeadingTagEq {
    codec: DensePrimaryKeyCodec,
    encoded_target: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KeyClassification {
    Disjoint,
    AllMatch,
    MixedOrUnknown,
}

impl LeadingTagEq {
    fn classify_mapped_bounds(&self, min: &[u8], max: &[u8]) -> Option<KeyClassification> {
        let low = self.codec.decode_leftmost(min).ok()??;
        let high = self.codec.decode_leftmost(max).ok()??;
        let enc_low = self.codec.encode([low.as_value_ref()].into_iter()).ok()?;
        let enc_high = self.codec.encode([high.as_value_ref()].into_iter()).ok()?;
        if enc_low > enc_high {
            return None;
        }
        if self.encoded_target.as_slice() < enc_low.as_slice()
            || self.encoded_target.as_slice() > enc_high.as_slice()
        {
            Some(KeyClassification::Disjoint)
        } else if enc_low == self.encoded_target && enc_high == self.encoded_target {
            Some(KeyClassification::AllMatch)
        } else {
            Some(KeyClassification::MixedOrUnknown)
        }
    }
}

/// Validated static predicate set for the memory-resident estimator.
struct ParsedFilters {
    time_unit: TimeUnit,
    window: DiscreteTimeWindow,
    required_not_null_col_ids: BTreeSet<ColumnId>,
    leading_tag_eq: Option<LeadingTagEq>,
    contradictory_non_time: bool,
}

impl ParsedFilters {
    fn parse(metadata: &RegionMetadata, filters: &[Expr]) -> Option<Self> {
        let time_col = metadata.time_index_column();
        let time_unit = time_col.column_schema.data_type.as_timestamp()?.unit();
        let time_arrow_type = time_col.column_schema.data_type.as_arrow_type();

        let mut conjuncts = Vec::new();
        for expr in filters {
            split_and(expr, &mut conjuncts);
        }

        let mut window = DiscreteTimeWindow::default();
        let mut required_not_null_col_ids = BTreeSet::new();
        let mut leading_tag_eq: Option<LeadingTagEq> = None;
        let mut contradictory_non_time = false;

        for expr in conjuncts {
            if window.apply_conjunct(expr, &time_col.column_schema.name, &time_arrow_type) {
                continue;
            }
            if let Expr::IsNotNull(inner) = expr {
                let Expr::Column(col) = inner.as_ref() else {
                    return None;
                };
                let col_meta = metadata.column_by_name(&col.name)?;
                if col_meta.column_schema.is_nullable()
                    || col_meta.column_schema.data_type.is_json2()
                {
                    required_not_null_col_ids.insert(col_meta.column_id);
                }
                continue;
            }
            if let Some((pk0, value)) = parse_leading_tag_eq(metadata, expr) {
                let codec = DensePrimaryKeyCodec::with_fields(vec![(
                    pk0.column_id,
                    SortField::new(pk0.column_schema.data_type.clone()),
                )]);
                let encoded = codec.encode([value.as_value_ref()].into_iter()).ok()?;
                if let Some(existing) = &leading_tag_eq {
                    if existing.encoded_target != encoded {
                        contradictory_non_time = true;
                    }
                } else {
                    leading_tag_eq = Some(LeadingTagEq {
                        codec,
                        encoded_target: encoded,
                    });
                }
                continue;
            }
            // Any unrecognized conjunct (e.g. `status > 500`, `OR`, `NOT`) aborts estimation.
            return None;
        }

        Some(Self {
            time_unit,
            window,
            required_not_null_col_ids,
            leading_tag_eq,
            contradictory_non_time,
        })
    }

    /// Half-open `TimestampRange` over-approximating `self.window` for cross-unit pre-pruning,
    /// or `None` when `self.window` is empty.
    fn pruning_time_range(&self) -> Option<TimestampRange> {
        if self.window.is_empty() {
            return None;
        }
        let start = (self.window.low > i128::from(i64::MIN))
            .then(|| Timestamp::new(self.window.low as i64, self.time_unit));
        let end = (self.window.high < i128::from(i64::MAX))
            .then(|| Timestamp::new(self.window.high as i64, self.time_unit));
        Some(TimestampRange::new_inclusive(start, end))
    }
}

fn parse_leading_tag_eq<'a>(
    metadata: &'a RegionMetadata,
    expr: &Expr,
) -> Option<(&'a ColumnMetadata, Value)> {
    let pk0 = leftmost_primary_key(metadata)?;
    let col_arrow_type = pk0.column_schema.data_type.as_arrow_type();
    if let Some(scalar) = eq_literal(expr, &pk0.column_schema.name, &col_arrow_type) {
        let value = Value::try_from(scalar.clone()).ok()?;
        return Some((pk0, value));
    }
    if col_arrow_type != ArrowDataType::Utf8 {
        return None;
    }
    let Expr::BinaryExpr(binary) = expr else {
        return None;
    };
    if binary.op != Operator::Eq {
        return None;
    }
    let (col_expr, lit_expr) = match (binary.left.as_ref(), binary.right.as_ref()) {
        (_, Expr::Literal(_, _)) => (binary.left.as_ref(), binary.right.as_ref()),
        (Expr::Literal(_, _), _) => (binary.right.as_ref(), binary.left.as_ref()),
        _ => return None,
    };
    let matches_col = match col_expr {
        Expr::Column(col) => col.name == pk0.column_schema.name,
        Expr::Cast(cast) => {
            cast.field.data_type() == &ArrowDataType::Utf8
                && matches!(cast.expr.as_ref(), Expr::Column(col) if col.name == pk0.column_schema.name)
        }
        _ => false,
    };
    if !matches_col {
        return None;
    }
    let Expr::Literal(scalar, _) = lit_expr else {
        return None;
    };
    let s = match scalar {
        ScalarValue::Utf8(Some(s)) => s.as_str(),
        ScalarValue::Dictionary(key_type, inner) if key_type.as_ref() == &ArrowDataType::UInt32 => {
            match inner.as_ref() {
                ScalarValue::Utf8(Some(s)) => s.as_str(),
                _ => return None,
            }
        }
        _ => return None,
    };
    Some((pk0, Value::from(s)))
}

struct BudgetTracker {
    deadline: Option<Instant>,
    remaining_units: Option<usize>,
    consumed_units: Option<Arc<AtomicUsize>>,
}

impl BudgetTracker {
    fn unbounded() -> Self {
        Self {
            deadline: None,
            remaining_units: None,
            consumed_units: None,
        }
    }

    fn new(
        deadline: Option<Instant>,
        max_work_units: Option<usize>,
        consumed_units: Option<Arc<AtomicUsize>>,
    ) -> Self {
        Self {
            deadline,
            remaining_units: max_work_units,
            consumed_units,
        }
    }

    fn check_deadline(&self) -> bool {
        self.deadline.is_none_or(|d| Instant::now() < d)
    }

    fn consume(&mut self, units: usize) -> bool {
        if !self.check_deadline() {
            return false;
        }
        if let Some(rem) = &mut self.remaining_units {
            let Some(next) = rem.checked_sub(units) else {
                return false;
            };
            *rem = next;
        }
        if let Some(counter) = &self.consumed_units {
            counter.fetch_add(units, Ordering::Relaxed);
        }
        true
    }
}

#[derive(Default)]
struct ScaledRowAccumulator {
    whole_rows: u128,
    scaled_rem: u128,
    eligible_rows: u128,
}

impl ScaledRowAccumulator {
    fn add_eligible_file(&mut self, rows: u64) -> Option<()> {
        self.eligible_rows = self.eligible_rows.checked_add(u128::from(rows))?;
        Some(())
    }

    fn add_unit(&mut self, rows: u64, hit_ticks: u128, total_ticks: u128) -> Option<()> {
        if rows == 0 || hit_ticks == 0 {
            return Some(());
        }
        if hit_ticks >= total_ticks {
            self.whole_rows = self.whole_rows.checked_add(u128::from(rows))?;
            return Some(());
        }
        let prod = u128::from(rows).checked_mul(hit_ticks)?;
        let q = prod / total_ticks;
        let rem = prod % total_ticks;
        let frac = rem.checked_mul(FRAC_SCALE)?.checked_add(total_ticks / 2)? / total_ticks;
        self.whole_rows = self.whole_rows.checked_add(q)?;
        self.scaled_rem = self.scaled_rem.checked_add(frac)?;
        Some(())
    }

    fn merge(&mut self, other: &Self) -> Option<()> {
        self.whole_rows = self.whole_rows.checked_add(other.whole_rows)?;
        self.scaled_rem = self.scaled_rem.checked_add(other.scaled_rem)?;
        Some(())
    }

    fn finish_u64(&self) -> Option<u64> {
        let rounded_frac = self.scaled_rem.checked_add(FRAC_SCALE / 2)? / FRAC_SCALE;
        let total = self
            .whole_rows
            .checked_add(rounded_frac)?
            .min(self.eligible_rows);
        let rows = u64::try_from(total).ok()?;
        i64::try_from(rows).ok()?;
        Some(rows)
    }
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

/// Reconciled resident footer state for one SST.
struct ReconciledFooter {
    /// Exact `(min, max)` in `target_unit` for each row group (`None` for 0-row groups),
    /// present only when every non-empty row group has exact time bounds.
    row_group_time_bounds: Option<Vec<Option<(i64, i64)>>>,
    /// Physical leaf index of `__primary_key`, if present.
    pk_leaf_idx: Option<usize>,
}

/// Checks that `sst` does not contradict `file`'s manifest row count, time column, or bounds.
/// Returns `None` on contradiction; returns `Some` with `row_group_time_bounds = None` when
/// row-group time statistics are merely absent/incomplete.
fn reconcile_resident_footer(
    file: &FileHandle,
    (f_min, f_max): (i64, i64),
    sst: &CachedSstMeta,
    current_metadata: &RegionMetadata,
    target_unit: TimeUnit,
    check_pk_bounds: bool,
    budget: &mut BudgetTracker,
) -> Option<ReconciledFooter> {
    let manifest_rows = file.num_rows();
    let parquet_meta = sst.parquet_metadata();
    if usize::try_from(parquet_meta.file_metadata().num_rows()).ok() != Some(manifest_rows) {
        return None;
    }
    let row_groups = parquet_meta.row_groups();
    // Reserve the metadata units before iterating or allocating row-group bounds.
    if !budget.consume(row_groups.len()) {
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

    let pk_leaf_idx = primary_key_leaf_index(parquet_meta.file_metadata().schema_descr());
    let pk_bounds = if check_pk_bounds {
        file.raw_primary_key_range().zip(pk_leaf_idx)
    } else {
        None
    };
    let mut checked_rows = 0usize;
    let mut all_exact_time = true;
    let mut rg_bounds = Vec::with_capacity(row_groups.len());
    for rg in row_groups {
        if !budget.check_deadline() {
            return None;
        }
        checked_rows = checked_rows.checked_add(usize::try_from(rg.num_rows()).ok()?)?;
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
                        all_exact_time = false;
                        rg_bounds.push(None);
                    }
                } else {
                    all_exact_time = false;
                    rg_bounds.push(None);
                }
            }
            None => {
                all_exact_time = false;
                rg_bounds.push(None);
            }
            Some(_) => return None,
        }
        if let Some(((raw_min, raw_max), pk_idx)) = &pk_bounds {
            match rg.column(*pk_idx).statistics() {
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
    if checked_rows != manifest_rows {
        return None;
    }

    Some(ReconciledFooter {
        row_group_time_bounds: all_exact_time.then_some(rg_bounds),
        pk_leaf_idx,
    })
}

enum NotNullFilePlan {
    /// A missing column defaults to `NULL`, so `col IS NOT NULL` rejects all rows in this SST.
    ZeroRows,
    /// Physical Parquet leaf indices whose `null_count_opt()` must equal `Some(0)` on candidate row groups.
    CheckLeaves(Vec<usize>),
}

fn plan_not_null_checks(
    sst: &CachedSstMeta,
    current_metadata: &RegionMetadata,
    required_not_null_col_ids: &BTreeSet<ColumnId>,
    budget: &BudgetTracker,
) -> Option<NotNullFilePlan> {
    if !budget.check_deadline() {
        return None;
    }
    if required_not_null_col_ids.is_empty() {
        return Some(NotNullFilePlan::CheckLeaves(Vec::new()));
    }
    let parquet_meta = sst.parquet_metadata();
    let schema_descr = parquet_meta.file_metadata().schema_descr();
    let root_fields = schema_descr.root_schema().get_fields();
    let sst_region = sst.region_metadata();
    let is_legacy = FlatReadFormat::is_legacy_format(&sst_region, root_fields.len(), "").ok()?;
    let mut root_indices = HashMap::with_capacity(required_not_null_col_ids.len());
    for (root_idx, col_id) in sst_column_ids(&sst_region, !is_legacy).enumerate() {
        if !budget.check_deadline() {
            return None;
        }
        if required_not_null_col_ids.contains(&col_id) {
            root_indices.insert(col_id, root_idx);
        }
    }

    let mut zero_rows = false;
    let mut remaining_roots = HashSet::with_capacity(root_indices.len());

    for &col_id in required_not_null_col_ids {
        if !budget.check_deadline() {
            return None;
        }
        let current_col = current_metadata.column_by_id(col_id)?;
        let Some(sst_col) = sst_region.column_by_id(col_id) else {
            // Schema evolution: column was added (or dropped & re-added with a new ColumnId)
            // after this SST was written.
            if current_col.column_schema.is_default_impure() {
                return None;
            }
            if current_col.column_schema.data_type.is_json2() {
                if current_col.column_schema.is_nullable() {
                    zero_rows = true;
                    continue;
                }
                return None;
            }
            match current_col.column_schema.create_default() {
                Ok(Some(val)) if val.is_null() => {
                    zero_rows = true;
                    continue;
                }
                Ok(Some(_)) => continue,
                _ => return None,
            }
        };

        if sst_col.column_schema.data_type != current_col.column_schema.data_type {
            return None;
        }

        // Encoded tags have no per-tag null count.
        if sst_col.semantic_type == SemanticType::Tag
            && (is_legacy || sst_region.primary_key_encoding == PrimaryKeyEncoding::Sparse)
        {
            return None;
        }
        let root_idx = *root_indices.get(&col_id)?;
        let root = root_fields.get(root_idx)?;
        if root.name() != sst_col.column_schema.name || !root.is_primitive() {
            return None;
        }
        remaining_roots.insert(root_idx);
    }

    // Each scalar root has one physical leaf. Resolve the selected roots in one pass.
    let mut leaves = Vec::with_capacity(remaining_roots.len());
    for leaf_idx in 0..schema_descr.num_columns() {
        if remaining_roots.is_empty() {
            break;
        }
        if !budget.check_deadline() {
            return None;
        }
        if remaining_roots.remove(&schema_descr.get_column_root_idx(leaf_idx)) {
            leaves.push(leaf_idx);
        }
    }
    if !remaining_roots.is_empty() {
        return None;
    }

    if zero_rows {
        Some(NotNullFilePlan::ZeroRows)
    } else {
        Some(NotNullFilePlan::CheckLeaves(leaves))
    }
}

fn row_group_leaves_have_zero_nulls(
    rg: &RowGroupMetaData,
    leaves: &[usize],
    budget: &BudgetTracker,
) -> bool {
    leaves.iter().all(|&leaf_idx| {
        budget.check_deadline()
            && rg
                .column(leaf_idx)
                .statistics()
                .is_some_and(|stat| stat.null_count_opt() == Some(0))
    })
}

fn classify_row_group_key(
    rg: &RowGroupMetaData,
    pk_leaf_idx: usize,
    sst_region: &RegionMetadataRef,
    current_metadata: &RegionMetadata,
    mapper: &PrimaryKeyRangeMapper,
    leading_eq: &LeadingTagEq,
) -> Option<KeyClassification> {
    if sst_region.primary_key_encoding != PrimaryKeyEncoding::Dense
        || current_metadata.primary_key_encoding != PrimaryKeyEncoding::Dense
    {
        return None;
    }
    // Verify the SST's leading key column matches the current leading key column identity & type.
    let sst_pk0 = sst_region.primary_key_columns().next()?;
    let cur_pk0 = current_metadata.primary_key_columns().next()?;
    if sst_pk0.column_id != cur_pk0.column_id
        || sst_pk0.column_schema.data_type != cur_pk0.column_schema.data_type
    {
        return None;
    }
    let Some(ParquetStatistics::ByteArray(stats)) = rg.column(pk_leaf_idx).statistics() else {
        return Some(KeyClassification::MixedOrUnknown);
    };
    if !stats.min_is_exact() || !stats.max_is_exact() {
        return Some(KeyClassification::MixedOrUnknown);
    }
    let (Some(min_b), Some(max_b)) = (stats.min_bytes_opt(), stats.max_bytes_opt()) else {
        return Some(KeyClassification::MixedOrUnknown);
    };
    let (mapped_min, mapped_max) =
        match mapper.map((Bytes::copy_from_slice(min_b), Bytes::copy_from_slice(max_b))) {
            Ok(Some(bounds)) => bounds,
            Ok(None) => return Some(KeyClassification::MixedOrUnknown),
            Err(_) => return None,
        };
    leading_eq.classify_mapped_bounds(&mapped_min, &mapped_max)
}

async fn estimate_files<'a>(
    current_metadata: &RegionMetadata,
    primary_key_mapper: &PrimaryKeyRangeMapper,
    region_partition_expr: Option<&PartitionExpr>,
    cache_strategy: &CacheStrategy,
    files: impl Iterator<Item = &'a FileHandle>,
    parsed: &ParsedFilters,
    budget: &mut BudgetTracker,
) -> Option<u64> {
    let Some(pruning_range) = parsed.pruning_time_range() else {
        // Empty time window: verify manifest bounds aren't inverted on scanned files.
        for file in files {
            if !budget.consume(1) {
                return None;
            }
            let (start, end) = file.time_range();
            if start > end {
                return None;
            }
        }
        return Some(0);
    };

    let mut acc = ScaledRowAccumulator::default();

    for file in files {
        if !budget.consume(1) {
            return None;
        }
        let (f_start, f_end) = file.time_range();
        if f_start > f_end {
            return None;
        }
        if !TimestampRange::new_inclusive(Some(f_start), Some(f_end)).intersects(&pruning_range) {
            continue;
        }

        // Candidate SST eligibility guards (P0-1 & Legacy SST Policy 1):
        if !file.meta_ref().format.is_parquet()
            || file.num_rows() == 0
            || !file.meta_ref().rows_match_partition(region_partition_expr)
        {
            return None;
        }
        let (f_min, f_max) = file_time_bounds_in_unit(file, parsed.time_unit)?;
        if !parsed.window.intersects_inclusive(f_min, f_max) {
            continue;
        }

        let manifest_rows = u64::try_from(file.num_rows()).ok()?;
        acc.add_eligible_file(manifest_rows)?;

        if parsed.contradictory_non_time {
            continue;
        }

        // Classify file-level primary key bounds when a leading tag equality is present.
        let file_key_class = if let Some(leading_eq) = &parsed.leading_tag_eq {
            match file.raw_primary_key_range() {
                Some(raw_bounds) => match primary_key_mapper.map(raw_bounds) {
                    Ok(Some((min, max))) => leading_eq.classify_mapped_bounds(&min, &max)?,
                    Ok(None) => KeyClassification::MixedOrUnknown,
                    Err(_) => return None,
                },
                None => KeyClassification::MixedOrUnknown,
            }
        } else {
            KeyClassification::AllMatch
        };

        let resident = cache_strategy
            .get_sst_meta_data_from_mem_cache(file.file_id(), PageIndexPolicy::Skip)
            .await;

        let Some(sst) = resident else {
            // Cold cache or compact-only entry: zero decodes, zero I/O.
            if file_key_class == KeyClassification::Disjoint {
                continue;
            }
            if !parsed.required_not_null_col_ids.is_empty() {
                return None;
            }
            match file_key_class {
                KeyClassification::Disjoint => unreachable!(),
                KeyClassification::AllMatch => {
                    let (hit, total) = parsed.window.overlap_ticks(f_min, f_max)?;
                    acc.add_unit(manifest_rows, hit, total)?;
                    continue;
                }
                KeyClassification::MixedOrUnknown => return None,
            }
        };

        let reconciled = reconcile_resident_footer(
            file,
            (f_min, f_max),
            &sst,
            current_metadata,
            parsed.time_unit,
            parsed.leading_tag_eq.is_some(),
            budget,
        )?;
        if file_key_class == KeyClassification::Disjoint {
            continue;
        }

        let parquet_meta = sst.parquet_metadata();

        let not_null_leaves = match plan_not_null_checks(
            &sst,
            current_metadata,
            &parsed.required_not_null_col_ids,
            budget,
        )? {
            NotNullFilePlan::ZeroRows => continue,
            NotNullFilePlan::CheckLeaves(leaves) => leaves,
        };

        // Prefer row-group-level model when all non-empty row groups have exact time bounds;
        // never mix row-group and file-level estimates within one file.
        if let Some(rg_time_bounds) = &reconciled.row_group_time_bounds {
            let mut file_rg_acc = ScaledRowAccumulator::default();
            let mut fallback_to_file_level = false;

            for (rg, maybe_bounds) in parquet_meta.row_groups().iter().zip(rg_time_bounds.iter()) {
                if !budget.check_deadline() {
                    return None;
                }
                let rg_rows = u64::try_from(rg.num_rows()).ok()?;
                if rg_rows == 0 {
                    continue;
                }
                let &(rg_min, rg_max) = maybe_bounds.as_ref()?;
                if !parsed.window.intersects_inclusive(rg_min, rg_max) {
                    continue;
                }

                if let Some(leading_eq) = &parsed.leading_tag_eq
                    && file_key_class != KeyClassification::AllMatch
                {
                    let Some(pk_idx) = reconciled.pk_leaf_idx else {
                        fallback_to_file_level = true;
                        break;
                    };
                    match classify_row_group_key(
                        rg,
                        pk_idx,
                        &sst.region_metadata(),
                        current_metadata,
                        primary_key_mapper,
                        leading_eq,
                    )? {
                        KeyClassification::Disjoint => continue,
                        KeyClassification::AllMatch => {}
                        KeyClassification::MixedOrUnknown => {
                            // Row group mixes multiple hosts or lacks exact PK bounds, and
                            // file-level bounds also mix hosts -> whole scan returns Absent.
                            return None;
                        }
                    }
                }

                if !row_group_leaves_have_zero_nulls(rg, &not_null_leaves, budget) {
                    return None;
                }

                let (hit, total) = parsed.window.overlap_ticks(rg_min, rg_max)?;
                file_rg_acc.add_unit(rg_rows, hit, total)?;
            }

            if !fallback_to_file_level {
                acc.merge(&file_rg_acc)?;
                continue;
            }
        }

        // File-level fallback: only allowed when file-level bounds classify all predicates.
        if file_key_class != KeyClassification::AllMatch {
            return None;
        }
        if !not_null_leaves.is_empty() {
            for rg in parquet_meta.row_groups() {
                if !budget.check_deadline()
                    || (rg.num_rows() > 0
                        && !row_group_leaves_have_zero_nulls(rg, &not_null_leaves, budget))
                {
                    return None;
                }
            }
        }
        let (hit, total) = parsed.window.overlap_ticks(f_min, f_max)?;
        acc.add_unit(manifest_rows, hit, total)?;
    }

    if parsed.contradictory_non_time {
        return Some(0);
    }

    acc.finish_u64()
}

#[cfg(test)]
mod tests {
    use datafusion_expr::{Cast, col, lit};
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{ColumnDefaultConstraint, ColumnSchema};
    use datatypes::value::ValueRef;
    use parquet::arrow::ArrowWriter;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::file::properties::{EnabledStatistics, WriterProperties};
    use store_api::metadata::{ColumnMetadata, RegionMetadataBuilder};
    use store_api::region_engine::ScanColumnBinding;
    use store_api::storage::{FileId, RegionId};
    use table::predicate::build_time_range_predicate;

    use super::*;
    use crate::cache::CacheManager;
    use crate::read::flat_projection::FlatProjectionMapper;
    use crate::read::scan_region::PredicateGroup;
    use crate::sst::file::FileMeta;
    use crate::sst::parquet::PARQUET_METADATA_KEY;
    use crate::test_util::memtable_util::metadata_with_primary_key;
    use crate::test_util::new_noop_file_purger;
    use crate::test_util::scheduler_util::SchedulerEnv;

    fn ts_ms(v: i64) -> Expr {
        lit(ScalarValue::TimestampMillisecond(Some(v), None))
    }

    fn make_file(start: i64, end: i64, rows: u64) -> FileHandle {
        FileHandle::new(
            FileMeta {
                region_id: RegionId::new(1, 1),
                file_id: FileId::random(),
                num_rows: rows,
                time_range: (
                    Timestamp::new_millisecond(start),
                    Timestamp::new_millisecond(end),
                ),
                ..Default::default()
            },
            new_noop_file_purger(),
        )
    }

    #[test]
    fn test_discrete_time_window_overflow_and_extremes() {
        let mut full = DiscreteTimeWindow::default();
        let (hit, total) = full.overlap_ticks(i64::MIN, i64::MAX).unwrap();
        assert_eq!(total, 1u128 << 64);
        assert_eq!(hit, 1u128 << 64);

        let mut acc = ScaledRowAccumulator::default();
        acc.add_eligible_file(100).unwrap();
        // Half of the full i64 domain [0, i64::MAX] has 2^63 ticks out of 2^64.
        full.low = 0;
        let (hit_half, total_full) = full.overlap_ticks(i64::MIN, i64::MAX).unwrap();
        assert_eq!(hit_half, 1u128 << 63);
        acc.add_unit(100, hit_half, total_full).unwrap();
        assert_eq!(acc.finish_u64(), Some(50));

        // Single tick D = 1.
        let mut single = DiscreteTimeWindow::default();
        let ms_type =
            ArrowDataType::Timestamp(datatypes::arrow::datatypes::TimeUnit::Millisecond, None);
        assert!(single.apply_conjunct(&col("ts").eq(ts_ms(42)), "ts", &ms_type));
        assert_eq!(single.overlap_ticks(42, 42), Some((1, 1)));
        assert_eq!(single.overlap_ticks(0, 99), Some((1, 100)));

        // Strict bounds past i64::MAX / below i64::MIN become empty without overflow.
        let mut above_max = DiscreteTimeWindow::default();
        assert!(above_max.apply_conjunct(&col("ts").gt(ts_ms(i64::MAX)), "ts", &ms_type));
        assert!(above_max.is_empty());

        let mut below_min = DiscreteTimeWindow::default();
        assert!(below_min.apply_conjunct(&col("ts").lt(ts_ms(i64::MIN)), "ts", &ms_type));
        assert!(below_min.is_empty());
    }

    #[tokio::test]
    async fn test_manifest_time_interpolation_and_legacy_policy() {
        let env = SchedulerEnv::new().await;
        let metadata = Arc::new(metadata_with_primary_key(vec![0, 1], false));
        let known = make_file(0, 99, 1000);
        let legacy = make_file(200, 299, 0);

        let run = |files: Vec<FileHandle>, filters: Vec<Expr>| {
            let access_layer = env.access_layer.clone();
            let metadata = metadata.clone();
            async move {
                let mapper = FlatProjectionMapper::new(&metadata, [0, 2, 3]).unwrap();
                let input = ScanInput::builder(access_layer, mapper)
                    .with_append_mode(true)
                    .with_files(files)
                    .with_predicate(PredicateGroup::new(&metadata, &filters).unwrap())
                    .with_time_range(Some(build_time_range_predicate(
                        "ts",
                        TimeUnit::Millisecond,
                        &filters,
                    )))
                    .build();
                let req = ScanRequest {
                    filters,
                    ..Default::default()
                };
                estimate_scan_input(&input, &req, false).await
            }
        };

        // [20, 30) ms covers 10 of 100 ticks -> 100 rows.
        assert_eq!(
            run(
                vec![known.clone()],
                vec![col("ts").gt_eq(ts_ms(20)), col("ts").lt(ts_ms(30))],
            )
            .await,
            Some(100)
        );
        // Legacy SST intersecting query window -> whole scan returns None (Policy 1).
        assert_eq!(run(vec![known.clone(), legacy.clone()], vec![]).await, None);
        // Legacy SST excluded by time window -> known file still estimates cleanly!
        assert_eq!(
            run(
                vec![known.clone(), legacy],
                vec![col("ts").gt_eq(ts_ms(0)), col("ts").lt(ts_ms(100))],
            )
            .await,
            Some(1000)
        );
        // Unknown field predicate -> None.
        assert_eq!(
            run(vec![known], vec![col("v0").gt(lit(500i64))]).await,
            None
        );
    }

    #[tokio::test]
    async fn test_leading_tag_utf8_dict_and_contradiction() {
        let env = SchedulerEnv::new().await;
        let metadata = Arc::new(metadata_with_primary_key(vec![0, 1], false));
        let codec = DensePrimaryKeyCodec::new(&metadata);
        let encode = |(k0, k1): (&str, u32)| {
            Bytes::from(
                codec
                    .encode([ValueRef::String(k0), ValueRef::UInt32(k1)].into_iter())
                    .unwrap(),
            )
        };
        let file_a = FileHandle::new(
            FileMeta {
                region_id: RegionId::new(1, 1),
                file_id: FileId::random(),
                num_rows: 100,
                time_range: (
                    Timestamp::new_millisecond(0),
                    Timestamp::new_millisecond(99),
                ),
                primary_key_min: Some(encode(("a", 1))),
                primary_key_max: Some(encode(("a", 9))),
                ..Default::default()
            },
            new_noop_file_purger(),
        );

        let eval = |filters: Vec<Expr>| {
            let access_layer = env.access_layer.clone();
            let metadata = metadata.clone();
            let file_a = file_a.clone();
            async move {
                let mapper = FlatProjectionMapper::new(&metadata, [0, 2, 3]).unwrap();
                let input = ScanInput::builder(access_layer, mapper)
                    .with_append_mode(true)
                    .with_files(vec![file_a])
                    .with_predicate(PredicateGroup::new(&metadata, &filters).unwrap())
                    .with_time_range(Some(build_time_range_predicate(
                        "ts",
                        TimeUnit::Millisecond,
                        &filters,
                    )))
                    .build();
                let req = ScanRequest {
                    filters,
                    ..Default::default()
                };
                estimate_scan_input(&input, &req, false).await
            }
        };

        // Dictionary(UInt32, Utf8) literal and lossless CAST(k0 AS Utf8) both work on Utf8 leading key.
        let dict_a = ScalarValue::Dictionary(
            Box::new(ArrowDataType::UInt32),
            Box::new(ScalarValue::Utf8(Some("a".to_string()))),
        );
        assert_eq!(eval(vec![col("k0").eq(lit(dict_a))]).await, Some(100));
        let cast_k0 = Expr::Cast(Cast::new(Box::new(col("k0")), ArrowDataType::Utf8));
        assert_eq!(eval(vec![cast_k0.eq(lit("a"))]).await, Some(100));
        // Disjoint leading tag -> 0.
        assert_eq!(eval(vec![col("k0").eq(lit("z"))]).await, Some(0));
        // Contradictory leading tag equalities on eligible SST -> Inexact(0).
        assert_eq!(
            eval(vec![col("k0").eq(lit("a")), col("k0").eq(lit("b"))]).await,
            Some(0)
        );
    }

    #[tokio::test]
    async fn test_is_not_null_column_id_alignment_and_drop_readd() {
        use datatypes::arrow::array::{
            ArrayRef, BinaryDictionaryBuilder, Int64Array, TimestampMillisecondArray, UInt8Array,
            UInt64Array,
        };
        use datatypes::arrow::datatypes::UInt32Type;
        use datatypes::arrow::record_batch::RecordBatch;
        use parquet::file::metadata::KeyValue;

        let region_id = RegionId::new(1, 99);
        // Old SST schema: tag k0 (id=1), ts (id=2), field k (id=3, Int64 nullable, all non-null!).
        let mut old_builder = RegionMetadataBuilder::new(region_id);
        old_builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("k0", ConcreteDataType::string_datatype(), true),
                semantic_type: SemanticType::Tag,
                column_id: 1,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 2,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("k", ConcreteDataType::int64_datatype(), true),
                semantic_type: SemanticType::Field,
                column_id: 3,
            })
            .primary_key(vec![1]);
        let old_meta = Arc::new(old_builder.build().unwrap());

        // Write a PrimaryKey-format Parquet footer for `old_meta` with 4 non-null rows in `k` (id=3).
        let sst_arrow_schema = crate::sst::to_sst_arrow_schema(&old_meta);
        let mut pk_builder = BinaryDictionaryBuilder::<UInt32Type>::new();
        let pk_codec = DensePrimaryKeyCodec::new(&old_meta);
        let pk_bytes = pk_codec
            .encode([ValueRef::String("dev1")].into_iter())
            .unwrap();
        for _ in 0..4 {
            pk_builder.append(&pk_bytes).unwrap();
        }
        let batch = RecordBatch::try_new(
            sst_arrow_schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![
                    Some(10),
                    Some(20),
                    Some(30),
                    Some(40),
                ])) as ArrayRef,
                Arc::new(TimestampMillisecondArray::from(vec![0, 1, 2, 3])) as ArrayRef,
                Arc::new(pk_builder.finish()) as ArrayRef,
                Arc::new(UInt64Array::from(vec![1, 2, 3, 4])) as ArrayRef,
                Arc::new(UInt8Array::from(vec![1, 1, 1, 1])) as ArrayRef,
            ],
        )
        .unwrap();
        let mut parquet_bytes = Vec::new();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(2))
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .set_key_value_metadata(Some(vec![KeyValue::new(
                PARQUET_METADATA_KEY.to_string(),
                old_meta.to_json().unwrap(),
            )]))
            .build();
        let mut writer =
            ArrowWriter::try_new(&mut parquet_bytes, sst_arrow_schema, Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let parquet_meta = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(parquet_bytes))
            .unwrap()
            .metadata()
            .clone();

        let file = FileHandle::new(
            FileMeta {
                region_id,
                file_id: FileId::random(),
                num_rows: 4,
                time_range: (Timestamp::new_millisecond(0), Timestamp::new_millisecond(3)),
                ..Default::default()
            },
            new_noop_file_purger(),
        );
        let cache_manager = Arc::new(
            CacheManager::builder()
                .sst_meta_cache_size(64 * 1024)
                .build(),
        );
        let cache_strategy = CacheStrategy::EnableAll(cache_manager);
        cache_strategy
            .put_parquet_meta_data(file.file_id(), parquet_meta, Some(old_meta.clone()))
            .await;

        let env = SchedulerEnv::new().await;
        let eval_with_meta = |meta: RegionMetadataRef, filters: Vec<Expr>| {
            let access_layer = env.access_layer.clone();
            let cache = cache_strategy.clone();
            let file = file.clone();
            async move {
                let mapper = FlatProjectionMapper::new(&meta, [0, 1, 2]).unwrap();
                let input = ScanInput::builder(access_layer, mapper)
                    .with_append_mode(true)
                    .with_cache(cache)
                    .with_files(vec![file])
                    .with_predicate(PredicateGroup::new(&meta, &filters).unwrap())
                    .with_time_range(Some(build_time_range_predicate(
                        "ts",
                        TimeUnit::Millisecond,
                        &filters,
                    )))
                    .build();
                let req = ScanRequest {
                    filters,
                    ..Default::default()
                };
                estimate_scan_input(&input, &req, false).await
            }
        };

        // 1. Same ColumnId=3 (`k IS NOT NULL`) with null_count == 0 in resident footer -> Some(4).
        assert_eq!(
            eval_with_meta(old_meta.clone(), vec![col("k").is_not_null()]).await,
            Some(4)
        );

        // 2. PrimaryKey-format nullable Tag (`k0 IS NOT NULL`) has no independent Parquet null_count -> None!
        assert_eq!(
            eval_with_meta(old_meta.clone(), vec![col("k0").is_not_null()]).await,
            None
        );

        // 3. DROP COLUMN k (id=3) + ADD COLUMN k (id=4, default NULL):
        //    Looking up by name would wrongly see old `k`'s null_count == 0 (4 rows),
        //    whereas ColumnId=4 is absent in `old_meta` and defaults to NULL -> 0 rows!
        let mut readded_null_builder = RegionMetadataBuilder::new(region_id);
        readded_null_builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("k0", ConcreteDataType::string_datatype(), true),
                semantic_type: SemanticType::Tag,
                column_id: 1,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 2,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("k", ConcreteDataType::int64_datatype(), true),
                semantic_type: SemanticType::Field,
                column_id: 4,
            })
            .primary_key(vec![1]);
        let readded_null_meta = Arc::new(readded_null_builder.build().unwrap());
        assert_eq!(
            eval_with_meta(readded_null_meta, vec![col("k").is_not_null()]).await,
            Some(0)
        );

        // 4. ADD COLUMN k (id=5, DEFAULT 7): missing ColumnId with non-null default -> Some(4)!
        let mut readded_non_null_builder = RegionMetadataBuilder::new(region_id);
        readded_non_null_builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("k0", ConcreteDataType::string_datatype(), true),
                semantic_type: SemanticType::Tag,
                column_id: 1,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 2,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("k", ConcreteDataType::int64_datatype(), true)
                    .with_default_constraint(Some(ColumnDefaultConstraint::Value(Value::Int64(7))))
                    .unwrap(),
                semantic_type: SemanticType::Field,
                column_id: 5,
            })
            .primary_key(vec![1]);
        let readded_non_null_meta = Arc::new(readded_non_null_builder.build().unwrap());
        assert_eq!(
            eval_with_meta(readded_non_null_meta, vec![col("k").is_not_null()]).await,
            Some(4)
        );

        // 5. [P1-2] ADD COLUMN k (id=6, impure function default `now()`): must return None without
        //    evaluating the impure default constraint at planning time!
        let mut impure_default_builder = RegionMetadataBuilder::new(region_id);
        impure_default_builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("k0", ConcreteDataType::string_datatype(), true),
                semantic_type: SemanticType::Tag,
                column_id: 1,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 2,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "k",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    true,
                )
                .with_default_constraint(Some(ColumnDefaultConstraint::Function(
                    "now()".to_string(),
                )))
                .unwrap(),
                semantic_type: SemanticType::Field,
                column_id: 6,
            })
            .primary_key(vec![1]);
        let impure_default_meta = Arc::new(impure_default_builder.build().unwrap());
        assert_eq!(
            eval_with_meta(impure_default_meta, vec![col("k").is_not_null()]).await,
            None
        );

        // 6. [P1-2] Missing `Json2` column on older SST: nullable `Json2` pads NULL -> Some(0);
        //    non-nullable `Json2` -> None.
        let make_json2_meta = |nullable: bool, col_id: ColumnId| {
            let mut b = RegionMetadataBuilder::new(region_id);
            b.push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("k0", ConcreteDataType::string_datatype(), true),
                semantic_type: SemanticType::Tag,
                column_id: 1,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 2,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "k",
                    ConcreteDataType::Json(datatypes::types::JsonType::null()),
                    nullable,
                ),
                semantic_type: SemanticType::Field,
                column_id: col_id,
            })
            .primary_key(vec![1]);
            Arc::new(b.build().unwrap())
        };
        assert_eq!(
            eval_with_meta(make_json2_meta(true, 7), vec![col("k").is_not_null()]).await,
            Some(0)
        );
        assert_eq!(
            eval_with_meta(make_json2_meta(false, 8), vec![col("k").is_not_null()]).await,
            None
        );

        // A resident disjoint SST still reconciles its footer before skipping IS NOT NULL.
        let file_with_pk = FileHandle::new(
            FileMeta {
                region_id,
                file_id: file.file_id().file_id(),
                num_rows: 4,
                time_range: (Timestamp::new_millisecond(0), Timestamp::new_millisecond(3)),
                primary_key_min: Some(pk_bytes.clone().into()),
                primary_key_max: Some(pk_bytes.into()),
                ..Default::default()
            },
            new_noop_file_purger(),
        );
        let disjoint_filters = vec![col("k0").eq(lit("other_dev")), col("k0").is_not_null()];
        let mapper = FlatProjectionMapper::new(&old_meta, [0, 1, 2]).unwrap();
        let hot_input = ScanInput::builder(env.access_layer.clone(), mapper)
            .with_append_mode(true)
            .with_cache(cache_strategy.clone())
            .with_files(vec![file_with_pk.clone()])
            .with_predicate(PredicateGroup::new(&old_meta, &disjoint_filters).unwrap())
            .with_time_range(Some(build_time_range_predicate(
                "ts",
                TimeUnit::Millisecond,
                &disjoint_filters,
            )))
            .build();
        let parsed = ParsedFilters::parse(&old_meta, &disjoint_filters).unwrap();
        let consumed = Arc::new(AtomicUsize::new(0));
        // A manifest unit on its own cannot fund access to the resident row groups.
        let mut tight_budget = BudgetTracker::new(None, Some(1), Some(consumed.clone()));
        assert_eq!(
            estimate_files(
                &old_meta,
                hot_input.primary_key_mapper(),
                None,
                &cache_strategy,
                [&file_with_pk].into_iter(),
                &parsed,
                &mut tight_budget,
            )
            .await,
            None
        );
        assert_eq!(consumed.load(Ordering::Relaxed), 1);
        consumed.store(0, Ordering::Relaxed);
        let mut footer_budget = BudgetTracker::new(None, Some(3), Some(consumed.clone()));
        assert_eq!(
            estimate_files(
                &old_meta,
                hot_input.primary_key_mapper(),
                None,
                &cache_strategy,
                [&file_with_pk].into_iter(),
                &parsed,
                &mut footer_budget,
            )
            .await,
            Some(0)
        );
        assert_eq!(consumed.load(Ordering::Relaxed), 3);

        // Cold-cache disjoint SST (new random FileId absent from CacheManager) with `k IS NOT NULL`:
        let cold_disjoint_file = FileHandle::new(
            FileMeta {
                region_id,
                file_id: FileId::random(),
                num_rows: 4,
                time_range: (Timestamp::new_millisecond(0), Timestamp::new_millisecond(3)),
                primary_key_min: Some(
                    pk_codec
                        .encode([ValueRef::String("dev1")].into_iter())
                        .unwrap()
                        .into(),
                ),
                primary_key_max: Some(
                    pk_codec
                        .encode([ValueRef::String("dev1")].into_iter())
                        .unwrap()
                        .into(),
                ),
                ..Default::default()
            },
            new_noop_file_purger(),
        );
        let cold_filters = vec![col("k0").eq(lit("other_dev")), col("k").is_not_null()];
        let cold_parsed = ParsedFilters::parse(&old_meta, &cold_filters).unwrap();
        let mut cold_budget = BudgetTracker::unbounded();
        assert_eq!(
            estimate_files(
                &old_meta,
                hot_input.primary_key_mapper(),
                None,
                &cache_strategy,
                [cold_disjoint_file].iter(),
                &cold_parsed,
                &mut cold_budget,
            )
            .await,
            Some(0)
        );
    }

    #[test]
    fn test_expected_columns_require_matching_id_role_and_nullability() {
        let region_id = RegionId::new(1, 77);
        let mut builder = RegionMetadataBuilder::new(region_id);
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("host", ConcreteDataType::string_datatype(), true),
                semantic_type: SemanticType::Tag,
                column_id: 1,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "device_id",
                    ConcreteDataType::int64_datatype(),
                    true,
                ),
                semantic_type: SemanticType::Field,
                column_id: 2,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 3,
            })
            .primary_key(vec![1]);
        let meta = builder.build().unwrap();

        // Matching nullability (including Dictionary(UInt32, Utf8) for Tag) -> accepted.
        let dict_utf8 = ArrowDataType::Dictionary(
            Box::new(ArrowDataType::UInt32),
            Box::new(ArrowDataType::Utf8),
        );
        let device = ExpectedScanColumn {
            name: "device_id".to_string(),
            binding: ScanColumnBinding {
                column_id: 2,
                semantic_type: SemanticType::Field,
            },
            data_type: ArrowDataType::Int64,
            is_nullable: true,
        };
        assert!(expected_columns_match(
            &meta,
            &[
                ExpectedScanColumn {
                    name: "host".to_string(),
                    binding: ScanColumnBinding {
                        column_id: 1,
                        semantic_type: SemanticType::Tag,
                    },
                    data_type: dict_utf8,
                    is_nullable: true,
                },
                device.clone(),
            ]
        ));

        // Caller expects `device_id` NOT NULL while region metadata has `is_nullable = true` -> rejected!
        assert!(!expected_columns_match(
            &meta,
            &[ExpectedScanColumn {
                is_nullable: false,
                ..device.clone()
            }]
        ));

        for binding in [
            ScanColumnBinding {
                column_id: 4,
                ..device.binding
            },
            ScanColumnBinding {
                semantic_type: SemanticType::Tag,
                ..device.binding
            },
        ] {
            assert!(!expected_columns_match(
                &meta,
                &[ExpectedScanColumn {
                    binding,
                    ..device.clone()
                }]
            ));
        }

        // Reverse mismatch (`ts` is non-nullable in region metadata, caller expects nullable) -> rejected!
        assert!(!expected_columns_match(
            &meta,
            &[ExpectedScanColumn {
                name: "ts".to_string(),
                binding: ScanColumnBinding {
                    column_id: 3,
                    semantic_type: SemanticType::Timestamp,
                },
                data_type: ArrowDataType::Timestamp(
                    datatypes::arrow::datatypes::TimeUnit::Millisecond,
                    None
                ),
                is_nullable: true,
            }]
        ));
    }
}
