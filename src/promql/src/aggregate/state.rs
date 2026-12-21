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

//! Partial aggregation: the state one execution partition folds its series into, and the merge
//! of such states into the final result.
//!
//! A merge reassociates a serial fold, so results can differ from a serial
//! [`FloatAggregator`](crate::aggregate::FloatAggregator) fold by rounding, and an overflow of
//! finite values can move: a serial `sum` of `[1e308, 1e308, -1e308]` is `+Inf`, while the merge of
//! `[1e308]` and `[1e308, -1e308]` is finite. `stddev`/`stdvar` differ more for nearly equal
//! samples, since Prometheus' uncompensated Welford update rounds the mean on every sample: for
//! `[1e16]` and `[1e16 + 2]` Prometheus gives a variance of 2 and the merge the exact 1. Where the
//! serial fold keeps the first of two equal values (`min`/`max` on `0` and `-0`), a merge keeps
//! the one merged first.

use std::collections::btree_map::Entry as BTreeEntry;
use std::collections::{BTreeMap, HashMap};
use std::mem::size_of;
use std::sync::Arc;

use datafusion::arrow::array::Array;
use datafusion::error::{DataFusionError, Result};
use datatypes::series::SeriesLabels;
use datatypes::series::aggregate_state::{
    AggregateStateKind, HistogramState, StateComponent, StateFieldsBatch, StatePayload, StateSeries,
};
use datatypes::series::samples::{Series, SeriesSchema};
use datatypes::series::time::{GridSpan, TimeAxis};

use crate::aggregate::{
    AggregateOp, BLOCK_POINTS, FloatAggregator, FloatState, Group, Grouping, HistogramAccumulator,
    HistogramEvidence, LabelKey, accumulator_bytes, block_bytes, btree_backing_bytes,
    evidence_summary, finish_groups, finish_groups_budgeted, grouping_labels,
    grouping_labels_budgeted, hash_map_backing_bytes, histogram_backing_bytes, label_key,
    metric_bytes, next_hash_capacity, state_seen,
};
use crate::functions::kahan_inc;

/// A component of [`AccumulatorState`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StateField {
    /// The running sum (`sum`, and `avg` until it switches to a mean), the extreme (`min`,
    /// `max`), or the sum of squared deviations (`stddev`, `stdvar`).
    Value,
    /// The running mean (`avg` once switched, `stddev`, `stdvar`).
    Mean,
    /// The Kahan compensation of `Value`, or of `Mean` once `avg` has switched.
    Compensation,
    /// The number of samples folded in.
    Count,
    /// Whether `avg` has switched from a sum to a mean, which it does when the sum overflows.
    IncrementalMean,
}

impl AggregateOp {
    /// The components the state of this aggregation carries. `group` has none: a present state
    /// means 1.
    pub fn state_fields(self) -> &'static [StateField] {
        use StateField::*;
        match self {
            Self::Sum => &[Value, Compensation],
            Self::Count => &[Count],
            Self::Avg => &[Value, Mean, Compensation, Count, IncrementalMean],
            Self::Min | Self::Max => &[Value],
            Self::Group => &[],
            Self::Stddev | Self::Stdvar => &[Value, Mean, Count],
        }
    }
}

/// The state of one field of one group at one grid point.
pub use datatypes::series::aggregate_state::AggregateStateValues as AccumulatorState;

/// The state of one execution partition, with its groups in the order they first appeared.
#[derive(Clone, Debug)]
pub struct PartialAggregate {
    pub op: AggregateOp,
    pub groups: Vec<StateSeries>,
}

/// One Arrow-backed aggregate state row, independent of executor plumbing.
#[derive(Clone, Debug)]
pub struct StateRow {
    pub metric: SeriesLabels,
    pub time: TimeAxis,
    pub fields: StateFieldsBatch,
    pub kind: AggregateStateKind,
}

impl FloatAggregator {
    /// The state folded so far, for merging with other partitions.
    #[cfg(test)]
    pub(crate) fn finish_partial(self) -> Result<PartialAggregate> {
        self.finish_partial_inner()
    }

    /// The state folded so far, for merging with other partitions, admitting the exported groups
    /// before building them.
    pub(crate) fn finish_partial_budgeted(
        self,
        mut budget: impl FnMut(usize) -> Result<()>,
    ) -> Result<PartialAggregate> {
        let width = self.schema.fields.len();
        let mut partial_bytes = self.groups.len().saturating_mul(size_of::<StateSeries>());
        for group in &self.groups {
            let (points, payloads) = if group.histograms.is_empty() {
                (seen_points(group, width, self.op), 0)
            } else {
                let payloads = group
                    .histograms
                    .values()
                    .fold(0usize, |bytes, accumulator| {
                        bytes.saturating_add(exported_payload_bytes(accumulator))
                    });
                (group.histograms.len(), payloads)
            };
            partial_bytes = partial_bytes
                .saturating_add(size_of::<TimeAxis>())
                .saturating_add(
                    points.saturating_mul(size_of::<GridSpan>().saturating_add(size_of::<usize>())),
                )
                .saturating_add(width.saturating_mul(size_of::<Vec<Option<StatePayload>>>()))
                .saturating_add(
                    points
                        .saturating_mul(width)
                        .saturating_mul(size_of::<Option<StatePayload>>()),
                )
                .saturating_add(payloads);
        }
        budget(self.state_bytes().saturating_add(partial_bytes))?;
        self.finish_partial_inner()
    }

    /// Turns the fold into field-major states on sparse absolute positions, in one ascending walk.
    fn finish_partial_inner(self) -> Result<PartialAggregate> {
        let width = self.schema.fields.len();
        let grid = self.schema.eval_grid.as_ref().ok_or_else(|| {
            DataFusionError::Execution("aggregate state is indexed on an evaluated grid".into())
        })?;
        let grid_len = grid.spec().len as usize;
        let op = self.op;
        let words = op.state_words();
        let point_words = width.saturating_mul(words);
        let mut groups: Vec<StateSeries> = Vec::with_capacity(self.groups.len());
        for group in self.groups {
            let points = if group.histograms.is_empty() {
                seen_points(&group, width, op)
            } else {
                // Same per-group rule as `finish_histogram_group`.
                if group.blocks.values().any(|states| {
                    states
                        .chunks_exact(op.state_words())
                        .any(|state| state_seen(state, op))
                }) {
                    return Err(DataFusionError::Execution(
                        "an aggregate field cannot carry both float and histogram state".into(),
                    ));
                }
                group.histograms.len()
            };
            let mut spans: Vec<GridSpan> = Vec::with_capacity(points.min(1));
            let mut states: Vec<Vec<Option<StatePayload>>> =
                (0..width).map(|_| Vec::with_capacity(points)).collect();
            if !group.histograms.is_empty() {
                let mut position = None;
                for (&(point, field), accumulator) in &group.histograms {
                    if position != Some(point) {
                        if point >= grid_len {
                            return Err(DataFusionError::Execution(format!(
                                "aggregate state point {point} exceeds a grid of {grid_len}"
                            )));
                        }
                        extend_spans(&mut spans, point);
                        for field_states in &mut states {
                            field_states.push(None);
                        }
                        position = Some(point);
                    }
                    // The row just pushed, not the span index: adjacent points share a span.
                    let row = states[field].len() - 1;
                    states[field][row] = Some(accumulator.payload(self.op)?);
                }
                let time = TimeAxis::from_grid_spans(Arc::clone(grid), spans)
                    .map_err(|error| DataFusionError::Execution(error.to_string()))?;
                groups.push(StateSeries {
                    metric: group.metric,
                    time,
                    states,
                });
                continue;
            }
            if width == 1 {
                let export = match words {
                    1 => export_single_field::<1>,
                    2 => export_single_field::<2>,
                    3 => export_single_field::<3>,
                    5 => export_single_field::<5>,
                    _ => unreachable!("unsupported aggregate state width"),
                };
                export(&group, op, grid_len, &mut spans, &mut states[0])?;
            } else {
                for (&block, block_states) in &group.blocks {
                    for (offset, point) in block_states.chunks_exact(point_words).enumerate() {
                        if !point.chunks_exact(words).any(|state| state_seen(state, op)) {
                            continue;
                        }
                        let position = block * BLOCK_POINTS + offset;
                        if position >= grid_len {
                            return Err(DataFusionError::Execution(format!(
                                "aggregate state point {position} exceeds a grid of {grid_len}"
                            )));
                        }
                        extend_spans(&mut spans, position);
                        for (field, state) in point.chunks_exact(words).enumerate() {
                            states[field].push(state_partial(state, op).map(StatePayload::Float));
                        }
                    }
                }
            }
            let time = TimeAxis::from_grid_spans(Arc::clone(grid), spans)
                .map_err(|error| DataFusionError::Execution(error.to_string()))?;
            groups.push(StateSeries {
                metric: group.metric,
                time,
                states,
            });
        }
        Ok(PartialAggregate {
            op: self.op,
            groups,
        })
    }
}

fn extend_spans(spans: &mut Vec<GridSpan>, position: usize) {
    match spans.last_mut() {
        Some(span) if span.start() + span.len() == position => {
            *span = GridSpan::new(span.start(), span.len() + 1);
        }
        _ => spans.push(GridSpan::new(position, 1)),
    }
}

/// Bytes a one-row histogram batch costs before its bucket data: about 2.6 KB measured regardless
/// of bucket count, rounded up to cover buffer capacity slack.
pub(super) const HISTOGRAM_LAYOUT_ROW_BYTES: usize = 3 * 1024;

/// Bytes [`HistogramAccumulator::payload`] builds for one point, estimated from the accumulator
/// so the export can admit it before the two batches exist.
pub(super) fn exported_payload_bytes(accumulator: &HistogramAccumulator) -> usize {
    // The widest of the three bounds both exported histograms.
    let widest = [
        Some(&accumulator.value),
        accumulator.mean.as_ref(),
        accumulator.compensation.as_ref(),
    ]
    .into_iter()
    .flatten()
    .map(|histogram| histogram.heap_bytes())
    .max()
    .unwrap_or(0);
    // A position that holds no compensation still exports two histograms with the value's layout:
    // a fold no add reached builds the identity compensation, and a poisoned position builds two
    // empty histograms that keep its custom bounds. The missing one is charged as held.
    let missing_compensation = if accumulator.compensation.is_none() {
        widest
    } else {
        0
    };
    size_of::<HistogramState>()
        .saturating_add(
            HISTOGRAM_LAYOUT_ROW_BYTES
                .saturating_add(widest)
                .saturating_mul(2),
        )
        .saturating_add(missing_compensation)
}

/// Emits one span per contiguous run of single-field states.
fn export_single_field<const WORDS: usize>(
    group: &Group,
    op: AggregateOp,
    grid_len: usize,
    spans: &mut Vec<GridSpan>,
    states: &mut Vec<Option<StatePayload>>,
) -> Result<()> {
    let mut run = 0..0;
    for (&block, block_states) in &group.blocks {
        let (points, _) = block_states.as_chunks::<WORDS>();
        for (offset, point) in points.iter().enumerate() {
            if point[WORDS - 1] == 0.0 {
                continue;
            }
            let position = block * BLOCK_POINTS + offset;
            if position >= grid_len {
                return Err(DataFusionError::Execution(format!(
                    "aggregate state point {position} exceeds a grid of {grid_len}"
                )));
            }
            if run.end != position {
                if !run.is_empty() {
                    spans.push(GridSpan::new(run.start, run.len()));
                }
                run.start = position;
            }
            run.end = position + 1;
            states.push(Some(StatePayload::Float(state_partial_value(point, op))));
        }
    }
    if !run.is_empty() {
        spans.push(GridSpan::new(run.start, run.len()));
    }
    Ok(())
}

/// The number of points of `group` that carry a float state.
fn seen_points(group: &Group, width: usize, op: AggregateOp) -> usize {
    let words = op.state_words();
    if width == 1 {
        return group.blocks.values().fold(0usize, |count, states| {
            count.saturating_add(
                states
                    .chunks_exact(words)
                    .filter(|point| point[words - 1] != 0.0)
                    .count(),
            )
        });
    }
    let point_words = width.saturating_mul(words);
    group.blocks.values().fold(0usize, |count, states| {
        count.saturating_add(
            states
                .chunks_exact(point_words)
                .filter(|point| point.chunks_exact(words).any(|state| state_seen(state, op)))
                .count(),
        )
    })
}

/// Bytes a group's label key holds beyond the metric: its slots and the `__name__` strings
/// `label_key` copies.
fn key_bytes(key: &LabelKey) -> usize {
    let name = key
        .iter()
        .find(|(label, _)| &**label == "__name__")
        .map_or(0, |(label, value)| {
            label
                .len()
                .saturating_add(value.len())
                .saturating_add(4 * size_of::<usize>())
        });
    key.capacity()
        .saturating_mul(size_of::<(Arc<str>, Arc<str>)>())
        .saturating_add(name)
}

/// Bytes the key of `metric` takes while it is built.
fn key_workspace_bytes(metric: &SeriesLabels) -> usize {
    metric
        .tags()
        .len()
        .saturating_add(1)
        .saturating_mul(size_of::<(Arc<str>, Arc<str>)>())
        .saturating_add("__name__".len())
        .saturating_add(metric.name().map_or(0, str::len))
        .saturating_add(4 * size_of::<usize>())
        .saturating_add(size_of::<LabelKey>())
}

/// Merges the partial states of one aggregation into its result. Groups are keyed by their full
/// label set, the group key a `Partial` exports, and keep their first-arrival order.
pub struct FloatMerger {
    schema: Arc<SeriesSchema>,
    op: AggregateOp,
    /// A `without` grouping, whose result labels drop what its key keeps ([`grouping_labels`]).
    without: bool,
    group_index: HashMap<LabelKey, usize>,
    groups: Vec<Group>,
    retained: usize,
}

impl FloatMerger {
    pub fn try_new(
        schema: &Arc<SeriesSchema>,
        op: AggregateOp,
        grouping: Grouping<'_>,
    ) -> Result<Self> {
        if schema.eval_grid.is_none() {
            return Err(DataFusionError::Execution(
                "Aggregate requires an evaluated grid".into(),
            ));
        }
        Ok(Self {
            schema: schema.clone(),
            op,
            without: matches!(grouping, Grouping::Without(_)),
            group_index: HashMap::new(),
            groups: Vec::new(),
            retained: 0,
        })
    }

    /// Bytes admitted for this merge, maintained incrementally.
    pub(crate) fn state_bytes(&self) -> usize {
        self.retained
    }

    pub(crate) fn evidence_summary(&self) -> HistogramEvidence {
        evidence_summary(&self.groups)
    }

    /// Merges one Arrow-backed state row directly, without materializing a partial aggregate.
    pub(crate) fn merge_row(
        &mut self,
        row: &StateRow,
        mut budget: impl FnMut(usize) -> Result<()>,
    ) -> Result<()> {
        if row.fields.kind().is_histogram() {
            return self.merge_histogram_row(row, budget);
        }
        let op = crate::native::state::op_of_state(row.kind);
        if op != self.op {
            return Err(DataFusionError::Execution(format!(
                "cannot merge {:?} state into {:?}",
                op, self.op
            )));
        }
        let width = self.schema.fields.len();
        if row.fields.len() != width {
            return Err(DataFusionError::Execution(
                "aggregate state does not match the grid or fields of the merge".into(),
            ));
        }
        let grid_len = self
            .schema
            .eval_grid
            .as_ref()
            .expect("checked at construction")
            .spec()
            .len as usize;
        if row.time.len() >= 8
            && width == 1
            && matches!(op, AggregateOp::Min | AggregateOp::Max)
            && row.fields.components() == [StateComponent::Value]
            && let Some(field) = row.fields.field(0)
            && field.null_count() == 0
            && let Some(values) = row
                .fields
                .field_values(0, StateComponent::Value)
                .map_err(crate::grid_series::external)?
            && values.len() == row.time.len()
            && values.null_count() == 0
            && row.time.runs().all(|run| {
                run.position
                    .checked_add(run.len)
                    .is_some_and(|end| end <= grid_len)
            })
        {
            return self.merge_dense_extrema(row, values.values(), &mut budget);
        }
        let mut opened = None;
        for (point, position) in row.time.positions() {
            if point >= grid_len {
                return Err(DataFusionError::Execution(
                    "aggregate state does not match the grid or fields of the merge".into(),
                ));
            }
            let mut present = false;
            for field in 0..width {
                present |= row
                    .fields
                    .is_present(field, position)
                    .map_err(crate::grid_series::external)?;
            }
            if !present {
                return Err(DataFusionError::Execution(
                    "aggregate state names a position with no contribution".into(),
                ));
            }
            let (index, live) = match opened {
                Some(group) => group,
                None => {
                    let group = self.find_or_open_group(&row.metric, &mut budget)?;
                    opened = Some(group);
                    group
                }
            };
            let mut field = 0;
            let mut state_error = None;
            let states = std::iter::from_fn(|| {
                if field == width || state_error.is_some() {
                    return None;
                }
                let current = field;
                field += 1;
                match state_at(&row.fields, current, position) {
                    Ok(state) => Some(state),
                    Err(error) => {
                        state_error = Some(error);
                        None
                    }
                }
            });
            self.write_point(index, point, states, live, &mut budget)?;
            if let Some(error) = state_error {
                return Err(error);
            }
        }
        Ok(())
    }

    fn find_or_open_group(
        &mut self,
        metric: &SeriesLabels,
        budget: &mut impl FnMut(usize) -> Result<()>,
    ) -> Result<(usize, usize)> {
        budget(self.retained.saturating_add(key_workspace_bytes(metric)))?;
        let key = label_key(metric);
        let live = key_bytes(&key);
        let index = match self.group_index.get(&key).copied() {
            Some(index) => index,
            None => self.open_group(metric.clone(), key, live, budget)?,
        };
        Ok((index, live))
    }

    /// Reuses each destination block for the length of the contiguous state run inside it.
    fn merge_dense_extrema(
        &mut self,
        row: &StateRow,
        values: &[f64],
        budget: &mut impl FnMut(usize) -> Result<()>,
    ) -> Result<()> {
        if values.is_empty() {
            return Ok(());
        }
        let (index, live) = self.find_or_open_group(&row.metric, budget)?;
        let op = self.op;
        for run in row.time.runs() {
            let mut point = run.position;
            let mut input = &values[run.row..run.row + run.len];
            while !input.is_empty() {
                let offset = point % BLOCK_POINTS;
                let count = input.len().min(BLOCK_POINTS - offset);
                let block = self.point_block(index, point / BLOCK_POINTS, live, budget)?;
                let slots = &mut block[2 * offset..2 * (offset + count)];
                let (chunk, rest) = input.split_at(count);
                match op {
                    AggregateOp::Max => merge_extrema_slots::<true>(slots, chunk),
                    AggregateOp::Min => merge_extrema_slots::<false>(slots, chunk),
                    _ => unreachable!("only extrema have a dense merge"),
                }
                input = rest;
                point += count;
            }
        }
        Ok(())
    }

    /// Merges one histogram state row. A carried position may lack some fields; each carried
    /// position must have at least one.
    fn merge_histogram_row(
        &mut self,
        row: &StateRow,
        mut budget: impl FnMut(usize) -> Result<()>,
    ) -> Result<()> {
        if crate::native::state::op_of_state(row.kind) != self.op {
            return Err(DataFusionError::Execution(format!(
                "cannot merge {:?} state into {:?}",
                row.kind, self.op
            )));
        }
        let width = self.schema.fields.len();
        if row.fields.len() != width {
            return Err(DataFusionError::Execution(
                "aggregate state does not match the grid or fields of the merge".into(),
            ));
        }
        let grid_len = self
            .schema
            .eval_grid
            .as_ref()
            .expect("checked at construction")
            .spec()
            .len as usize;
        let mut opened = None;
        for (point, position) in row.time.positions() {
            if point >= grid_len {
                return Err(DataFusionError::Execution(
                    "aggregate state does not match the grid or fields of the merge".into(),
                ));
            }
            let index = match opened {
                Some(index) => index,
                None => {
                    let index = self.open_row_group(&row.metric, &mut budget)?;
                    opened = Some(index);
                    index
                }
            };
            let mut present = false;
            for field in 0..width {
                let Some(payload) = histogram_state_at(&row.fields, field, position)? else {
                    continue;
                };
                present = true;
                self.merge_payload(index, point, field, &payload, &mut budget)?;
            }
            if !present {
                return Err(DataFusionError::Execution(
                    "aggregate state names a position with no contribution".into(),
                ));
            }
        }
        Ok(())
    }

    /// The group `metric` names, opened on first sight.
    fn open_row_group(
        &mut self,
        metric: &SeriesLabels,
        budget: &mut impl FnMut(usize) -> Result<()>,
    ) -> Result<usize> {
        budget(self.retained.saturating_add(key_workspace_bytes(metric)))?;
        let key = label_key(metric);
        let live = key_bytes(&key);
        match self.group_index.get(&key).copied() {
            Some(index) => Ok(index),
            None => self.open_group(metric.clone(), key, live, budget),
        }
    }

    /// Merges one field's payload into the state of `(point, field)`, admitting what it allocates.
    fn merge_payload(
        &mut self,
        index: usize,
        point: usize,
        field: usize,
        payload: &StatePayload,
        budget: &mut impl FnMut(usize) -> Result<()>,
    ) -> Result<()> {
        let StatePayload::Histogram(payload) = payload else {
            return Err(DataFusionError::Execution(
                "a histogram state carries a numeric payload".into(),
            ));
        };
        let key = (point, field);
        let histograms = &mut self.groups[index].histograms;
        let vacant = !histograms.contains_key(&key);
        let backing = if vacant {
            histogram_backing_bytes(histograms.len() + 1)
                .saturating_sub(histogram_backing_bytes(histograms.len()))
        } else {
            0
        };
        if vacant {
            let incoming = payload.value.as_arrow().get_array_memory_size()
                + payload.compensation.as_arrow().get_array_memory_size();
            budget(
                self.retained
                    .saturating_add(size_of::<HistogramAccumulator>())
                    .saturating_add(incoming)
                    .saturating_add(backing),
            )?;
            let accumulator = HistogramAccumulator::from_payload(self.op, payload)?;
            let bytes = accumulator_bytes(&accumulator).saturating_add(backing);
            histograms.insert(key, accumulator);
            self.retained = self.retained.saturating_add(bytes);
            return Ok(());
        }
        let accumulator = histograms.get_mut(&key).expect("checked as occupied above");
        let before = accumulator_bytes(accumulator);
        // A compensation the merge allocates is charged as already held, as the fold charges it.
        let pending = accumulator.pending_compensation_bytes();
        let incoming = payload.value.as_arrow().get_array_memory_size()
            + payload.compensation.as_arrow().get_array_memory_size();
        budget(
            self.retained
                .saturating_add(before)
                .saturating_add(pending.saturating_mul(2))
                .saturating_add(incoming),
        )?;
        accumulator.merge_state(self.op, payload)?;
        self.retained = self
            .retained
            .saturating_sub(before)
            .saturating_add(accumulator_bytes(accumulator));
        Ok(())
    }

    /// Adds a group and its key, admitting the group vector and index growth first.
    fn open_group(
        &mut self,
        metric: SeriesLabels,
        key: LabelKey,
        live: usize,
        budget: &mut impl FnMut(usize) -> Result<()>,
    ) -> Result<usize> {
        let capacity = self.groups.capacity();
        let next_capacity = if self.groups.len() == capacity {
            capacity.saturating_mul(2).max(4)
        } else {
            capacity
        };
        let map_capacity = self.group_index.capacity();
        let next_map_capacity = if self.group_index.len().saturating_add(1) > map_capacity {
            next_hash_capacity(map_capacity)
        } else {
            map_capacity
        };
        let key_live = key_bytes(&key);
        let metric_live = metric_bytes(&metric);
        // A realloc keeps both buffers alive while it copies.
        budget(
            self.retained
                .saturating_add(live)
                .saturating_add(key_live)
                .saturating_add(metric_live)
                .saturating_add(if next_capacity > capacity {
                    next_capacity.saturating_mul(size_of::<Group>())
                } else {
                    0
                })
                .saturating_add(if next_map_capacity > map_capacity {
                    hash_map_backing_bytes(next_map_capacity)
                } else {
                    0
                }),
        )?;
        self.groups.try_reserve(1).map_err(|error| {
            DataFusionError::Execution(format!("cannot reserve aggregate groups: {error}"))
        })?;
        self.groups.push(Group {
            metric,
            blocks: BTreeMap::new(),
            histograms: BTreeMap::new(),
        });
        let index = self.groups.len() - 1;
        self.group_index.insert(key, index);
        self.retained = self
            .retained
            .saturating_add(
                self.groups
                    .capacity()
                    .saturating_sub(capacity)
                    .saturating_mul(size_of::<Group>()),
            )
            .saturating_add(
                hash_map_backing_bytes(self.group_index.capacity())
                    .saturating_sub(hash_map_backing_bytes(map_capacity)),
            )
            .saturating_add(metric_live)
            .saturating_add(key_live);
        Ok(index)
    }

    /// Writes one point's states, admitting a missing block before allocating it.
    fn write_point(
        &mut self,
        index: usize,
        point: usize,
        states: impl Iterator<Item = Option<AccumulatorState>>,
        live: usize,
        budget: &mut impl FnMut(usize) -> Result<()>,
    ) -> Result<()> {
        let width = self.schema.fields.len();
        let op = self.op;
        let words = op.state_words();
        let point_words = width.saturating_mul(words);
        let block = self.point_block(index, point / BLOCK_POINTS, live, budget)?;
        let offset = (point % BLOCK_POINTS) * point_words;
        for (slot, state) in block[offset..offset + point_words]
            .chunks_exact_mut(words)
            .zip(states)
        {
            if let Some(state) = state {
                FloatState::new(slot, op).merge_partial(&state);
            }
        }
        Ok(())
    }

    fn point_block(
        &mut self,
        index: usize,
        block_index: usize,
        live: usize,
        budget: &mut impl FnMut(usize) -> Result<()>,
    ) -> Result<&mut [f64]> {
        let width = self.schema.fields.len();
        let point_words = width.saturating_mul(self.op.state_words());
        let states_bytes = block_bytes(width, self.op);
        let blocks = &mut self.groups[index].blocks;
        let entries = blocks.len();
        Ok(match blocks.entry(block_index) {
            BTreeEntry::Occupied(entry) => entry.into_mut(),
            BTreeEntry::Vacant(entry) => {
                budget(
                    self.retained
                        .saturating_add(live)
                        .saturating_add(states_bytes)
                        .saturating_add(btree_backing_bytes(entries.saturating_add(1))),
                )?;
                self.retained = self
                    .retained
                    .saturating_add(states_bytes)
                    .saturating_add(btree_backing_bytes(entries.saturating_add(1)))
                    .saturating_sub(btree_backing_bytes(entries));
                entry.insert(vec![0.0; BLOCK_POINTS * point_words].into_boxed_slice())
            }
        })
    }

    /// The result of every group, in the order the groups first arrived.
    pub fn finish(self) -> Result<Vec<Series>> {
        let schema = Arc::clone(&self.schema);
        let output = finish_groups(self.schema, self.op, self.groups)?;
        grouping_labels(self.without, &schema, output)
    }

    /// [`Self::finish`], admitting the result on top of what the merge still holds.
    pub(crate) fn finish_budgeted(
        self,
        mut budget: impl FnMut(usize) -> Result<()>,
    ) -> Result<Vec<Series>> {
        let schema = Arc::clone(&self.schema);
        let retained = self.retained;
        let output =
            finish_groups_budgeted(self.schema, self.op, self.groups, retained, &mut budget)?;
        grouping_labels_budgeted(self.without, &schema, output, retained, budget)
    }
}

/// One field's histogram state at one position, or `None` if absent. An average's count and mode
/// flag default when the kind omits them.
fn histogram_state_at(
    fields: &StateFieldsBatch,
    field: usize,
    position: usize,
) -> Result<Option<StatePayload>> {
    if !fields
        .is_present(field, position)
        .map_err(crate::grid_series::external)?
    {
        return Ok(None);
    }
    let mut state = datatypes::series::aggregate_state::HistogramState {
        value: Arc::new(payload_histogram(
            fields,
            field,
            StateComponent::HistogramValue,
            position,
        )?),
        compensation: Arc::new(payload_histogram(
            fields,
            field,
            StateComponent::HistogramCompensation,
            position,
        )?),
        count: 0.0,
        incremental_mean: false,
        poisoned: false,
        incompatible_layout: false,
        custom_bounds_reconciled: false,
        counter_reset_seen: false,
        not_counter_reset_seen: false,
    };
    for &component in fields.components() {
        match component {
            StateComponent::HistogramValue | StateComponent::HistogramCompensation => {}
            StateComponent::Count => {
                state.count = payload_float(fields, field, component, position)?
            }
            StateComponent::IncrementalMean
            | StateComponent::Poisoned
            | StateComponent::IncompatibleLayout
            | StateComponent::CustomBoundsReconciled
            | StateComponent::CounterResetSeen
            | StateComponent::NotCounterResetSeen => {
                let flag = payload_bool(fields, field, component, position)?;
                match component {
                    StateComponent::IncrementalMean => state.incremental_mean = flag,
                    StateComponent::Poisoned => state.poisoned = flag,
                    StateComponent::IncompatibleLayout => state.incompatible_layout = flag,
                    StateComponent::CustomBoundsReconciled => state.custom_bounds_reconciled = flag,
                    StateComponent::CounterResetSeen => state.counter_reset_seen = flag,
                    _ => state.not_counter_reset_seen = flag,
                }
            }
            StateComponent::Value | StateComponent::Mean | StateComponent::Compensation => {
                return Err(DataFusionError::Execution(
                    "a histogram state declares a numeric component".into(),
                ));
            }
        }
    }
    Ok(Some(StatePayload::Histogram(Box::new(state))))
}

fn payload_histogram(
    fields: &StateFieldsBatch,
    field: usize,
    component: StateComponent,
    position: usize,
) -> Result<datatypes::series::histogram::HistogramBatch> {
    fields
        .field_histogram(field, component, position)
        .map_err(crate::grid_series::external)?
        .ok_or_else(missing_payload_component)
}

fn payload_float(
    fields: &StateFieldsBatch,
    field: usize,
    component: StateComponent,
    position: usize,
) -> Result<f64> {
    fields
        .field_values(field, component)
        .map_err(crate::grid_series::external)?
        .and_then(|array| (!array.is_null(position)).then(|| array.value(position)))
        .ok_or_else(missing_payload_component)
}

fn payload_bool(
    fields: &StateFieldsBatch,
    field: usize,
    component: StateComponent,
    position: usize,
) -> Result<bool> {
    fields
        .field_bool_values(field, component)
        .map_err(crate::grid_series::external)?
        .and_then(|array| (!array.is_null(position)).then(|| array.value(position)))
        .ok_or_else(missing_payload_component)
}

fn missing_payload_component() -> DataFusionError {
    DataFusionError::Execution("present aggregate state has a missing component".into())
}

/// The extrema's state is the selected value and a presence word. Equal values keep the
/// first arrival, including signed zero. A numeric value replaces a NaN.
fn merge_extrema_slots<const MAX: bool>(slots: &mut [f64], values: &[f64]) {
    let (slots, trailing) = slots.as_chunks_mut::<2>();
    debug_assert!(trailing.is_empty());
    debug_assert_eq!(slots.len(), values.len());
    for ([current, present], &value) in slots.iter_mut().zip(values) {
        let better = if MAX {
            *current < value
        } else {
            *current > value
        };
        if *present == 0.0 {
            *present = 1.0;
            *current = value;
        } else if better || current.is_nan() {
            *current = value;
        }
    }
}

/// One field's float state at one position, or `None` if absent. The caller has checked the
/// component list against the op.
fn state_at(
    fields: &StateFieldsBatch,
    field: usize,
    position: usize,
) -> Result<Option<AccumulatorState>> {
    if !fields
        .is_present(field, position)
        .map_err(crate::grid_series::external)?
    {
        return Ok(None);
    }
    let mut state = AccumulatorState::default();
    for &component in fields.components() {
        match component {
            StateComponent::IncrementalMean => {
                state.incremental_mean = fields
                    .field_bool_values(field, component)
                    .map_err(crate::grid_series::external)?
                    .and_then(|array| (!array.is_null(position)).then(|| array.value(position)))
                    .ok_or_else(|| {
                        DataFusionError::Execution(
                            "present aggregate state has a missing component".into(),
                        )
                    })?;
            }
            // `merge_row` routes histogram rows elsewhere, so these mean a malformed row.
            StateComponent::HistogramValue
            | StateComponent::HistogramCompensation
            | StateComponent::Poisoned
            | StateComponent::IncompatibleLayout
            | StateComponent::CustomBoundsReconciled
            | StateComponent::CounterResetSeen
            | StateComponent::NotCounterResetSeen => {
                return Err(DataFusionError::Execution(
                    "histogram aggregate state reached the numeric merge".into(),
                ));
            }
            _ => {
                let value = fields
                    .field_values(field, component)
                    .map_err(crate::grid_series::external)?
                    .and_then(|array| (!array.is_null(position)).then(|| array.value(position)))
                    .ok_or_else(|| {
                        DataFusionError::Execution(
                            "present aggregate state has a missing component".into(),
                        )
                    })?;
                match component {
                    StateComponent::Value => state.value = value,
                    StateComponent::Mean => state.mean = value,
                    StateComponent::Compensation => state.compensation = value,
                    StateComponent::Count => state.count = value,
                    _ => unreachable!("every other component is handled above"),
                }
            }
        }
    }
    Ok(Some(state))
}

/// The exported form of the state in `words`, or `None` if it has seen no sample. Components the
/// op does not keep stay at their defaults.
fn state_partial(words: &[f64], op: AggregateOp) -> Option<AccumulatorState> {
    state_seen(words, op).then(|| state_partial_value(words, op))
}

fn state_partial_value(words: &[f64], op: AggregateOp) -> AccumulatorState {
    match op {
        AggregateOp::Sum => AccumulatorState {
            value: words[0],
            compensation: words[1],
            ..Default::default()
        },
        AggregateOp::Avg => AccumulatorState {
            value: words[0],
            compensation: words[1],
            mean: words[2],
            incremental_mean: words[3] != 0.0,
            count: words[4],
        },
        AggregateOp::Count => AccumulatorState {
            count: words[0],
            ..Default::default()
        },
        AggregateOp::Min | AggregateOp::Max => AccumulatorState {
            value: words[0],
            ..Default::default()
        },
        AggregateOp::Group => AccumulatorState::default(),
        AggregateOp::Stddev | AggregateOp::Stdvar => AccumulatorState {
            value: words[0],
            mean: words[1],
            count: words[2],
            ..Default::default()
        },
    }
}

impl<'a> FloatState<'a> {
    /// Writes `other` into this state, for a state that has seen nothing yet.
    fn store_partial(self, other: &AccumulatorState) {
        let (op, words) = (self.op, self.words);
        match op {
            AggregateOp::Count => words[0] = other.count,
            AggregateOp::Group => words[0] = 1.0,
            AggregateOp::Min | AggregateOp::Max => {
                words[0] = other.value;
                words[1] = 1.0;
            }
            AggregateOp::Sum => {
                words[0] = other.value;
                words[1] = other.compensation;
                words[2] = 1.0;
            }
            AggregateOp::Stddev | AggregateOp::Stdvar => {
                words[0] = other.value;
                words[1] = other.mean;
                words[2] = other.count;
            }
            AggregateOp::Avg => {
                words[0] = other.value;
                words[1] = other.compensation;
                words[2] = other.mean;
                words[3] = if other.incremental_mean { 1.0 } else { 0.0 };
                words[4] = other.count;
            }
        }
    }

    fn merge_partial(self, other: &AccumulatorState) {
        if !state_seen(self.words, self.op) {
            self.store_partial(other);
            return;
        }
        let (op, words) = (self.op, self.words);
        match op {
            AggregateOp::Sum => {
                (words[0], words[1]) =
                    add_compensated((words[0], words[1]), (other.value, other.compensation));
            }
            AggregateOp::Count => words[0] += other.count,
            AggregateOp::Group => {}
            AggregateOp::Max => {
                if words[0] < other.value || words[0].is_nan() {
                    words[0] = other.value;
                }
            }
            AggregateOp::Min => {
                if words[0] > other.value || words[0].is_nan() {
                    words[0] = other.value;
                }
            }
            AggregateOp::Avg => merge_avg(words, other),
            AggregateOp::Stddev | AggregateOp::Stdvar => {
                // Chan et al.'s pairwise update. `delta * (delta * weight)` keeps the product
                // finite where it is: `delta²` alone overflows for `[0]` and `[1.5e154]`, whose
                // merged sum of squares is finite.
                let count = words[2] + other.count;
                let delta = other.mean - words[1];
                let weight = words[2] * other.count / count;
                words[1] += delta * (other.count / count);
                words[0] = words[0] + other.value + delta * (delta * weight);
                words[2] = count;
            }
        }
    }
}

/// Adds the sums while they stay finite, otherwise continues with the count-weighted mean, as the
/// serial update switches once its sum overflows.
fn merge_avg(words: &mut [f64], other: &AccumulatorState) {
    let count = words[4] + other.count;
    if words[3] == 0.0 && !other.incremental_mean {
        let (value, compensation) =
            add_compensated((words[0], words[1]), (other.value, other.compensation));
        if !value.is_infinite() {
            words[0] = value;
            words[1] = compensation;
            words[4] = count;
            return;
        }
    }
    let (mean, compensation) = mean_form(words[0], words[1], words[2], words[3] != 0.0, words[4]);
    let (other_mean, other_compensation) = mean_form(
        other.value,
        other.compensation,
        other.mean,
        other.incremental_mean,
        other.count,
    );
    let (weight, other_weight) = (words[4] / count, other.count / count);
    (words[2], words[1]) = kahan_inc(
        other_mean * other_weight,
        mean * weight,
        compensation * weight + other_compensation * other_weight,
    );
    words[3] = 1.0;
    words[4] = count;
}

/// The mean and its compensation, converting a sum as the serial update does when switching.
fn mean_form(
    value: f64,
    compensation: f64,
    mean: f64,
    incremental: bool,
    count: f64,
) -> (f64, f64) {
    if incremental {
        (mean, compensation)
    } else {
        (value / count, compensation / count)
    }
}

/// The compensated sum of two partial sums. The other compensation is a Kahan addend too: adding
/// it plainly loses precision once later partials cancel, as merging `[1e100, 1]`,
/// `[-1e100, 1e84]` and `[-1e84]` would lose the `1`.
fn add_compensated(this: (f64, f64), other: (f64, f64)) -> (f64, f64) {
    let (value, compensation) = kahan_inc(other.0, this.0, this.1);
    kahan_inc(other.1, value, compensation)
}

/// Merges `count_values` results of several partitions: series with one label set (value label
/// included) add their counts per point and field.
#[cfg(test)]
pub(crate) fn merge_count_values(
    schema: &Arc<SeriesSchema>,
    partials: impl IntoIterator<Item = Series>,
) -> Result<Vec<Series>> {
    use std::collections::hash_map::Entry;

    use datatypes::series::samples::SampleRef;

    use crate::aggregate::{Counts, count_series};
    use crate::map::validate_float_series;

    let width = schema.fields.len();
    let mut group_index: HashMap<LabelKey, usize> = HashMap::new();
    let mut groups: Counts = Vec::new();
    for series in partials {
        validate_float_series(schema, &series)?;
        let index = match group_index.entry(label_key(&series.metric)) {
            Entry::Occupied(entry) => *entry.get(),
            Entry::Vacant(entry) => {
                groups.push((series.metric.clone(), BTreeMap::new()));
                *entry.insert(groups.len() - 1)
            }
        };
        for (field_index, field) in series.fields.iter().enumerate() {
            for ((point, _), sample) in series.time.positions().zip(field.iter()) {
                if let SampleRef::Float(count) = sample {
                    groups[index]
                        .1
                        .entry(point)
                        .or_insert_with(|| vec![0.0; width])[field_index] += count;
                }
            }
        }
    }
    count_series(schema, groups)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Float64Array, ListArray, StructArray};
    use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
    use datafusion::arrow::datatypes::{DataType, Field};
    use datatypes::series::aggregate_state::{AggregateStateSchema, StateComponent};
    use datatypes::series::samples::{FieldSpec, SampleRef};
    use datatypes::series::time::{EvalGrid, GridRange, GridSpec, TimeAxis};

    fn fields_batch() -> StateFieldsBatch {
        let item_fields: datafusion::arrow::datatypes::Fields = vec![
            Field::new("value", DataType::Float64, true),
            Field::new("compensation", DataType::Float64, true),
        ]
        .into();
        let make_field =
            |values: Vec<Option<f64>>, compensation: Vec<Option<f64>>, validity: Vec<bool>| {
                let item = StructArray::new(
                    item_fields.clone(),
                    vec![
                        Arc::new(Float64Array::from(values)),
                        Arc::new(Float64Array::from(compensation)),
                    ],
                    Some(NullBuffer::from(validity)),
                );
                Arc::new(ListArray::new(
                    Arc::new(Field::new(
                        "item",
                        DataType::Struct(item_fields.clone()),
                        true,
                    )),
                    OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 3])),
                    Arc::new(item),
                    None,
                ))
            };
        let field_a = make_field(
            vec![Some(2.), Some(3.), Some(4.)],
            vec![Some(0.), Some(0.), Some(0.)],
            vec![true, true, true],
        );
        let field_b = make_field(
            vec![Some(5.), None, Some(7.)],
            vec![Some(0.), None, Some(0.)],
            vec![true, false, true],
        );
        let outer_fields = vec![
            Field::new("a", field_a.data_type().clone(), false),
            Field::new("b", field_b.data_type().clone(), false),
        ]
        .into();
        let outer = StructArray::new(outer_fields, vec![field_a, field_b], None);
        let schema = AggregateStateSchema::try_new(
            AggregateStateKind::Sum,
            vec![StateComponent::Value, StateComponent::Compensation],
        )
        .unwrap();
        StateFieldsBatch::try_from_arrow(outer, &schema).unwrap()
    }

    fn schema() -> Arc<SeriesSchema> {
        Arc::new(SeriesSchema {
            fields: vec![
                FieldSpec { name: "a".into() },
                FieldSpec { name: "b".into() },
            ]
            .into(),
            eval_grid: Some(Arc::new(
                EvalGrid::try_new(GridSpec::try_new(0, 1, 3).unwrap()).unwrap(),
            )),
        })
    }

    #[test]
    fn dense_extrema_merge_matches_scalar_across_block_edges() {
        let grid = Arc::new(EvalGrid::try_new(GridSpec::try_new(0, 1, 160).unwrap()).unwrap());
        let schema = Arc::new(SeriesSchema {
            fields: vec![FieldSpec {
                name: "value".into(),
            }]
            .into(),
            eval_grid: Some(grid.clone()),
        });
        let inputs = [
            (
                vec![GridSpan::new(61, 5), GridSpan::new(126, 4)],
                vec![
                    -0.0,
                    f64::NAN,
                    5.0,
                    6.0,
                    -7.0,
                    8.0,
                    9.0,
                    10.0,
                    f64::INFINITY,
                ],
            ),
            (
                vec![GridSpan::new(62, 5), GridSpan::new(127, 3)],
                vec![
                    1.0,
                    -0.0,
                    f64::NAN,
                    -9.0,
                    3.0,
                    11.0,
                    f64::NEG_INFINITY,
                    12.0,
                ],
            ),
            (vec![GridSpan::new(61, 2)], vec![0.0, f64::NAN]),
        ];
        for (kind, op) in [
            (AggregateStateKind::Min, AggregateOp::Min),
            (AggregateStateKind::Max, AggregateOp::Max),
        ] {
            let wire = AggregateStateSchema::try_new(kind, vec![StateComponent::Value]).unwrap();
            let metric = SeriesLabels::try_new(Some("m".into()), vec![]).unwrap();
            let mut scalar = FloatMerger::try_new(&schema, op, Grouping::By(&[])).unwrap();
            let mut candidate = FloatMerger::try_new(&schema, op, Grouping::By(&[])).unwrap();
            let mut budget = |_| Ok(());
            for (spans, values) in &inputs {
                let time = TimeAxis::from_grid_spans(grid.clone(), spans.clone()).unwrap();
                let fields = vec![Field::new("value", DataType::Float64, true)].into();
                let items = StructArray::new(
                    fields,
                    vec![Arc::new(Float64Array::from(values.clone()))],
                    None,
                );
                let list = ListArray::new(
                    Arc::new(Field::new("item", items.data_type().clone(), true)),
                    OffsetBuffer::new(ScalarBuffer::from(vec![0, values.len() as i32])),
                    Arc::new(items),
                    None,
                );
                let fields = vec![Field::new("value", list.data_type().clone(), false)].into();
                let batch = StructArray::new(fields, vec![Arc::new(list)], None);
                let row = StateRow {
                    metric: metric.clone(),
                    time,
                    fields: StateFieldsBatch::try_from_arrow(batch, &wire).unwrap(),
                    kind,
                };
                candidate.merge_row(&row, &mut budget).unwrap();
                let (index, live) = scalar.find_or_open_group(&metric, &mut budget).unwrap();
                for (point, position) in row.time.positions() {
                    let state = AccumulatorState {
                        value: values[position],
                        ..Default::default()
                    };
                    scalar
                        .write_point(
                            index,
                            point,
                            std::iter::once(Some(state)),
                            live,
                            &mut budget,
                        )
                        .unwrap();
                }
            }
            let collect = |merger: FloatMerger| {
                let groups = merger.finish().unwrap();
                let [series] = groups.as_slice() else {
                    panic!("expected one completed group")
                };
                series
                    .time
                    .positions()
                    .zip(series.fields.get(0).unwrap().iter())
                    .map(|((point, _), sample)| {
                        let SampleRef::Float(value) = sample else {
                            panic!("expected a float at {point}")
                        };
                        (point, value.to_bits())
                    })
                    .collect::<Vec<_>>()
            };
            assert_eq!(collect(candidate), collect(scalar), "{kind:?}");
        }
    }

    /// The row's two fields carry different present states, so a hole in one of them is a hole in
    /// that field only: it stays absent rather than becoming a zero the sum would count.
    #[test]
    fn merge_row_keeps_a_field_hole_absent() {
        let schema = schema();
        let row = StateRow {
            metric: SeriesLabels::try_new(Some("m".into()), Vec::new()).unwrap(),
            time: TimeAxis::Grid(
                GridRange::try_new(schema.eval_grid.clone().unwrap(), 0, 3).unwrap(),
            ),
            fields: fields_batch(),
            kind: AggregateStateKind::Sum,
        };
        let mut merger =
            FloatMerger::try_new(&schema, AggregateOp::Sum, Grouping::By(&[])).unwrap();
        merger.merge_row(&row, |_| Ok(())).unwrap();
        let merged = merger.finish().unwrap();
        assert_eq!(merged.len(), 1, "one group, one series");
        let values = |field: usize| {
            merged[0]
                .fields
                .get(field)
                .expect("the fixture has two fields")
                .iter()
                .map(|sample| match sample {
                    SampleRef::Float(value) => Some(value),
                    _ => None,
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(values(0), [Some(2.0), Some(3.0), Some(4.0)]);
        assert_eq!(values(1), [Some(5.0), None, Some(7.0)]);
    }
}
