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

//! Binding between a table-scan position and the sequences it must read after.
//!
//! A [`ScanSequenceBinding`] is a transparent, single-child logical node
//! wrapping exactly one [`TableScan`]. It carries the query-local [`ScanId`] of
//! that scan position plus the per-region sequence bounds ([`RegionSeqs`]) the
//! scan must honour, so that a distributed sub-plan can be decoded back into
//! the same scan position and read the identical rows.
//!
//! The node lives next to [`MergeScanLogicalPlan`](crate::logical_plan::MergeScanLogicalPlan)
//! so the Substrait serializer can encode and decode it without depending on
//! the query crate. The in-process lifecycle (numbering scan positions, binding
//! their bounds, lowering them back into the scan) stays in the query crate.

use std::collections::{BTreeMap, HashSet};
use std::fmt::{Formatter, Result as FmtResult};
use std::sync::Arc;

use datafusion_common::{DFSchemaRef, Result as DfResult, plan_err};
use datafusion_expr::logical_plan::TableScan;
use datafusion_expr::{Expr, Extension, LogicalPlan, UserDefinedLogicalNodeCore};

/// Identifies one table-scan position inside a single logical plan.
///
/// Ids are assigned per plan, following a fixed post-order walk from `0`, so one
/// id never refers to two different scan positions, and two positions that share
/// the same table provider still get different ids.
pub type ScanId = u32;

/// Sequence bounds keyed by region id. Missing required entries fail at lowering.
pub type RegionSeqs = BTreeMap<u64, u64>;

/// Binds a table-scan position to an exact per-region range.
///
/// The node has exactly one child and its output schema is the child's schema.
/// It is transparent: it does not filter, reorder, or project rows. That is why
/// [`ScanSequenceBinding::prevent_predicate_push_down_columns`] returns an empty
/// set and [`ScanSequenceBinding::necessary_children_exprs`] passes the parent's
/// column requirements through to the wrapped [`TableScan`]. Without those two
/// overrides the default [`UserDefinedLogicalNodeCore`] implementations would
/// keep the scan on a full-column, unfiltered read.
///
/// Equality and hashing cover [`ScanSequenceBinding::scan_id`],
/// both bounds and the child plan, so two bindings that read different
/// ranges are never treated as the same node by
/// plan-level rewriting or deduplication.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
pub struct ScanSequenceBinding {
    scan_id: ScanId,
    after_seqs: RegionSeqs,
    upper_seqs: Option<RegionSeqs>,
    /// The wrapped plan node, normally the [`TableScan`] this binding belongs to.
    ///
    /// It is a [`LogicalPlan`], not a [`TableScan`], because
    /// [`UserDefinedLogicalNodeCore::inputs`] has to hand out a `&LogicalPlan`,
    /// and because rewriting passes may hand over a transient plan on top of the
    /// scan: filter push-down first wraps the scan in a
    /// [`LogicalPlan::Filter`](datafusion_expr::logical_plan::Filter) and only
    /// the next rewrite step moves that predicate into [`TableScan`]'s filters.
    ///
    /// [`ScanSequenceBinding::try_new`] is the constructor that enforces the
    /// wrapped node being a [`TableScan`].
    input: LogicalPlan,
}

impl ScanSequenceBinding {
    /// Name of the plan node, as shown in explain output.
    ///
    /// It is also the Substrait extension name of a binding without explicit
    /// upper bounds.
    pub fn name() -> &'static str {
        "ScanSequenceBinding"
    }

    /// Substrait extension name of a binding with explicit upper bounds.
    ///
    /// Older peers must reject this extension rather than ignore a tighter
    /// bound, so a binding that carries upper bounds never uses [`Self::name`].
    pub const RANGE_NAME: &'static str = "ScanSequenceRangeBinding";

    /// Creates a binding over `input` with the given sequence bounds.
    pub fn new(scan_id: ScanId, after_seqs: RegionSeqs, input: TableScan) -> Self {
        Self {
            scan_id,
            upper_seqs: None,
            after_seqs,
            input: LogicalPlan::TableScan(input),
        }
    }

    /// Creates a binding over `input`, requiring `input` to be a [`TableScan`].
    ///
    /// Returns an error when `input` is not a [`LogicalPlan::TableScan`]: only a
    /// scan is something a distributed sub-plan can be decoded into.
    pub fn try_new(scan_id: ScanId, after_seqs: RegionSeqs, input: LogicalPlan) -> DfResult<Self> {
        if !matches!(input, LogicalPlan::TableScan(_)) {
            return plan_err!(
                "{} requires a TableScan input, got: {}",
                Self::name(),
                input.display_indent()
            );
        }

        Ok(Self {
            scan_id,
            upper_seqs: None,
            after_seqs,
            input,
        })
    }

    /// Returns the id of this scan position.
    pub fn scan_id(&self) -> ScanId {
        self.scan_id
    }

    /// Returns the per-region sequence bounds; empty when not bound yet.
    pub fn after_seqs(&self) -> &RegionSeqs {
        &self.after_seqs
    }

    /// Returns the wrapped plan node, normally a [`LogicalPlan::TableScan`].
    pub fn input(&self) -> &LogicalPlan {
        &self.input
    }

    /// Returns the wrapped [`TableScan`], or `None` while a rewrite pass holds a
    /// transient plan (such as a pushed-down filter) on top of the scan.
    pub fn table_scan(&self) -> Option<&TableScan> {
        match &self.input {
            LogicalPlan::TableScan(scan) => Some(scan),
            _ => None,
        }
    }

    /// Wraps this binding into a [`LogicalPlan::Extension`] node.
    pub fn into_logical_plan(self) -> LogicalPlan {
        LogicalPlan::Extension(Extension {
            node: Arc::new(self),
        })
    }

    /// Explicit inclusive bounds, or the query snapshot when absent.
    pub fn upper_seqs(&self) -> Option<&RegionSeqs> {
        self.upper_seqs.as_ref()
    }

    /// Restricts this scan to the supplied inclusive upper bounds.
    pub fn with_upper_seqs(self, upper_seqs: RegionSeqs) -> Self {
        Self {
            upper_seqs: Some(upper_seqs),
            ..self
        }
    }

    /// Replaces both bounds while keeping the scan position and the wrapped plan.
    pub fn with_bounds(self, after_seqs: RegionSeqs, upper_seqs: Option<RegionSeqs>) -> Self {
        Self {
            after_seqs,
            upper_seqs,
            ..self
        }
    }

    /// Renders [`ScanSequenceBinding::after_seqs`] for explain output.
    fn fmt_after_seqs(&self) -> String {
        if self.after_seqs.is_empty() {
            return "unbound".to_string();
        }

        let seqs = self
            .after_seqs
            .iter()
            .map(|(region_id, seq)| format!("{region_id}:{seq}"))
            .collect::<Vec<_>>()
            .join(",");

        format!("{{{seqs}}}")
    }
}

impl UserDefinedLogicalNodeCore for ScanSequenceBinding {
    fn name(&self) -> &str {
        // Older peers must reject this extension rather than ignore a tighter bound.
        if self.upper_seqs.is_some() {
            Self::RANGE_NAME
        } else {
            Self::name()
        }
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        self.input.schema()
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    /// The node does not change rows, so every predicate may be pushed below it.
    fn prevent_predicate_push_down_columns(&self) -> HashSet<String> {
        HashSet::new()
    }

    /// The node's schema is the child's schema, so the child needs exactly the
    /// columns the parent asked for.
    fn necessary_children_exprs(&self, output_columns: &[usize]) -> Option<Vec<Vec<usize>>> {
        Some(vec![output_columns.to_vec()])
    }

    fn fmt_for_explain(&self, f: &mut Formatter) -> FmtResult {
        write!(
            f,
            "{}: scan_id={}, after_seqs={}",
            Self::name(),
            self.scan_id,
            self.fmt_after_seqs()
        )?;

        if let Some(upper) = &self.upper_seqs {
            write!(f, ", upper_seqs={upper:?}")?;
        }
        if let Some(scan) = self.table_scan() {
            write!(f, ", source={}", scan.table_name)?;
        }

        Ok(())
    }

    /// Rebuilds the binding with new inputs while keeping `scan_id` and
    /// `after_seqs`: the binding describes a scan position, not the current plan
    /// shape on top of it.
    ///
    /// The new input is not required to be a [`TableScan`] because rewriting
    /// passes hand over intermediate plans (see [`ScanSequenceBinding`]'s `input`
    /// field); the binding only stops being explainable as a scan while such a
    /// plan sits on top of it.
    fn with_exprs_and_inputs(
        &self,
        _exprs: Vec<Expr>,
        mut inputs: Vec<LogicalPlan>,
    ) -> DfResult<Self> {
        if inputs.len() != 1 {
            return plan_err!(
                "{} expects exactly one input, got {}",
                Self::name(),
                inputs.len()
            );
        }

        Ok(Self {
            scan_id: self.scan_id,
            after_seqs: self.after_seqs.clone(),
            upper_seqs: self.upper_seqs.clone(),
            input: inputs.pop().unwrap(),
        })
    }
}
