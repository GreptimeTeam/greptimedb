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

use std::fmt::{self, Write as _};
use std::sync::Arc;

use datafusion::config::ConfigOptions;
use datafusion::physical_expr::ScalarFunctionExpr;
use datafusion::physical_expr::expressions::{DynamicFilterPhysicalExpr, Literal};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{DataFusionError, Result, ScalarValue, internal_err};
use datafusion_expr::{Expr, Volatility};
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::scalar_subquery::ScalarSubqueryExpr;
use prost::Message;
use sha2::{Digest, Sha256};
use table::table::scan::RegionScanExec;

/// SHA-256 of everything that decides the partial states other than the slice bounds and
/// the data. Cache hits trust it without comparing the source, so it must resist
/// collisions; it also keeps keys a fixed size however large the plan is.
pub(super) type PlanDigest = [u8; 32];

struct DigestWriter(Sha256);

impl fmt::Write for DigestWriter {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        self.0.update(s.as_bytes());
        Ok(())
    }
}

/// The expressions the aggregation and the operators between it and the scan evaluate.
pub(super) fn plan_exprs(agg: &AggregateExec) -> Vec<Arc<dyn PhysicalExpr>> {
    let mut exprs: Vec<Arc<dyn PhysicalExpr>> = agg
        .group_expr()
        .expr()
        .iter()
        .map(|(e, _)| e.clone())
        .collect();
    for aggr in agg.aggr_expr() {
        exprs.extend(aggr.expressions());
        exprs.extend(aggr.order_bys().iter().map(|s| s.expr.clone()));
    }
    exprs.extend(agg.filter_expr().iter().flatten().cloned());
    let mut node = agg.input().clone();
    loop {
        if let Some(filter) = node.downcast_ref::<FilterExec>() {
            exprs.push(filter.predicate().clone());
        } else if let Some(projection) = node.downcast_ref::<ProjectionExec>() {
            exprs.extend(projection.expr().iter().map(|p| p.expr.clone()));
        }
        let Some(child) = node.children().first().map(|c| (*c).clone()) else {
            break;
        };
        node = child;
    }
    exprs
}

/// Returns true if an expression of the plan can return different values in later
/// queries for the same input, which a cached state would not reflect. Calls that the
/// planner folded into literals, such as `now()`, are compared by value in the key.
/// Scalar subqueries and dynamic filters, which a FilterExec absorbs when its input does
/// not take them, get their values only at execution, so the key cannot hold them.
pub(super) fn has_non_immutable_expr(agg: &AggregateExec, exprs: &[Arc<dyn PhysicalExpr>]) -> bool {
    if agg
        .aggr_expr()
        .iter()
        .any(|aggr| aggr.fun().signature().volatility != Volatility::Immutable)
    {
        return true;
    }
    exprs.iter().any(|expr| {
        expr.exists(|e| {
            Ok(e.is::<ScalarSubqueryExpr>()
                || e.is::<DynamicFilterPhysicalExpr>()
                || e.downcast_ref::<ScalarFunctionExpr>()
                    .is_some_and(|f| f.fun().signature().volatility != Volatility::Immutable))
        })
        .unwrap_or(true)
    })
}

/// Describes everything that decides the partial states apart from the slice bounds and
/// the scanned data.
///
/// Debug output is used because the physical expressions implement neither a stable
/// serialization nor an equality that covers all their fields (`AggregateFunctionExpr`
/// ignores `DISTINCT` and the ordering). `ScalarFunctionExpr` leaves its config out of
/// Debug, so the session config is appended. Debug renders string and nested literals
/// ambiguously (`['a, b']` and `['a', 'b']` both print as `List([a, b])`), so literals
/// are appended in their protobuf encoding. Returns `None` if a literal has none.
pub(super) fn plan_identity(
    agg: &AggregateExec,
    exprs: &[Arc<dyn PhysicalExpr>],
    scan: &RegionScanExec,
    implied: &[usize],
    ts_name: &str,
    width: i64,
    config: &ConfigOptions,
) -> Result<Option<PlanDigest>> {
    let mut s = DigestWriter(Sha256::new());
    write_operators(&mut s, agg, scan, ts_name, width)?;
    if !write_expr_literals(&mut s, exprs)? || !write_scan(&mut s, scan, implied)? {
        return Ok(None);
    }
    write_config(&mut s, config)?;
    Ok(Some(s.0.finalize().into()))
}

fn fmt_err(e: fmt::Error) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}

/// Writes the aggregation and the operators between it and the scan.
fn write_operators(
    s: &mut DigestWriter,
    agg: &AggregateExec,
    scan: &RegionScanExec,
    ts_name: &str,
    width: i64,
) -> Result<()> {
    writeln!(
        s,
        "region={} ts={ts_name} width={width}",
        scan.scanner_metadata().region_id
    )
    .map_err(fmt_err)?;
    writeln!(
        s,
        "group={:?}\naggr={:?}\nfilter={:?}",
        agg.group_expr(),
        agg.aggr_expr(),
        agg.filter_expr()
    )
    .map_err(fmt_err)?;
    let mut node = agg.input().clone();
    loop {
        if let Some(filter) = node.downcast_ref::<FilterExec>() {
            writeln!(
                s,
                "filter={:?} {:?}",
                filter.predicate(),
                filter.projection()
            )
            .map_err(fmt_err)?;
        } else if let Some(projection) = node.downcast_ref::<ProjectionExec>() {
            writeln!(s, "projection={:?}", projection.expr()).map_err(fmt_err)?;
        } else if node.is::<CooperativeExec>() {
            writeln!(s, "coop").map_err(fmt_err)?;
        } else if node.is::<RegionScanExec>() {
            break;
        } else {
            return internal_err!(
                "unexpected operator {} below a sliced aggregate",
                node.name()
            );
        }
        let Some(child) = node.children().first().map(|c| (*c).clone()) else {
            break;
        };
        node = child;
    }
    Ok(())
}

/// Writes the literals of the plan expressions; returns false if one cannot be encoded.
fn write_expr_literals(s: &mut DigestWriter, exprs: &[Arc<dyn PhysicalExpr>]) -> Result<bool> {
    for expr in exprs {
        let mut literals = Vec::new();
        expr.apply(|e| {
            if let Some(literal) = e.downcast_ref::<Literal>() {
                literals.push(literal.value().clone());
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        if !write_literals(s, &literals) {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Writes the scan request apart from the `implied` time filters, and the scan schema;
/// returns false if a filter literal cannot be encoded.
fn write_scan(s: &mut DigestWriter, scan: &RegionScanExec, implied: &[usize]) -> Result<bool> {
    let request = scan.request();
    let mut filters = Vec::new();
    for (i, filter) in request.filters.iter().enumerate() {
        if implied.contains(&i) {
            continue;
        }
        let mut literals = Vec::new();
        filter.apply(|e| {
            if let Expr::Literal(value, _) = e {
                literals.push(value.clone());
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        let mut encoded = format!("{filter:?}");
        if !write_literals(&mut encoded, &literals) {
            return Ok(false);
        }
        filters.push(encoded);
    }
    filters.sort_unstable();
    let mut json_hints: Vec<String> = request
        .json_type_hint
        .iter()
        .map(|(k, v)| format!("{k}:{v:?}"))
        .collect();
    json_hints.sort_unstable();
    writeln!(
        s,
        "scan projection={:?} filters={filters:?} json={json_hints:?}",
        request.projection
    )
    .map_err(fmt_err)?;
    for field in scan.schema().fields() {
        writeln!(
            s,
            "field {}:{}:{}",
            field.name(),
            field.data_type(),
            field.is_nullable()
        )
        .map_err(fmt_err)?;
    }
    Ok(true)
}

fn write_config(s: &mut DigestWriter, config: &ConfigOptions) -> Result<()> {
    let mut entries: Vec<_> = config
        .entries()
        .into_iter()
        .map(|e| format!("{}={:?}", e.key, e.value))
        .collect();
    entries.sort_unstable();
    for entry in entries {
        writeln!(s, "{entry}").map_err(fmt_err)?;
    }
    Ok(())
}

/// Appends the protobuf encoding of each literal, or returns false if one cannot be
/// encoded.
fn write_literals(s: &mut impl fmt::Write, literals: &[ScalarValue]) -> bool {
    for literal in literals {
        let Ok(encoded) = datafusion_proto::protobuf::ScalarValue::try_from(literal) else {
            return false;
        };
        let _ = s.write_str("\nliteral=");
        for byte in encoded.encode_to_vec() {
            let _ = write!(s, "{byte:02x}");
        }
    }
    true
}
