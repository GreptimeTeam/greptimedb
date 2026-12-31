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

use std::any::Any;
use std::sync::Arc;

use common_query::request::{
    DynFilterPayload, INITIAL_REMOTE_DYN_FILTER_REGISTRATIONS_EXTENSION_KEY, InitialDynFilterReg,
    InitialDynFilterRegs, InitialDynFilterSnapshot, REMOTE_DYN_FILTER_PAYLOAD_MAX_BYTES,
    is_dyn_filter_payload_too_large, is_dyn_filter_unsupported,
};
use datafusion::physical_plan::filter_pushdown::PushedDown;
use datafusion_common::Result;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_expr::ColumnarValue;
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::expressions::{Column, DynamicFilterPhysicalExpr, Literal, lit};
use datafusion_physical_expr::scalar_subquery::ScalarSubqueryExpr;
use datafusion_physical_expr::utils::collect_columns;
use session::context::{QueryContext, QueryContextRef};
use store_api::storage::RegionId;

use crate::dist_plan::filter_id::build_remote_dyn_filter_id;
use crate::dist_plan::{
    FilterId, QueryDynFilterRegistry, RemoteDynFilterProducerId, Subscriber, SubscriberRegistration,
};
use crate::metrics::REMOTE_DYN_FILTER_ENCODE_TOTAL;
use crate::region_query::RegionQueryTarget;

#[derive(Debug, Clone)]
pub(crate) struct CapturedDynFilter {
    filter_id: FilterId,
    initial_registration: InitialDynFilterReg,
    pub(crate) alive_dyn_filter: Arc<DynamicFilterPhysicalExpr>,
    /// A parent filter that references uncorrelated scalar subqueries. Its value is only
    /// known once `ScalarSubqueryExec` has run the subqueries, so `alive_dyn_filter`
    /// starts as `true` and is replaced by the resolved filter before regions are queried.
    // TODO(discord9): temporary bridge. DataFusion fills the scalar subquery results in
    // `ScalarSubqueryExec` but does not expose predicates using them as
    // `DynamicFilterPhysicalExpr`, so we keep the predicate and bind it ourselves. Once
    // upstream does and the pinned DataFusion includes it, remove this field and the
    // scalar subquery capture/resolve path in favor of the regular dyn filter capture.
    // Keep the per-phase bookkeeping in `MergeScanExec`.
    scalar_subquery_filter: Option<Arc<dyn PhysicalExpr>>,
}

#[derive(Debug, Clone)]
pub(crate) struct RemoteDynFilterPushdown {
    pub(crate) captured_dyn_filters: Vec<CapturedDynFilter>,
    /// Preflight result per parent filter.
    pub(crate) pushed_down: Vec<PushedDown>,
}

/// Captures `parent_filters` as remote dyn filters. `accepted` holds filters captured by
/// another pushdown phase; they are sent in the same request, so the initial registration
/// budget is checked against both and they are kept if the new filters do not fit.
pub(crate) fn capture_remote_dyn_filters_for_pushdown(
    remote_dyn_filter_producer_id: RemoteDynFilterProducerId,
    first_producer_local_ordinal: usize,
    accepted: &[CapturedDynFilter],
    parent_filters: Vec<Arc<dyn datafusion::physical_plan::PhysicalExpr>>,
) -> RemoteDynFilterPushdown {
    let mut pushed_down = Vec::with_capacity(parent_filters.len());
    let mut captured_dyn_filters = Vec::new();

    for (index, filter) in parent_filters.into_iter().enumerate() {
        let producer_local_ordinal = first_producer_local_ordinal + index;
        let captured = if let Some(alive_dyn_filter) = downcast_dynamic_filter(filter.clone()) {
            build_captured_dyn_filter(
                remote_dyn_filter_producer_id,
                producer_local_ordinal,
                alive_dyn_filter,
            )
            .map(pushdown_for_captured_filter)
        } else if is_scalar_subquery_filter(&filter) {
            // The filter is only forwarded to regions for pruning; the parent keeps
            // evaluating it, so report it as not pushed down.
            build_scalar_subquery_dyn_filter(
                remote_dyn_filter_producer_id,
                producer_local_ordinal,
                filter,
            )
            .map(|captured| (captured, PushedDown::No))
        } else {
            pushed_down.push(PushedDown::No);
            continue;
        };

        match captured {
            Ok((captured_dyn_filter, pushdown)) => {
                pushed_down.push(pushdown);
                captured_dyn_filters.push(captured_dyn_filter);
            }
            Err(error) => {
                common_telemetry::warn!(error; "Remote dyn filter is not pushed down because initial registration cannot be built");
                pushed_down.push(PushedDown::No);
            }
        }
    }

    let combined = accepted
        .iter()
        .chain(&captured_dyn_filters)
        .cloned()
        .collect::<Vec<_>>();
    if let Err(error) = validate_initial_registrations_for_pushdown(&combined) {
        common_telemetry::warn!(error; "Remote dyn filters are not pushed down because initial registrations are invalid");
        return RemoteDynFilterPushdown {
            captured_dyn_filters: Vec::new(),
            pushed_down: vec![PushedDown::No; pushed_down.len()],
        };
    }

    RemoteDynFilterPushdown {
        captured_dyn_filters,
        pushed_down,
    }
}

/// A captured filter is only reported as pushed down when its initial snapshot could be
/// shipped.
///
/// An unsupported (or oversized) snapshot is never rewritten to `true`, so a region
/// receives **no initial predicate** from the initial registration. The registration
/// itself is still sent - filter id plus children - and the receiver installs a `true`
/// placeholder for it, which is why the region is not filtered yet but the later updates
/// already have somewhere to land. The parent must therefore keep evaluating the filter
/// itself, which is what [`PushedDown::No`] tells DataFusion.
fn pushdown_for_captured_filter(captured: CapturedDynFilter) -> (CapturedDynFilter, PushedDown) {
    let pushed_down = if captured.initial_registration.initial_snapshot.is_some() {
        PushedDown::Yes
    } else {
        PushedDown::No
    };

    (captured, pushed_down)
}

/// Returns true if `filter` references at least one scalar subquery and is otherwise
/// built only from columns and literals, so it becomes a plain predicate once the
/// subqueries are resolved.
///
/// Transport can drop whole conjuncts or relax positive CASE branches, but it
/// cannot replace an IN list inside a comparison such as `(host IN (...)) = false`.
/// The parent retains the exact predicate even when a pruning hint is captured.
fn is_scalar_subquery_filter(filter: &Arc<dyn PhysicalExpr>) -> bool {
    let mut has_scalar_subquery = false;
    let mut supported = true;
    let _ = filter.apply(|expr| {
        if expr.is::<ScalarSubqueryExpr>() {
            has_scalar_subquery = true;
        } else if expr.children().is_empty() && !expr.is::<Column>() && !expr.is::<Literal>() {
            supported = false;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    has_scalar_subquery && supported
}

fn build_scalar_subquery_dyn_filter(
    remote_dyn_filter_producer_id: RemoteDynFilterProducerId,
    producer_local_ordinal: usize,
    filter: Arc<dyn PhysicalExpr>,
) -> Result<CapturedDynFilter> {
    let mut columns = collect_columns(&filter).into_iter().collect::<Vec<_>>();
    columns.sort_by_key(|column| column.index());
    let children = columns
        .into_iter()
        .map(|column| Arc::new(column) as Arc<dyn PhysicalExpr>)
        .collect();
    let alive_dyn_filter = Arc::new(DynamicFilterPhysicalExpr::new(children, lit(true)));
    let mut captured = build_captured_dyn_filter(
        remote_dyn_filter_producer_id,
        producer_local_ordinal,
        alive_dyn_filter,
    )?;
    captured.scalar_subquery_filter = Some(filter);
    Ok(captured)
}

/// Replaces the scalar subqueries in captured filters with their results.
///
/// `ScalarSubqueryExec` runs its subqueries before executing its input, so the results
/// are available when `MergeScanExec` is executed. This runs on every execution because
/// `ScalarSubqueryExec::reset_state` clears the results for re-execution. A filter whose
/// subqueries are unresolved falls back to `true`, which only disables pruning.
pub(crate) fn resolve_scalar_subquery_dyn_filters(captured_dyn_filters: &[CapturedDynFilter]) {
    for captured in captured_dyn_filters {
        let Some(filter) = &captured.scalar_subquery_filter else {
            continue;
        };
        let resolved = replace_scalar_subqueries(filter).unwrap_or_else(|error| {
            common_telemetry::debug!(
                "Scalar subquery filter {} is not forwarded to regions: {}",
                filter,
                error
            );
            lit(true)
        });
        if captured
            .alive_dyn_filter
            .current()
            .is_ok_and(|current| current.as_ref() == resolved.as_ref())
        {
            continue;
        }
        if let Err(error) = captured.alive_dyn_filter.update(resolved) {
            common_telemetry::warn!(error; "Failed to update scalar subquery remote dyn filter");
        }
    }
}

fn replace_scalar_subqueries(filter: &Arc<dyn PhysicalExpr>) -> Result<Arc<dyn PhysicalExpr>> {
    let empty_batch =
        arrow::record_batch::RecordBatch::new_empty(Arc::new(arrow_schema::Schema::empty()));
    filter
        .clone()
        .transform_up(|expr| {
            if !expr.is::<ScalarSubqueryExpr>() {
                return Ok(Transformed::no(expr));
            }
            // Fails if the subquery has not been executed yet.
            match expr.evaluate(&empty_batch)? {
                ColumnarValue::Scalar(value) => Ok(Transformed::yes(lit(value))),
                ColumnarValue::Array(_) => Err(datafusion_common::DataFusionError::Internal(
                    "scalar subquery evaluated to an array".to_string(),
                )),
            }
        })
        .map(|transformed| transformed.data)
}

fn downcast_dynamic_filter(
    expr: Arc<dyn datafusion::physical_plan::PhysicalExpr>,
) -> Option<Arc<DynamicFilterPhysicalExpr>> {
    (expr as Arc<dyn Any + Send + Sync + 'static>)
        .downcast::<DynamicFilterPhysicalExpr>()
        .ok()
}

pub(crate) fn register_remote_dyn_filters(
    registry: &QueryDynFilterRegistry,
    captured_dyn_filters: &[CapturedDynFilter],
) {
    for captured_dyn_filter in captured_dyn_filters {
        let _ = registry.register_remote_dyn_filter(
            captured_dyn_filter.filter_id.clone(),
            captured_dyn_filter.alive_dyn_filter.clone(),
        );
    }
}

pub(crate) fn register_dyn_filter_subscribers_for_region(
    registry: &QueryDynFilterRegistry,
    region_id: RegionId,
    target: RegionQueryTarget,
    captured_dyn_filters: &[CapturedDynFilter],
) -> Vec<(FilterId, Subscriber)> {
    let mut added = Vec::new();
    for captured_dyn_filter in captured_dyn_filters {
        let subscriber = Subscriber::new(region_id, target.clone());
        let registration =
            registry.register_subscriber(&captured_dyn_filter.filter_id, subscriber.clone());
        match registration {
            SubscriberRegistration::Added => {
                added.push((captured_dyn_filter.filter_id.clone(), subscriber))
            }
            SubscriberRegistration::Duplicate => {}
            SubscriberRegistration::MissingFilter => {
                common_telemetry::warn!(
                    "Remote dynamic filter {} missing when registering subscriber for region {} at target {:?}",
                    captured_dyn_filter.filter_id,
                    region_id,
                    target
                );
            }
        }
    }
    added
}

fn build_captured_dyn_filter(
    remote_dyn_filter_producer_id: RemoteDynFilterProducerId,
    producer_local_ordinal: usize,
    alive_dyn_filter: Arc<DynamicFilterPhysicalExpr>,
) -> Result<CapturedDynFilter> {
    let children = alive_dyn_filter
        .children()
        .into_iter()
        .cloned()
        .collect::<Vec<_>>();
    let filter_id = build_remote_dyn_filter_id(
        remote_dyn_filter_producer_id,
        producer_local_ordinal,
        &children,
    )?;
    let initial_registration =
        InitialDynFilterReg::from_filter_id_and_children(filter_id.to_string(), &children)?;

    Ok(CapturedDynFilter {
        filter_id,
        initial_registration: attach_initial_snapshot(initial_registration, &alive_dyn_filter),
        alive_dyn_filter,
        scalar_subquery_filter: None,
    })
}

fn validate_initial_registrations_for_pushdown(
    captured_dyn_filters: &[CapturedDynFilter],
) -> std::result::Result<(), String> {
    let regs = build_initial_dyn_filter_regs_for_region(captured_dyn_filters);
    regs.validate_default_bounds()?;
    regs.to_extension_value()
        .map_err(|error| error.to_string())?;
    Ok(())
}

fn attach_initial_snapshot(
    mut registration: InitialDynFilterReg,
    alive_dyn_filter: &DynamicFilterPhysicalExpr,
) -> InitialDynFilterReg {
    // A failed refresh must clear the old predicate, which may now be too narrow.
    registration.initial_snapshot = initial_snapshot(alive_dyn_filter);
    registration
}

/// Initial snapshot of a captured filter, or `None` when regions must not be filtered yet.
///
/// A predicate transport cannot represent (or that does not fit the payload budget) is
/// *not* replaced with `true`: only the initial snapshot is dropped (log + metric), so the
/// region starts with no initial predicate but still receives the registration itself
/// (filter id plus children) and installs its `true` placeholder. Later updates land in
/// that placeholder - a representable payload, or the explicit `true` reset the registry
/// publishes when a generation has no wire form. The capture reports `PushedDown::No` so
/// the parent keeps evaluating the filter itself.
fn initial_snapshot(
    alive_dyn_filter: &DynamicFilterPhysicalExpr,
) -> Option<InitialDynFilterSnapshot> {
    // Only retry the in-memory read. Under continuous updates, let live fanout
    // deliver a stable snapshot rather than delaying the region request.
    let (generation, current) = (0..3).find_map(|_| {
        let generation = alive_dyn_filter.snapshot_generation();
        let current = alive_dyn_filter.current();
        (generation == alive_dyn_filter.snapshot_generation()).then_some((generation, current))
    })?;
    let current = current
        .map_err(|error| {
            common_telemetry::warn!(error; "Failed to read remote dyn filter initial snapshot");
        })
        .ok()?;

    let payload = match DynFilterPayload::from_datafusion_expr(
        &current,
        REMOTE_DYN_FILTER_PAYLOAD_MAX_BYTES,
    ) {
        Ok(payload) => payload,
        Err(error) if is_dyn_filter_unsupported(&error) => {
            REMOTE_DYN_FILTER_ENCODE_TOTAL
                .with_label_values(&["unsupported"])
                .inc();
            common_telemetry::debug!(
                "Remote dyn filter initial snapshot is dropped because the predicate has no wire form: {}",
                error
            );
            return None;
        }
        Err(error) if is_dyn_filter_payload_too_large(&error) => {
            REMOTE_DYN_FILTER_ENCODE_TOTAL
                .with_label_values(&["too_large"])
                .inc();
            common_telemetry::warn!(
                error; "Remote dyn filter initial snapshot is dropped because the predicate does not fit the payload budget"
            );
            return None;
        }
        Err(error) => {
            common_telemetry::warn!(error; "Failed to encode remote dyn filter initial snapshot");
            return None;
        }
    };

    // Current DataFusion exposes `wait_complete()`, but no non-blocking completion getter.
    let is_complete = false;
    Some(InitialDynFilterSnapshot::new(
        payload,
        generation,
        is_complete,
    ))
}

fn build_initial_dyn_filter_regs_for_region(
    captured_dyn_filters: &[CapturedDynFilter],
) -> InitialDynFilterRegs {
    InitialDynFilterRegs::new(
        captured_dyn_filters
            .iter()
            .map(|captured| captured.initial_registration.clone())
            .collect(),
    )
}

#[cfg(test)]
pub(crate) fn query_context_with_initial_dyn_filter_regs(
    query_ctx: &QueryContextRef,
    region_id: RegionId,
    captured_dyn_filters: &[CapturedDynFilter],
) -> QueryContext {
    let regs = build_initial_dyn_filter_regs_for_region(captured_dyn_filters);
    query_context_with_initial_dyn_filter_regs_value(query_ctx, region_id, &regs)
}

pub(crate) fn query_context_with_refreshed_initial_dyn_filter_regs(
    query_ctx: &QueryContextRef,
    region_id: RegionId,
    captured_dyn_filters: &[CapturedDynFilter],
) -> QueryContext {
    let mut refreshed = InitialDynFilterRegs::new(
        captured_dyn_filters
            .iter()
            .map(|captured| {
                attach_initial_snapshot(
                    captured.initial_registration.clone(),
                    &captured.alive_dyn_filter,
                )
            })
            .collect(),
    );
    let serialized = match serialize_initial_dyn_filter_regs(&refreshed) {
        Ok(serialized) => serialized,
        Err(error) => {
            // The combined payload can exceed the budget even when each snapshot fits.
            // Keep the subscriptions, but never replay optimization-time predicates.
            common_telemetry::warn!(error; "Retrying remote dynamic filter registration without snapshots for region {}", region_id);
            for reg in &mut refreshed.regs {
                reg.initial_snapshot = None;
            }
            return query_context_with_initial_dyn_filter_regs_value(
                query_ctx, region_id, &refreshed,
            );
        }
    };
    query_context_with_serialized_initial_dyn_filter_regs(query_ctx, serialized)
}

fn query_context_with_initial_dyn_filter_regs_value(
    query_ctx: &QueryContextRef,
    region_id: RegionId,
    regs: &InitialDynFilterRegs,
) -> QueryContext {
    let region_query_ctx = query_ctx.as_ref().clone();
    if regs.is_empty() {
        return region_query_ctx;
    }

    match serialize_initial_dyn_filter_regs(regs) {
        Ok(serialized) => {
            return query_context_with_serialized_initial_dyn_filter_regs(query_ctx, serialized);
        }
        Err(error) => {
            common_telemetry::warn!(error; "Failed to serialize initial remote dyn filter registrations for region {}", region_id)
        }
    }

    region_query_ctx
}

fn query_context_with_serialized_initial_dyn_filter_regs(
    query_ctx: &QueryContextRef,
    serialized: String,
) -> QueryContext {
    let mut region_query_ctx = query_ctx.as_ref().clone();
    region_query_ctx.set_extension(
        INITIAL_REMOTE_DYN_FILTER_REGISTRATIONS_EXTENSION_KEY,
        serialized,
    );
    region_query_ctx
}

fn serialize_initial_dyn_filter_regs(
    regs: &InitialDynFilterRegs,
) -> std::result::Result<String, String> {
    regs.validate_default_bounds()?;
    regs.to_extension_value().map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests {
    use std::fmt;
    use std::hash::{Hash, Hasher};

    use arrow::array::{Array, BooleanArray, StringArray};
    use arrow::record_batch::RecordBatch;
    use common_meta::peer::Peer;
    use datafusion::execution::TaskContext;
    use datafusion::physical_plan::joins::join_hash_map::JoinHashMapU32;
    use datafusion::physical_plan::joins::{HashTableLookupExpr, Map, SeededRandomState};
    use datafusion_common::ScalarValue;
    use datafusion_expr::ColumnarValue;
    use datafusion_expr::Operator;
    use datafusion_expr::physical_planning_context::{ScalarSubqueryResults, SubqueryIndex};
    use datafusion_physical_expr::expressions::{BinaryExpr, NotExpr};
    use session::query_id::QueryId;
    use uuid::Uuid;

    use super::*;
    use crate::region_query::RegionQueryTarget;

    #[derive(Debug)]
    struct UnserializableExpr;

    impl fmt::Display for UnserializableExpr {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "unserializable_expr")
        }
    }

    impl Hash for UnserializableExpr {
        fn hash<H: Hasher>(&self, state: &mut H) {
            "unserializable_expr".hash(state);
        }
    }

    impl PartialEq for UnserializableExpr {
        fn eq(&self, _other: &Self) -> bool {
            true
        }
    }

    impl Eq for UnserializableExpr {}

    impl datafusion_physical_expr::PhysicalExpr for UnserializableExpr {
        fn data_type(
            &self,
            _input_schema: &arrow_schema::Schema,
        ) -> datafusion_common::Result<arrow_schema::DataType> {
            Ok(arrow_schema::DataType::Boolean)
        }

        fn nullable(
            &self,
            _input_schema: &arrow_schema::Schema,
        ) -> datafusion_common::Result<bool> {
            Ok(false)
        }

        fn evaluate(
            &self,
            _batch: &common_recordbatch::DfRecordBatch,
        ) -> datafusion_common::Result<ColumnarValue> {
            Ok(ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))))
        }

        fn children(&self) -> Vec<&Arc<dyn datafusion_physical_expr::PhysicalExpr>> {
            Vec::new()
        }

        fn with_new_children(
            self: Arc<Self>,
            _children: Vec<Arc<dyn datafusion_physical_expr::PhysicalExpr>>,
        ) -> datafusion_common::Result<Arc<dyn datafusion_physical_expr::PhysicalExpr>> {
            Ok(self)
        }

        fn fmt_sql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "{self}")
        }
    }

    fn test_query_id(value: u128) -> QueryId {
        QueryId::from(Uuid::from_u128(value))
    }

    fn test_remote_dyn_filter_producer_id(value: u64) -> RemoteDynFilterProducerId {
        RemoteDynFilterProducerId::new(value)
    }

    fn test_target(id: u64) -> RegionQueryTarget {
        RegionQueryTarget::new(Peer {
            id,
            addr: format!("127.0.0.1:{id}"),
        })
    }

    fn test_captured_dyn_filter(
        remote_dyn_filter_producer_id: RemoteDynFilterProducerId,
        producer_local_ordinal: usize,
        column_name: &str,
        column_index: usize,
    ) -> CapturedDynFilter {
        build_captured_dyn_filter(
            remote_dyn_filter_producer_id,
            producer_local_ordinal,
            Arc::new(DynamicFilterPhysicalExpr::new(
                vec![Arc::new(Column::new(column_name, column_index)) as Arc<_>],
                lit(true) as _,
            )),
        )
        .unwrap()
    }

    /// A probe filter whose current predicate has no wire form.
    ///
    /// A hand-built lookup has no build lease, hence no key list, and `NOT lookup` is a
    /// single top-level conjunct that carries the membership: neither a key list nor a
    /// membership-free conjunct exists.
    fn test_unsupported_snapshot_filter(
        column_name: &str,
        column_index: usize,
    ) -> Arc<DynamicFilterPhysicalExpr> {
        let column = Arc::new(Column::new(column_name, column_index)) as Arc<dyn PhysicalExpr>;
        let lookup = Arc::new(HashTableLookupExpr::new(
            vec![Arc::clone(&column)],
            SeededRandomState::with_seed(0),
            Arc::new(Map::HashMap(Box::new(JoinHashMapU32::with_capacity(0)))),
            "hash_lookup".to_string(),
            None,
        )) as Arc<dyn PhysicalExpr>;
        let dyn_filter = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::clone(&column) as _],
            lit(true) as _,
        ));
        dyn_filter
            .update(Arc::new(NotExpr::new(lookup)) as _)
            .unwrap();
        dyn_filter
    }

    fn test_dyn_filter_with_snapshot_payload(
        column_name: &str,
        column_index: usize,
        payload_bytes: usize,
    ) -> Arc<DynamicFilterPhysicalExpr> {
        let dyn_filter = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::new(Column::new(column_name, column_index)) as Arc<_>],
            lit(true) as _,
        ));
        dyn_filter
            .update(lit(ScalarValue::Utf8(Some("x".repeat(payload_bytes)))) as _)
            .unwrap();
        dyn_filter
    }

    fn refreshed_regs(captured: &[CapturedDynFilter]) -> InitialDynFilterRegs {
        let query_ctx = QueryContext::arc();
        let region_query_ctx = query_context_with_refreshed_initial_dyn_filter_regs(
            &query_ctx,
            RegionId::new(1024, 7),
            captured,
        );
        InitialDynFilterRegs::from_extension_value(
            region_query_ctx
                .extension(INITIAL_REMOTE_DYN_FILTER_REGISTRATIONS_EXTENSION_KEY)
                .unwrap(),
        )
        .unwrap()
    }

    fn decode_snapshot(snapshot: &InitialDynFilterSnapshot, column_name: &str) -> String {
        snapshot
            .payload
            .decode_datafusion_expr(
                &TaskContext::default(),
                &arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                    column_name,
                    arrow_schema::DataType::Utf8,
                    false,
                )]),
                REMOTE_DYN_FILTER_PAYLOAD_MAX_BYTES,
            )
            .unwrap()
            .to_string()
    }

    fn pushed_down(pushdown: &RemoteDynFilterPushdown) -> Vec<bool> {
        pushdown
            .pushed_down
            .iter()
            .map(|pushed_down| matches!(pushed_down, PushedDown::Yes))
            .collect()
    }

    fn host_eq_scalar_subquery(results: &ScalarSubqueryResults) -> Arc<dyn PhysicalExpr> {
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("host", 0)),
            Operator::Eq,
            Arc::new(ScalarSubqueryExpr::new(
                arrow_schema::DataType::Utf8,
                true,
                SubqueryIndex::new(0),
                results.clone(),
            )),
        ))
    }

    #[test]
    fn scalar_subquery_filter_is_captured_but_left_to_parent() {
        let results = ScalarSubqueryResults::new(1);
        let parent_filters = vec![
            host_eq_scalar_subquery(&results),
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("host", 0)),
                Operator::Eq,
                lit("a"),
            )) as Arc<dyn PhysicalExpr>,
        ];

        let pushdown = capture_remote_dyn_filters_for_pushdown(
            test_remote_dyn_filter_producer_id(42),
            0,
            &[],
            parent_filters,
        );

        assert_eq!(pushed_down(&pushdown), vec![false, false]);
        assert_eq!(pushdown.captured_dyn_filters.len(), 1);
        assert_eq!(
            pushdown.captured_dyn_filters[0]
                .filter_id
                .producer_ordinal(),
            0
        );
    }

    #[test]
    fn scalar_subquery_filter_with_in_list_is_captured_and_never_narrowed() {
        // Transport never substitutes `true` for a node and only drops whole top-level
        // conjuncts, so the `IN` list inside `(host IN ('a', 'b')) = (SELECT flag ...)` is
        // kept or refused as a whole, never narrowed.
        let results = ScalarSubqueryResults::new(1);
        let schema = arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "host",
            arrow_schema::DataType::Utf8,
            true,
        )]);
        let host_in_list = datafusion_physical_expr::expressions::in_list(
            Arc::new(Column::new("host", 0)),
            vec![lit("a"), lit("b")],
            &false,
            &schema,
        )
        .unwrap();
        let filter = Arc::new(BinaryExpr::new(
            host_in_list,
            Operator::Eq,
            Arc::new(ScalarSubqueryExpr::new(
                arrow_schema::DataType::Boolean,
                true,
                SubqueryIndex::new(0),
                results.clone(),
            )),
        )) as Arc<dyn PhysicalExpr>;

        let pushdown = capture_remote_dyn_filters_for_pushdown(
            test_remote_dyn_filter_producer_id(42),
            0,
            &[],
            vec![filter],
        );

        // Captured like any other scalar subquery filter, and still left to the parent.
        assert_eq!(pushed_down(&pushdown), vec![false]);
        assert_eq!(pushdown.captured_dyn_filters.len(), 1);
        let captured = &pushdown.captured_dyn_filters[0];

        // Once resolved, the published predicate keeps the `IN` list structurally instead
        // of widening it to `true`: `(host IN (...)) = true`.
        results
            .set(SubqueryIndex::new(0), ScalarValue::Boolean(Some(true)))
            .unwrap();
        resolve_scalar_subquery_dyn_filters(std::slice::from_ref(captured));
        let snapshot = refreshed_regs(std::slice::from_ref(captured)).regs[0]
            .initial_snapshot
            .clone()
            .expect("the resolved predicate is representable");
        let display = decode_snapshot(&snapshot, "host");
        assert!(
            display.contains("IN"),
            "the IN list must survive the wire: {display}"
        );
        assert_ne!(display, "true", "transport must not widen to `true`");
        assert!(
            display.ends_with("= true"),
            "the equality over the IN list must survive: {display}"
        );

        // A payload that does not fit is refused outright rather than narrowed: the whole
        // conjunct is dropped and nothing is left to ship.
        let current = captured.alive_dyn_filter.current().unwrap();
        let refused = DynFilterPayload::from_datafusion_expr(&current, 8).unwrap_err();
        assert!(
            is_dyn_filter_payload_too_large(&refused),
            "an oversized payload must be refused as too large, got: {refused:?}"
        );
    }

    #[test]
    fn scalar_subquery_dyn_filter_follows_subquery_results() {
        let results = ScalarSubqueryResults::new(1);
        let captured = capture_remote_dyn_filters_for_pushdown(
            test_remote_dyn_filter_producer_id(42),
            0,
            &[],
            vec![host_eq_scalar_subquery(&results)],
        )
        .captured_dyn_filters;
        let snapshot = |captured: &[CapturedDynFilter]| {
            decode_snapshot(
                refreshed_regs(captured).regs[0]
                    .initial_snapshot
                    .as_ref()
                    .unwrap(),
                "host",
            )
        };

        // Not executed yet: regions must not be filtered.
        resolve_scalar_subquery_dyn_filters(&captured);
        assert_eq!(snapshot(&captured), "true");

        results
            .set(
                SubqueryIndex::new(0),
                ScalarValue::Utf8(Some("a".to_string())),
            )
            .unwrap();
        resolve_scalar_subquery_dyn_filters(&captured);
        assert_eq!(snapshot(&captured), "host@0 = a");

        // `ScalarSubqueryExec::reset_state` clears the results before re-execution.
        results.clear();
        resolve_scalar_subquery_dyn_filters(&captured);
        assert_eq!(snapshot(&captured), "true");
    }

    #[test]
    fn capture_remote_dyn_filters_for_pushdown_preserves_parent_filter_ordinals() {
        let parent_filters = vec![
            Arc::new(Column::new("service", 0)) as Arc<dyn datafusion::physical_plan::PhysicalExpr>,
            Arc::new(DynamicFilterPhysicalExpr::new(
                vec![Arc::new(Column::new("host", 1)) as Arc<_>],
                lit(true) as _,
            )) as Arc<dyn datafusion::physical_plan::PhysicalExpr>,
            Arc::new(Column::new("zone", 2)) as Arc<dyn datafusion::physical_plan::PhysicalExpr>,
            Arc::new(DynamicFilterPhysicalExpr::new(
                vec![Arc::new(Column::new("pod", 3)) as Arc<_>],
                lit(true) as _,
            )) as Arc<dyn datafusion::physical_plan::PhysicalExpr>,
        ];

        let remote_dyn_filter_producer_id = test_remote_dyn_filter_producer_id(42);
        let captured = capture_remote_dyn_filters_for_pushdown(
            remote_dyn_filter_producer_id,
            0,
            &[],
            parent_filters,
        )
        .captured_dyn_filters;

        assert_eq!(captured.len(), 2);
        assert_eq!(
            captured[0].filter_id.remote_dyn_filter_producer_id(),
            remote_dyn_filter_producer_id
        );
        assert_eq!(
            captured[1].filter_id.remote_dyn_filter_producer_id(),
            remote_dyn_filter_producer_id
        );
        assert_eq!(captured[0].filter_id.producer_ordinal(), 1);
        assert_eq!(captured[1].filter_id.producer_ordinal(), 3);
    }

    #[test]
    fn capture_remote_dyn_filters_for_pushdown_marks_only_valid_initial_regs() {
        let parent_filters = vec![
            Arc::new(Column::new("service", 0)) as Arc<dyn datafusion::physical_plan::PhysicalExpr>,
            Arc::new(DynamicFilterPhysicalExpr::new(
                vec![Arc::new(Column::new("host", 1)) as Arc<_>],
                lit(true) as _,
            )) as Arc<dyn datafusion::physical_plan::PhysicalExpr>,
            Arc::new(Column::new("zone", 2)) as Arc<dyn datafusion::physical_plan::PhysicalExpr>,
        ];

        let remote_dyn_filter_producer_id = test_remote_dyn_filter_producer_id(42);
        let pushdown = capture_remote_dyn_filters_for_pushdown(
            remote_dyn_filter_producer_id,
            0,
            &[],
            parent_filters,
        );

        assert_eq!(pushed_down(&pushdown), vec![false, true, false]);
        assert_eq!(pushdown.captured_dyn_filters.len(), 1);
        assert_eq!(
            pushdown.captured_dyn_filters[0]
                .filter_id
                .remote_dyn_filter_producer_id(),
            remote_dyn_filter_producer_id
        );
        assert_eq!(
            pushdown.captured_dyn_filters[0]
                .filter_id
                .producer_ordinal(),
            1
        );
        assert!(
            pushdown.captured_dyn_filters[0]
                .initial_registration
                .initial_snapshot
                .is_some()
        );
    }

    #[test]
    fn capture_remote_dyn_filters_for_pushdown_rejects_unencodable_registration() {
        let parent_filters = vec![Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::new(UnserializableExpr) as Arc<_>],
            lit(true) as _,
        ))
            as Arc<dyn datafusion::physical_plan::PhysicalExpr>];

        let pushdown = capture_remote_dyn_filters_for_pushdown(
            test_remote_dyn_filter_producer_id(42),
            0,
            &[],
            parent_filters,
        );

        assert_eq!(pushed_down(&pushdown), vec![false]);
        assert!(pushdown.captured_dyn_filters.is_empty());
    }

    #[test]
    fn capture_remote_dyn_filters_for_pushdown_skips_unsupported_initial_snapshot() {
        // The parent retention and the registration are checked end to end: the capture
        // still sends its registration (filter id plus children) but no initial predicate,
        // the region installs its `true` placeholder, and a later representable generation
        // still reaches it.
        let dyn_filter = test_unsupported_snapshot_filter("host", 0);
        let parent_filters =
            vec![Arc::clone(&dyn_filter) as Arc<dyn datafusion::physical_plan::PhysicalExpr>];

        let pushdown = capture_remote_dyn_filters_for_pushdown(
            test_remote_dyn_filter_producer_id(42),
            0,
            &[],
            parent_filters,
        );

        // No snapshot is published (and it is never replaced with `true`), so the parent
        // must keep evaluating the filter itself.
        assert_eq!(pushed_down(&pushdown), vec![false]);
        assert_eq!(pushdown.captured_dyn_filters.len(), 1);
        let captured = &pushdown.captured_dyn_filters[0];
        assert!(captured.initial_registration.initial_snapshot.is_none());
        assert!(
            !captured
                .initial_registration
                .child_exprs_datafusion_proto
                .is_empty(),
            "the registration must still describe the filter children"
        );

        // The registration survives the wire: filter id and children are intact, and the
        // region installs the filter with a `true` placeholder and no initial predicate.
        let regs = build_initial_dyn_filter_regs_for_region(&pushdown.captured_dyn_filters);
        let serialized = regs.to_extension_value().unwrap();
        let received = InitialDynFilterRegs::from_extension_value(&serialized).unwrap();
        assert_eq!(received.regs.len(), 1);
        assert_eq!(
            received.regs[0].filter_id,
            captured.filter_id.to_string(),
            "the filter id must survive serialization"
        );
        assert!(received.regs[0].initial_snapshot.is_none());
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "host",
            arrow_schema::DataType::Utf8,
            true,
        )]));
        let children = received.regs[0]
            .decode_children(
                &TaskContext::default(),
                &schema,
                REMOTE_DYN_FILTER_PAYLOAD_MAX_BYTES,
            )
            .unwrap();
        assert_eq!(children.len(), 1);
        assert!(children[0].is::<Column>());

        // A later generation transport can represent is delivered to the installed filter.
        dyn_filter.update(lit(false) as _).unwrap();
        let current = captured.alive_dyn_filter.current().unwrap();
        let payload =
            DynFilterPayload::from_datafusion_expr(&current, REMOTE_DYN_FILTER_PAYLOAD_MAX_BYTES)
                .unwrap();
        let decoded = payload
            .decode_datafusion_expr(
                &TaskContext::default(),
                &schema,
                REMOTE_DYN_FILTER_PAYLOAD_MAX_BYTES,
            )
            .unwrap();
        assert_eq!(decoded.to_string(), "false");
        let installed = Arc::new(DynamicFilterPhysicalExpr::new(children, lit(true) as _));
        let generation = installed.snapshot_generation();
        installed.update(decoded).unwrap();
        assert!(
            installed.snapshot_generation() > generation,
            "the receiver generation must advance"
        );
        assert_eq!(installed.current().unwrap().to_string(), "false");
    }

    #[test]
    fn capture_remote_dyn_filters_for_pushdown_attaches_initial_snapshot_after_update() {
        let dyn_filter = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::new(Column::new("host", 1)) as Arc<_>],
            lit(true) as _,
        ));
        dyn_filter.update(lit(false) as _).unwrap();
        let parent_filters = vec![dyn_filter as Arc<dyn datafusion::physical_plan::PhysicalExpr>];

        let pushdown = capture_remote_dyn_filters_for_pushdown(
            test_remote_dyn_filter_producer_id(42),
            0,
            &[],
            parent_filters,
        );

        assert_eq!(pushed_down(&pushdown), vec![true]);
        let snapshot = pushdown.captured_dyn_filters[0]
            .initial_registration
            .initial_snapshot
            .as_ref()
            .unwrap();
        assert_eq!(snapshot.generation, 2);
        assert!(!snapshot.is_complete);
        assert!(matches!(
            snapshot.payload,
            DynFilterPayload::Datafusion(ref bytes) if !bytes.is_empty()
        ));
    }

    #[test]
    fn capture_remote_dyn_filters_for_pushdown_rejects_oversized_snapshots() {
        let oversized_total_snapshot_bytes = REMOTE_DYN_FILTER_PAYLOAD_MAX_BYTES * 3 / 5;
        let parent_filters = vec![
            test_dyn_filter_with_snapshot_payload("host", 0, oversized_total_snapshot_bytes)
                as Arc<dyn datafusion::physical_plan::PhysicalExpr>,
            test_dyn_filter_with_snapshot_payload("pod", 1, oversized_total_snapshot_bytes)
                as Arc<dyn datafusion::physical_plan::PhysicalExpr>,
        ];

        let pushdown = capture_remote_dyn_filters_for_pushdown(
            test_remote_dyn_filter_producer_id(42),
            0,
            &[],
            parent_filters,
        );

        assert_eq!(pushed_down(&pushdown), vec![false, false]);
        assert!(pushdown.captured_dyn_filters.is_empty());
    }

    #[test]
    fn capture_remote_dyn_filters_for_pushdown_keeps_accepted_filters_within_budget() {
        const MAX_INITIAL_REGS: usize = 64;

        let accepted = capture_remote_dyn_filters_for_pushdown(
            test_remote_dyn_filter_producer_id(42),
            0,
            &[],
            (0..MAX_INITIAL_REGS)
                .map(|ordinal| {
                    test_dyn_filter_with_snapshot_payload(&format!("host_{ordinal}"), ordinal, 1)
                        as Arc<dyn PhysicalExpr>
                })
                .collect(),
        )
        .captured_dyn_filters;
        assert_eq!(accepted.len(), MAX_INITIAL_REGS);

        let results = ScalarSubqueryResults::new(1);
        let pushdown = capture_remote_dyn_filters_for_pushdown(
            test_remote_dyn_filter_producer_id(42),
            1 << 31,
            &accepted,
            vec![host_eq_scalar_subquery(&results)],
        );

        assert_eq!(pushed_down(&pushdown), vec![false]);
        assert!(pushdown.captured_dyn_filters.is_empty());
    }

    #[test]
    fn capture_remote_dyn_filters_for_pushdown_rejects_too_many_regs_with_snapshots() {
        const TOO_MANY_INITIAL_REGS: usize = 65;

        let parent_filters = (0..TOO_MANY_INITIAL_REGS)
            .map(|ordinal| {
                test_dyn_filter_with_snapshot_payload(&format!("host_{ordinal}"), ordinal, 1)
                    as Arc<dyn datafusion::physical_plan::PhysicalExpr>
            })
            .collect::<Vec<_>>();

        let pushdown = capture_remote_dyn_filters_for_pushdown(
            test_remote_dyn_filter_producer_id(42),
            0,
            &[],
            parent_filters,
        );

        assert!(pushdown.captured_dyn_filters.is_empty());
        assert_eq!(pushed_down(&pushdown), vec![false; TOO_MANY_INITIAL_REGS]);
    }

    #[test]
    fn register_dyn_filter_subscribers_for_region_reuses_existing_entry() {
        let registry = QueryDynFilterRegistry::new(test_query_id(1));
        let captured_dyn_filters = vec![test_captured_dyn_filter(
            test_remote_dyn_filter_producer_id(42),
            2,
            "host",
            0,
        )];
        let first_region_id = RegionId::new(1024, 7);
        let second_region_id = RegionId::new(1024, 8);

        register_remote_dyn_filters(&registry, &captured_dyn_filters);
        register_dyn_filter_subscribers_for_region(
            &registry,
            first_region_id,
            test_target(1),
            &captured_dyn_filters,
        );
        register_dyn_filter_subscribers_for_region(
            &registry,
            second_region_id,
            test_target(2),
            &captured_dyn_filters,
        );

        assert_eq!(registry.entry_count(), 1);
        let entry = registry.entries().pop().unwrap();
        assert_eq!(
            entry.filter_id().remote_dyn_filter_producer_id(),
            test_remote_dyn_filter_producer_id(42)
        );
        assert_eq!(entry.filter_id().producer_ordinal(), 2);
        let subscribers = entry.subscribers();
        assert_eq!(subscribers.len(), 2);
        assert!(
            subscribers
                .iter()
                .any(|subscriber| subscriber.region_id() == first_region_id)
        );
        assert!(
            subscribers
                .iter()
                .any(|subscriber| subscriber.region_id() == second_region_id)
        );
    }

    #[test]
    fn register_remote_dyn_filters_keeps_independent_producer_ids_distinct() {
        let registry = QueryDynFilterRegistry::new(test_query_id(1));
        let make_filter = |remote_dyn_filter_producer_id| {
            test_captured_dyn_filter(remote_dyn_filter_producer_id, 2, "host", 0)
        };

        register_remote_dyn_filters(
            &registry,
            &[make_filter(test_remote_dyn_filter_producer_id(42))],
        );
        register_remote_dyn_filters(
            &registry,
            &[make_filter(test_remote_dyn_filter_producer_id(43))],
        );

        assert_eq!(registry.entry_count(), 2);
    }

    #[test]
    fn query_context_includes_region_initial_dyn_filter_regs() {
        let captured_dyn_filters = vec![test_captured_dyn_filter(
            test_remote_dyn_filter_producer_id(42),
            2,
            "host",
            0,
        )];
        let region_id = RegionId::new(1024, 7);
        let query_ctx = QueryContext::arc();

        let region_query_ctx = query_context_with_initial_dyn_filter_regs(
            &query_ctx,
            region_id,
            &captured_dyn_filters,
        );
        let extension = region_query_ctx
            .extension(INITIAL_REMOTE_DYN_FILTER_REGISTRATIONS_EXTENSION_KEY)
            .unwrap();
        let regs = InitialDynFilterRegs::from_extension_value(extension).unwrap();
        let decoded_children = regs.regs[0]
            .decode_children(
                &TaskContext::default(),
                &arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                    "host",
                    arrow_schema::DataType::Utf8,
                    false,
                )]),
                1024,
            )
            .unwrap();
        assert_eq!(regs.regs.len(), 1);
        assert_eq!(
            regs.regs[0].filter_id,
            captured_dyn_filters[0].filter_id.to_string()
        );
        assert_eq!(decoded_children.len(), 1);
        assert!(decoded_children[0].is::<Column>());
    }

    #[test]
    fn refreshed_initial_regs_use_live_filter_snapshot_without_mutating_capture() {
        let dyn_filter = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::new(Column::new("host", 0)) as Arc<_>],
            lit(true) as _,
        ));
        let captured = vec![
            build_captured_dyn_filter(
                test_remote_dyn_filter_producer_id(42),
                0,
                dyn_filter.clone(),
            )
            .unwrap(),
        ];
        let original_generation = captured[0]
            .initial_registration
            .initial_snapshot
            .as_ref()
            .unwrap()
            .generation;
        dyn_filter.update(lit(false) as _).unwrap();
        dyn_filter.mark_complete();

        let regs = refreshed_regs(&captured);

        let snapshot = regs.regs[0].initial_snapshot.as_ref().unwrap();
        assert_eq!(snapshot.generation, 2);
        assert!(!snapshot.is_complete);
        assert_ne!(decode_snapshot(snapshot, "host"), "true");
        assert_eq!(
            captured[0]
                .initial_registration
                .initial_snapshot
                .as_ref()
                .unwrap()
                .generation,
            original_generation
        );
    }

    fn refresh_test_filters() -> (Vec<Arc<DynamicFilterPhysicalExpr>>, Vec<CapturedDynFilter>) {
        let filters = ["first", "second"]
            .into_iter()
            .map(|name| {
                Arc::new(DynamicFilterPhysicalExpr::new(
                    vec![Arc::new(Column::new(name, 0)) as Arc<_>],
                    lit(false),
                ))
            })
            .collect::<Vec<_>>();
        let producer_id = test_remote_dyn_filter_producer_id(42);
        let captured = filters
            .iter()
            .zip(["first", "second"])
            .enumerate()
            .map(|(i, (filter, name))| {
                let capture = build_captured_dyn_filter(producer_id, i, filter.clone()).unwrap();
                let snapshot = capture
                    .initial_registration
                    .initial_snapshot
                    .as_ref()
                    .unwrap();
                assert_eq!(decode_snapshot(snapshot, name), "false");
                capture
            })
            .collect::<Vec<_>>();
        (filters, captured)
    }

    fn assert_registration_identity(regs: &InitialDynFilterRegs, captured: &[CapturedDynFilter]) {
        assert_eq!(regs.regs.len(), captured.len());
        for (reg, capture) in regs.regs.iter().zip(captured) {
            assert_eq!(reg.filter_id, capture.filter_id.to_string());
            assert_eq!(
                reg.child_exprs_datafusion_proto,
                capture.initial_registration.child_exprs_datafusion_proto
            );
        }
    }

    #[test]
    fn refresh_never_sends_stale_snapshot_when_live_filter_cannot_encode() {
        let (filters, captured) = refresh_test_filters();
        filters[0].update(lit(true)).unwrap();
        filters[1]
            .update(
                test_unsupported_snapshot_filter("second", 0)
                    .current()
                    .unwrap(),
            )
            .unwrap();
        let current = filters[1].current().unwrap();
        let error =
            DynFilterPayload::from_datafusion_expr(&current, REMOTE_DYN_FILTER_PAYLOAD_MAX_BYTES)
                .unwrap_err();
        assert!(is_dyn_filter_unsupported(&error), "{error:?}");

        // The old false rejects a row accepted by the wider NOT-of-empty-lookup.
        let batch = RecordBatch::try_from_iter([(
            "second",
            Arc::new(StringArray::from(vec!["eligible"])) as _,
        )])
        .unwrap();
        let selected = current.evaluate(&batch).unwrap().into_array(1).unwrap();
        let selected = selected.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert!(!selected.is_null(0) && selected.value(0));

        let regs = refreshed_regs(&captured);
        assert_registration_identity(&regs, &captured);
        let good = regs.regs[0].initial_snapshot.as_ref().unwrap();
        assert_eq!(good.generation, filters[0].snapshot_generation());
        assert_eq!(decode_snapshot(good, "first"), "true");
        if let Some(snapshot) = &regs.regs[1].initial_snapshot {
            assert_eq!(snapshot.generation, filters[1].snapshot_generation());
            assert_eq!(decode_snapshot(snapshot, "second"), "true");
        }

        filters[1].update(lit(false)).unwrap();
        let later = refreshed_regs(&captured);
        assert_registration_identity(&later, &captured);
        let snapshot = later.regs[1].initial_snapshot.as_ref().unwrap();
        assert_eq!(snapshot.generation, filters[1].snapshot_generation());
        assert_eq!(decode_snapshot(snapshot, "second"), "false");
    }

    #[test]
    fn refresh_aggregate_overflow_never_replays_stale_narrow_snapshots() {
        let (filters, captured) = refresh_test_filters();
        let payload_bytes = REMOTE_DYN_FILTER_PAYLOAD_MAX_BYTES * 3 / 5;
        for (filter, name) in filters.iter().zip(["first", "second"]) {
            filter
                .update(Arc::new(BinaryExpr::new(
                    Arc::new(Column::new(name, 0)),
                    Operator::Eq,
                    lit(ScalarValue::Utf8(Some("x".repeat(payload_bytes)))),
                )))
                .unwrap();
        }

        // Check the real shared raw-protobuf registration budget, not JSON size.
        let fresh = InitialDynFilterRegs::new(
            captured
                .iter()
                .map(|capture| {
                    let mut reg = capture.initial_registration.clone();
                    reg.initial_snapshot =
                        Some(initial_snapshot(&capture.alive_dyn_filter).unwrap());
                    assert_eq!(
                        reg.initial_snapshot.as_ref().unwrap().generation,
                        capture.alive_dyn_filter.snapshot_generation()
                    );
                    reg
                })
                .collect(),
        );
        for reg in &fresh.regs {
            assert!(
                serialize_initial_dyn_filter_regs(&InitialDynFilterRegs::new(vec![reg.clone()]))
                    .is_ok()
            );
        }
        assert!(fresh.total_encoded_registration_bytes() > REMOTE_DYN_FILTER_PAYLOAD_MAX_BYTES);
        let error = serialize_initial_dyn_filter_regs(&fresh).unwrap_err();
        assert!(
            error.contains("total encoded registration bytes"),
            "{error}"
        );

        let regs = refreshed_regs(&captured);
        assert_registration_identity(&regs, &captured);
        for (reg, expected) in regs.regs.iter().zip(&fresh.regs) {
            if let Some(snapshot) = &reg.initial_snapshot {
                assert_eq!(
                    Some(snapshot),
                    expected.initial_snapshot.as_ref(),
                    "a kept snapshot must be current, never the old false"
                );
            }
        }
    }

    #[test]
    fn query_context_drops_initial_regs_when_duplicate_filter_ids_exceed_bounds() {
        let captured_dyn_filters = vec![
            test_captured_dyn_filter(test_remote_dyn_filter_producer_id(42), 2, "host", 0),
            test_captured_dyn_filter(test_remote_dyn_filter_producer_id(42), 2, "host", 0),
        ];
        let region_id = RegionId::new(1024, 7);
        let query_ctx = QueryContext::arc();

        let region_query_ctx = query_context_with_initial_dyn_filter_regs(
            &query_ctx,
            region_id,
            &captured_dyn_filters,
        );

        assert!(
            region_query_ctx
                .extension(INITIAL_REMOTE_DYN_FILTER_REGISTRATIONS_EXTENSION_KEY)
                .is_none()
        );
    }
}
