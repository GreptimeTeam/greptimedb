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

mod analyzer;
mod colocated_join;
mod colocated_routes;
mod commutativity;
mod dist_join_planner;
mod dyn_filter_bridge;
mod filter_id;
mod materialize_broadcast_join;
mod materialize_exec;
mod merge_scan;
mod merge_sort;
mod planner;
mod predicate_extractor;
mod region_pruner;
mod remote_dyn_filter_receiver;
mod remote_dyn_filter_registry;
mod scan_bounds;

pub use analyzer::{DistPlannerAnalyzer, DistPlannerOptions};
pub(crate) use colocated_join::ColocatedJoin;
pub use common_query::logical_plan::MergeScanLogicalPlan;
pub(crate) use common_query::logical_plan::{MaterializedInput, RemoteDynFilterProducerId};
pub(crate) use commutativity::requires_single_region_route;
#[cfg(test)]
pub(crate) use commutativity::{Categorizer, Commutativity};
#[cfg(test)]
pub(crate) use dist_join_planner::DistJoinTableStats;
pub(crate) use dist_join_planner::{
    DistJoinStats, MAX_BROADCAST_BUILD_BYTES, SelectedProbeStats, aggregate_region_stats,
    candidate_joins, expected_region_ids, restore_join_schema, side_base_table_id,
};
#[cfg(test)]
pub(crate) use filter_id::FilterFingerprint;
pub(crate) use filter_id::FilterId;
pub(crate) use materialize_broadcast_join::MaterializeBroadcastJoin;
pub(crate) use materialize_exec::{BroadcastMaterializeError, MaterializeExec};
pub use merge_scan::MergeScanExec;
pub(crate) use merge_scan::RouteLayout;
pub(crate) use merge_sort::{MergeSortExec, MergeSortLogicalPlan};
pub use planner::{DistExtensionPlanner, MergeSortExtensionPlanner};
pub(crate) use planner::{physical_route_single_region, table_series_disjoint};
pub(crate) use predicate_extractor::PredicateExtractor;
pub use region_pruner::ConstraintPruner;
pub use remote_dyn_filter_receiver::{
    RemoteDynFilterReceiverExtensionPlanner, RemoteDynFilterReceiverInjector,
    RemoteDynFilterReceiverInjectorRef, RemoteDynFilterReceiverLogicalPlan,
};
pub use remote_dyn_filter_registry::{
    DynFilterEntry, DynFilterRegistryManager, EntryRegistration, QueryDynFilterRegistry,
    RemoteDynFilterRegistryLease, Subscriber, SubscriberRegistration,
};
pub(crate) use scan_bounds::build_join_scan_bounds_query_scope;
pub use scan_bounds::{
    DEFAULT_JOIN_SCAN_BOUNDS_MAX_CONCURRENT_PEERS, DEFAULT_JOIN_SCAN_BOUNDS_MAX_WORK_UNITS,
    DEFAULT_JOIN_SCAN_BOUNDS_TIMEOUT, ExtractedScanBoundsPlan, JoinScanBoundsOptions,
    extract_scan_bounds_subplan, group_regions_by_peer_single_route,
    merge_all_or_nothing_region_bounds, query_context_has_read_fences,
    remote_plan_preserves_scan_upper_bound,
};
