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
mod commutativity;
mod dyn_filter_bridge;
mod filter_id;
mod join_estimate;
mod merge_scan;
mod merge_sort;
mod planner;
mod predicate_extractor;
mod region_pruner;
mod remote_dyn_filter_receiver;
mod remote_dyn_filter_registry;

pub use analyzer::{DistPlannerAnalyzer, DistPlannerOptions};
#[cfg(test)]
pub(crate) use commutativity::{Categorizer, Commutativity};
pub use filter_id::{FilterFingerprint, FilterId, ParseFilterIdError, RemoteDynFilterProducerId};
pub(crate) use join_estimate::build_join_estimate_query_scope;
pub use join_estimate::{
    RegionStatSnapshotCache, RegionStatSnapshotCacheRef, RegionStatSnapshotEntry,
    estimate_heartbeat_uniform_rows, merge_all_or_nothing_region_estimates,
    query_context_has_sequence_or_flow_fences,
};
pub use merge_scan::{
    MergeScanExec, MergeScanLogicalPlan, remote_plan_row_bound, remote_scan_estimate_cap,
};
pub(crate) use merge_sort::{MergeSortExec, MergeSortLogicalPlan};
pub use planner::{DistExtensionPlanner, MergeSortExtensionPlanner};
pub use predicate_extractor::PredicateExtractor;
pub use region_pruner::ConstraintPruner;
pub use remote_dyn_filter_receiver::{
    RemoteDynFilterReceiverExtensionPlanner, RemoteDynFilterReceiverInjector,
    RemoteDynFilterReceiverInjectorRef, RemoteDynFilterReceiverLogicalPlan,
};
pub use remote_dyn_filter_registry::{
    DynFilterEntry, DynFilterRegistryManager, EntryRegistration, QueryDynFilterRegistry,
    RemoteDynFilterRegistryLease, Subscriber, SubscriberRegistration,
};
