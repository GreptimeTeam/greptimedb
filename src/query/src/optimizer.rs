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

pub mod const_normalization;
pub mod constant_term;
pub mod count_nest_aggr;
pub mod count_wildcard;
pub(crate) mod dictionary_group;
pub mod enforce_sorting;
pub(crate) mod expr_depth;
pub(crate) mod factorized_join_agg;
pub mod global_limit;
pub mod global_topk;
pub(crate) mod infer_aggregate_input_bounds;
pub(crate) mod insert_assignment;
pub(crate) mod json_schema_concretize;
pub(crate) mod json_type_concretize;
pub(crate) mod merge_scan_projection;
pub mod parallelize_scan;
pub mod promql_tsid_narrow_join;
pub mod remove_duplicate;
pub(crate) mod reorder_partitioned_join;
pub mod scan_hint;
pub(crate) mod scan_partition_aggregate;
pub mod series_frame_output;
pub(crate) mod share_percentiles;
pub mod slice_agg_cache;
pub(crate) mod sst_manifest_aggregate;
pub mod string_normalization;
#[cfg(test)]
pub(crate) mod test_util;
pub mod topk_filter_batch;
pub mod transcribe_atat;
pub mod type_conversion;
pub mod windowed_sort;

use std::sync::Arc;

use datafusion::datasource::{DefaultTableSource, TableProvider, provider_as_source};
use datafusion_common::Result;
use datafusion_common::config::ConfigOptions;
use datafusion_expr::{LogicalPlan, TableScan};
use table::table::adapter::{DfTableProviderAdapter, ScanTypeHintTarget};

use crate::QueryEngineContext;
use crate::dummy_catalog::DummyTableProvider;

/// [`ExtensionAnalyzerRule`]s transform [`LogicalPlan`]s in some way to make
/// the plan valid prior to the rest of the DataFusion optimization process.
/// It's an extension of datafusion [`AnalyzerRule`]s but accepts [`QueryEngineContext`] as the second parameter.
pub trait ExtensionAnalyzerRule {
    /// Rewrite `plan`
    fn analyze(
        &self,
        plan: LogicalPlan,
        ctx: &QueryEngineContext,
        config: &ConfigOptions,
    ) -> Result<LogicalPlan>;
}

/// Fork only the hinted scan so a self-join can use independent layouts.
fn apply_scan_type_hint(
    scan: &mut TableScan,
    update: impl FnOnce(&dyn ScanTypeHintTarget) -> Result<bool>,
) -> Result<bool> {
    let Some(source) = scan.source.downcast_ref::<DefaultTableSource>() else {
        return Ok(false);
    };
    let provider =
        if let Some(provider) = source.table_provider.downcast_ref::<DummyTableProvider>() {
            update_provider(provider.clone_for_scan()?, update)?
        } else if let Some(provider) = source
            .table_provider
            .downcast_ref::<DfTableProviderAdapter>()
        {
            update_provider(provider.clone_for_scan()?, update)?
        } else {
            return Ok(false);
        };
    let Some(provider) = provider else {
        return Ok(false);
    };
    scan.source = provider_as_source(provider);
    Ok(true)
}

fn update_provider<P>(
    provider: P,
    update: impl FnOnce(&dyn ScanTypeHintTarget) -> Result<bool>,
) -> Result<Option<Arc<dyn TableProvider>>>
where
    P: TableProvider + ScanTypeHintTarget + 'static,
{
    if update(&provider)? {
        Ok(Some(Arc::new(provider)))
    } else {
        Ok(None)
    }
}
