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

use common_frontend::metrics::{CACHE_HIT, CACHE_MISS};
use lazy_static::lazy_static;
use prometheus::*;

lazy_static! {
    /// Timer of handling query in RPC handler.
    pub static ref GRPC_HANDLE_QUERY_ELAPSED: HistogramVec = register_histogram_vec!(
        "greptime_frontend_grpc_handle_query_elapsed",
        "Elapsed time of handling queries in RPC handler",
        &["type"],
        vec![0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0, 60.0, 300.0]
    )
    .unwrap();
    pub static ref GRPC_HANDLE_SQL_ELAPSED: Histogram = GRPC_HANDLE_QUERY_ELAPSED
        .with_label_values(&["sql"]);
    pub static ref GRPC_HANDLE_PLAN_ELAPSED: Histogram = GRPC_HANDLE_QUERY_ELAPSED
        .with_label_values(&["plan"]);
    pub static ref GRPC_HANDLE_PROMQL_ELAPSED: Histogram = GRPC_HANDLE_QUERY_ELAPSED
        .with_label_values(&["promql"]);

    pub static ref PROMQL_QUERY_METRICS_ELAPSED: HistogramVec = register_histogram_vec!(
        "greptime_frontend_promql_query_metrics_elapsed",
        "frontend promql query metric names elapsed",
        &["db"]
    )
    .unwrap();

    /// The number of OpenTelemetry metrics send by frontend node.
    pub static ref OTLP_METRICS_ROWS: IntCounter = register_int_counter!(
        "greptime_frontend_otlp_metrics_rows",
        "frontend otlp metrics rows"
    )
    .unwrap();

    /// Failed writes of the synthesized OTLP resource descriptor table; these
    /// surface as OTLP partial-success warnings, not request failures.
    pub static ref OTLP_RESOURCE_INFO_WRITE_ERRORS: IntCounter = register_int_counter!(
        "greptime_frontend_otlp_resource_info_write_errors",
        "frontend otlp resource descriptor write errors"
    )
    .unwrap();

    /// The number of OpenTelemetry traces send by frontend node.
    pub static ref OTLP_TRACES_ROWS: IntCounter = register_int_counter!(
        "greptime_frontend_otlp_traces_rows",
        "frontend otlp traces rows"
    )
    .unwrap();

    /// The number of OpenTelemetry trace ingest failures on the frontend node.
    pub static ref OTLP_TRACES_FAILURE_COUNT: IntCounterVec = register_int_counter_vec!(
        "greptime_frontend_otlp_traces_failure_count",
        "frontend otlp trace ingest failure count",
        &["label"]
    )
    .unwrap();

    /// Initial trace auxiliary-cache lookups, excluding admission and write rechecks.
    pub static ref OTLP_TRACE_AUX_CACHE_HIT: IntCounter =
        CACHE_HIT.with_label_values(&["otlp_trace_aux"]);
    pub static ref OTLP_TRACE_AUX_CACHE_MISS: IntCounter =
        CACHE_MISS.with_label_values(&["otlp_trace_aux"]);

    /// The number of OpenTelemetry logs send by frontend node.
    pub static ref OTLP_LOGS_ROWS: IntCounter = register_int_counter!(
        "greptime_frontend_otlp_logs_rows",
        "frontend otlp logs rows"
    )
    .unwrap();

    /// The number of heartbeats send by frontend node.
    pub static ref HEARTBEAT_SENT_COUNT: IntCounter = register_int_counter!(
        "greptime_frontend_heartbeat_send_count",
        "frontend heartbeat sent",
    )
    .unwrap();
    /// The number of heartbeats received by frontend node, labeled with result type.
    pub static ref HEARTBEAT_RECV_COUNT: IntCounterVec = register_int_counter_vec!(
        "greptime_frontend_heartbeat_recv_count",
        "frontend heartbeat received",
        &["result"]
    )
    .unwrap();

    /// The request lookups of the frontend-local PromQL rollup cache, by outcome.
    ///
    /// One lookup covers one `cover()` call. `hit` answered the whole request from
    /// memory, `partial` reused a prefix and read the rest (including any live
    /// tail), and `miss` reused nothing.
    pub static ref PROMQL_ROLLUP_CACHE_LOOKUPS: IntCounterVec = register_int_counter_vec!(
        "greptime_frontend_promql_rollup_cache_lookups_total",
        "frontend promql rollup cache request lookups",
        &["outcome"]
    )
    .unwrap();

    /// What the PromQL rollup cache did with a completed read's fill.
    ///
    /// `stored` is a real moka insert or replace reported by its compute result;
    /// `skipped` is a fill that left the resident span unchanged (a no-op merge or
    /// a pack the cache could not form); `too_large` refused a fill whose charge
    /// exceeded the budget or a cache weight. The request is served what it read
    /// in every case.
    pub static ref PROMQL_ROLLUP_CACHE_FILLS: IntCounterVec = register_int_counter_vec!(
        "greptime_frontend_promql_rollup_cache_fills_total",
        "frontend promql rollup cache fill results",
        &["result"]
    )
    .unwrap();

    /// Whole requests the PromQL rollup cache refused, by bounded reason.
    ///
    /// A request runs its original plan whenever this counter advances. `bounds`
    /// covers snapshot, SST and flow bounds, `source` a table id that failed to
    /// resolve, `tail` a fully live request, and `schema`/`out_of_window` a read
    /// that no longer matches its plan. Disabled caches and instant queries are not
    /// bypasses and are not counted.
    pub static ref PROMQL_ROLLUP_CACHE_BYPASSES: IntCounterVec = register_int_counter_vec!(
        "greptime_frontend_promql_rollup_cache_bypasses_total",
        "frontend promql rollup cache request bypasses",
        &["reason"]
    )
    .unwrap();

    /// The number of times this frontend emptied its local PromQL rollup cache.
    ///
    /// Resident entry and byte gauges are intentionally omitted: the sync moka
    /// cache's `entry_count` and `weighted_size` are approximate until pending
    /// maintenance runs, and neither the query path nor a scrape here may force
    /// `run_pending_tasks`, so such gauges could stay zero indefinitely after
    /// successful fills.
    pub static ref PROMQL_ROLLUP_CACHE_RESETS: IntCounter = register_int_counter!(
        "greptime_frontend_promql_rollup_cache_resets_total",
        "frontend promql rollup cache resets"
    )
    .unwrap();
}

#[cfg(test)]
mod tests {
    use prometheus::proto::MetricType;

    use super::*;

    #[test]
    fn test_rollup_cache_metrics_registration() {
        PROMQL_ROLLUP_CACHE_LOOKUPS.with_label_values(&["hit"]);
        PROMQL_ROLLUP_CACHE_FILLS.with_label_values(&["stored"]);
        PROMQL_ROLLUP_CACHE_BYPASSES.with_label_values(&["nocache"]);
        let _ = PROMQL_ROLLUP_CACHE_RESETS.get();

        let families = prometheus::gather();
        for (name, label, metric_type) in [
            (
                "greptime_frontend_promql_rollup_cache_lookups_total",
                Some("outcome"),
                MetricType::COUNTER,
            ),
            (
                "greptime_frontend_promql_rollup_cache_fills_total",
                Some("result"),
                MetricType::COUNTER,
            ),
            (
                "greptime_frontend_promql_rollup_cache_bypasses_total",
                Some("reason"),
                MetricType::COUNTER,
            ),
            (
                "greptime_frontend_promql_rollup_cache_resets_total",
                None,
                MetricType::COUNTER,
            ),
        ] {
            let family = families
                .iter()
                .find(|family| family.name() == name)
                .unwrap_or_else(|| panic!("{name} is not registered"));
            assert_eq!(metric_type, family.get_field_type(), "{name}");
            let labels = family.get_metric()[0].get_label();
            match label {
                Some(label) => {
                    assert_eq!(1, labels.len(), "{name}");
                    assert_eq!(label, labels[0].name(), "{name}");
                }
                None => assert!(labels.is_empty(), "{name} is unlabeled"),
            }
        }
    }
}
