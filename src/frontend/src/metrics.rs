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

const ROLLUP_CACHE_LOOKUP_OUTCOMES: [&str; 3] = ["hit", "partial", "miss"];
const ROLLUP_CACHE_FILL_RESULTS: [&str; 3] = ["stored", "skipped", "too_large"];
/// The bounded `reason` label values of [`PROMQL_ROLLUP_CACHE_BYPASSES`].
const ROLLUP_CACHE_BYPASS_REASONS: [&str; 11] = [
    "nocache",
    "ordering",
    "bounds",
    "bare_selector",
    "not_windowable",
    "source",
    "invalid_span",
    "overflow",
    "tail",
    "schema",
    "out_of_window",
];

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
    pub static ref PROMQL_ROLLUP_CACHE_LOOKUPS: IntCounterVec = {
        let lookups = register_int_counter_vec!(
            "greptime_frontend_promql_rollup_cache_lookups_total",
            "frontend promql rollup cache request lookups",
            &["outcome"]
        )
        .unwrap();
        for outcome in ROLLUP_CACHE_LOOKUP_OUTCOMES {
            lookups.with_label_values(&[outcome]);
        }
        lookups
    };

    /// What the PromQL rollup cache did with a completed read's fill.
    ///
    /// `stored` is a real moka insert or replace reported by its compute result;
    /// `skipped` is a no-op that left the resident span unchanged; `too_large`
    /// refused a fill whose charge exceeded the budget or a cache weight. The
    /// request is served what it read in every case.
    pub static ref PROMQL_ROLLUP_CACHE_FILLS: IntCounterVec = {
        let fills = register_int_counter_vec!(
            "greptime_frontend_promql_rollup_cache_fills_total",
            "frontend promql rollup cache fill results",
            &["result"]
        )
        .unwrap();
        for result in ROLLUP_CACHE_FILL_RESULTS {
            fills.with_label_values(&[result]);
        }
        fills
    };

    /// Whole requests the PromQL rollup cache refused, by bounded reason.
    ///
    /// A request runs its original plan whenever this counter advances. `bounds`
    /// covers snapshot, SST and flow bounds, `source` a table id that failed to
    /// resolve, `tail` a fully live request, and `schema`/`out_of_window` a read
    /// that no longer matches its plan. Disabled caches and instant queries are not
    /// bypasses and are not counted.
    pub static ref PROMQL_ROLLUP_CACHE_BYPASSES: IntCounterVec = {
        let bypasses = register_int_counter_vec!(
            "greptime_frontend_promql_rollup_cache_bypasses_total",
            "frontend promql rollup cache request bypasses",
            &["reason"]
        )
        .unwrap();
        for reason in ROLLUP_CACHE_BYPASS_REASONS {
            bypasses.with_label_values(&[reason]);
        }
        bypasses
    };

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
    use prometheus::proto::{MetricFamily, MetricType};

    use super::*;

    fn family<'a>(families: &'a [MetricFamily], name: &str) -> &'a MetricFamily {
        families
            .iter()
            .find(|family| family.name() == name)
            .unwrap_or_else(|| panic!("{name} is not registered"))
    }

    fn label_values(family: &MetricFamily, label: &str) -> Vec<String> {
        let name = family.name();
        let mut values = family
            .get_metric()
            .iter()
            .map(|metric| {
                metric
                    .get_label()
                    .iter()
                    .find(|pair| pair.name() == label)
                    .unwrap_or_else(|| panic!("{name} has no {label} label"))
                    .value()
                    .to_string()
            })
            .collect::<Vec<_>>();
        values.sort();
        values
    }

    fn sorted(values: &[&str]) -> Vec<String> {
        let mut values = values
            .iter()
            .map(|value| value.to_string())
            .collect::<Vec<_>>();
        values.sort();
        values
    }

    /// Every rollup cache metric is registered under the name an operator scrapes,
    /// with exactly the bounded label values it can take.
    #[test]
    fn test_rollup_cache_metrics_registration() {
        for outcome in ROLLUP_CACHE_LOOKUP_OUTCOMES {
            PROMQL_ROLLUP_CACHE_LOOKUPS.with_label_values(&[outcome]);
        }
        for result in ROLLUP_CACHE_FILL_RESULTS {
            PROMQL_ROLLUP_CACHE_FILLS.with_label_values(&[result]);
        }
        for reason in ROLLUP_CACHE_BYPASS_REASONS {
            PROMQL_ROLLUP_CACHE_BYPASSES.with_label_values(&[reason]);
        }
        let _ = PROMQL_ROLLUP_CACHE_RESETS.get();

        let families = prometheus::gather();
        for (name, label, values) in [
            (
                "greptime_frontend_promql_rollup_cache_lookups_total",
                "outcome",
                &ROLLUP_CACHE_LOOKUP_OUTCOMES[..],
            ),
            (
                "greptime_frontend_promql_rollup_cache_fills_total",
                "result",
                &ROLLUP_CACHE_FILL_RESULTS[..],
            ),
            (
                "greptime_frontend_promql_rollup_cache_bypasses_total",
                "reason",
                &ROLLUP_CACHE_BYPASS_REASONS[..],
            ),
        ] {
            let family = family(&families, name);
            assert_eq!(MetricType::COUNTER, family.get_field_type(), "{name}");
            assert_eq!(values.len(), family.get_metric().len(), "{name}");
            assert_eq!(sorted(values), label_values(family, label), "{name}");
        }

        let resets = family(
            &families,
            "greptime_frontend_promql_rollup_cache_resets_total",
        );
        assert_eq!(MetricType::COUNTER, resets.get_field_type());
        assert_eq!(1, resets.get_metric().len());
        assert!(resets.get_metric()[0].get_label().is_empty());
    }
}
