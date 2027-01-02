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

// For the given format: `x-greptime-hints: auto_create_table=true, ttl=7d`
pub const HINTS_KEY: &str = "x-greptime-hints";
/// Deprecated, use `HINTS_KEY` instead. Notes if "x-greptime-hints" is set, keys with this prefix will be ignored.
pub const HINTS_KEY_PREFIX: &str = "x-greptime-hint-";
pub const REMOTE_QUERY_ID_EXTENSION_KEY: &str = "remote_query_id";
/// Request UUID when a PromQL window uses a separate annotation collector ID.
pub const PROFILE_QUERY_ID: &str = "greptime.internal.profile.query_id";
pub const PROFILE_STATEMENT_NUMBER: &str = "greptime.internal.profile.statement_number";
pub const INITIAL_REMOTE_DYN_FILTER_REGISTRATIONS_EXTENSION_KEY: &str =
    "initial_remote_dyn_filter_registrations";
pub const SUPPORT_FLIGHT_METRICS_BEFORE_BATCH_EXTENSION_KEY: &str =
    "query.support_flight_metrics_before_batch";
pub const LIVE_ANALYZE_METRICS_EXTENSION_KEY: &str = "query.live_analyze_metrics";

/// Skip WAL for this insert only; never persisted as a table option.
pub const INSERT_SKIP_WAL_HINT: &str = "insert_skip_wal";

pub const READ_PREFERENCE_HINT: &str = "read_preference";
/// On gRPC `PromRangeQuery`, `v1` requests evaluated native vector samples with explicit
/// labels and a grid. Missing samples are gaps, and tabular row order is not preserved.
/// Older servers may ignore the hint, so readers must validate the returned frame schema.
pub const PROMQL_SERIES_FRAME: &str = "promql-series-frame";
/// Extension key marking a query as not cacheable by the rollup cache.
pub const PROMQL_ROLLUP_CACHE_NOCACHE: &str = "internal.promql_rollup_cache_nocache";
/// Extension key marking a Prometheus metadata label query intent.
pub const PROMETHEUS_METADATA_LABEL_QUERY: &str = "internal.prometheus.metadata_label_query";
/// Value carried by [`PROMETHEUS_METADATA_LABEL_QUERY`].
pub const PROMETHEUS_METADATA_LABEL_QUERY_VALUE: &str = "v1";
pub const READ_PREFERENCE_EXTENSION_KEY: &str = "query.read_preference";
/// Set (to `"true"`) only by the Prometheus remote write endpoint from its
/// `experimental_narthex` URL parameter. Auto-created physical metric tables
/// then use Narthex, and writes to other formats are rejected.
pub const EXPERIMENTAL_NARTHEX_EXTENSION_KEY: &str = "experimental_narthex";
/// Read policy of the region scans in an internal query. Datanodes treat it as advisory.
pub const SCAN_READ_POLICY_EXTENSION_KEY: &str = "internal.scan_read_policy";

pub const RESERVED_EXTENSION_KEYS: [&str; 11] = [
    common_catalog::consts::TABLE_DATA_MODEL,
    common_catalog::consts::OTLP_METRIC_COMPAT_KEY,
    common_catalog::consts::TRACE_TABLE_NAME_SESSION_KEY,
    REMOTE_QUERY_ID_EXTENSION_KEY,
    INITIAL_REMOTE_DYN_FILTER_REGISTRATIONS_EXTENSION_KEY,
    SUPPORT_FLIGHT_METRICS_BEFORE_BATCH_EXTENSION_KEY,
    LIVE_ANALYZE_METRICS_EXTENSION_KEY,
    READ_PREFERENCE_EXTENSION_KEY,
    EXPERIMENTAL_NARTHEX_EXTENSION_KEY,
    PROMETHEUS_METADATA_LABEL_QUERY,
    SCAN_READ_POLICY_EXTENSION_KEY,
];

/// Deprecated, use `HINTS_KEY` instead.
pub const HINT_KEYS: [&str; 7] = [
    "x-greptime-hint-auto_create_table",
    "x-greptime-hint-ttl",
    "x-greptime-hint-append_mode",
    "x-greptime-hint-merge_mode",
    "x-greptime-hint-physical_table",
    "x-greptime-hint-skip_wal",
    "x-greptime-hint-read_preference",
];

pub fn is_reserved_extension_key(key: &str) -> bool {
    key.starts_with("greptime.internal.")
        || key.starts_with("greptime.semantic.")
        || RESERVED_EXTENSION_KEYS.contains(&key)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_is_reserved_extension_key() {
        assert!(is_reserved_extension_key(REMOTE_QUERY_ID_EXTENSION_KEY));
        assert!(is_reserved_extension_key(PROFILE_QUERY_ID));
        assert!(is_reserved_extension_key(PROFILE_STATEMENT_NUMBER));
        assert!(is_reserved_extension_key(
            INITIAL_REMOTE_DYN_FILTER_REGISTRATIONS_EXTENSION_KEY
        ));
        assert!(is_reserved_extension_key(
            SUPPORT_FLIGHT_METRICS_BEFORE_BATCH_EXTENSION_KEY
        ));
        assert!(is_reserved_extension_key(
            LIVE_ANALYZE_METRICS_EXTENSION_KEY
        ));
        assert!(is_reserved_extension_key(READ_PREFERENCE_EXTENSION_KEY));
        assert!(is_reserved_extension_key(PROMETHEUS_METADATA_LABEL_QUERY));
        assert!(is_reserved_extension_key(SCAN_READ_POLICY_EXTENSION_KEY));
        for key in [
            "table_data_model",
            "otlp_metric_compat",
            "trace_table_name",
            "greptime.internal.semantic.per_table_index",
            "greptime.semantic.pipeline",
            "greptime.semantic.signal_type",
            "greptime.semantic.entity.service.id",
        ] {
            assert!(is_reserved_extension_key(key), "{key}");
        }
        for key in ["ttl", "auto_create_table", READ_PREFERENCE_HINT] {
            assert!(!is_reserved_extension_key(key), "{key}");
        }
    }
}
