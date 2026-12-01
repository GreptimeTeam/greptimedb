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

use object_store::config::ObjectStoreConfig;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

#[derive(Debug, Deserialize)]
pub(super) struct DestinationConfig {
    pub(super) data_home: String,
    pub(super) object_store: ObjectStoreConfig,
}

#[derive(Debug, Deserialize)]
pub(super) struct FixtureSummary {
    pub(super) region_dir: String,
}

#[derive(Debug, Default, Serialize)]
pub(super) struct CopyCounts {
    pub(super) files: u64,
    pub(super) bytes: u64,
}

#[derive(Debug, Serialize)]
pub(super) struct MaterializeResult {
    pub(super) region_dir: String,
    pub(super) object_store: CopyCounts,
    pub(super) manifest: CopyCounts,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "kind")]
pub(super) enum Scenario {
    #[serde(rename = "direct_readable_sst")]
    DirectReadableSst {
        tables: Vec<Table>,
        layout: Layout,
        #[serde(default)]
        queries: Vec<Query>,
    },
    #[serde(rename = "prom_remote_write_then_query")]
    PromRemoteWriteThenQuery {
        remote_write: RemoteWrite,
        #[serde(default)]
        queries: Vec<Query>,
    },
    #[serde(rename = "otlp_trace_load")]
    OtlpTraceLoad { load: OtlpTraceLoad },
}

#[derive(Debug, Deserialize)]
pub(super) struct Layout {
    pub(super) regions: usize,
}

#[derive(Clone, Debug, Deserialize)]
pub(super) struct Table {
    pub(super) database: String,
    pub(super) name: String,
    #[serde(default)]
    pub(super) engine: String,
    #[serde(default)]
    pub(super) columns: Vec<Column>,
    #[serde(default)]
    pub(super) primary_key: Vec<String>,
    #[serde(default)]
    pub(super) time_index: Option<String>,
    #[serde(default)]
    pub(super) append_mode: Option<bool>,
    #[serde(default)]
    pub(super) sst_format: Option<String>,
    #[serde(default = "default_show_create_engine")]
    pub(super) validate_show_create_engine: bool,
}

#[derive(Clone, Debug, Deserialize)]
pub(super) struct Column {
    pub(super) name: String,
    #[serde(rename = "type")]
    pub(super) data_type: String,
    /// Semantic type ("tag", "field", "timestamp") from the case TOML. The
    /// direct-SST fixture generator bakes index metadata into the region
    /// manifest based on this semantic, so the CREATE TABLE must declare the
    /// matching column options (see `create_table_sql` in `direct.rs`).
    #[serde(default)]
    pub(super) semantic: Option<String>,
}

const fn default_show_create_engine() -> bool {
    true
}

#[derive(Clone, Debug, Deserialize)]
pub(super) struct RemoteWrite {
    pub(super) database: String,
    pub(super) metric: String,
    pub(super) physical_table: String,
    pub(super) series_count: u64,
    pub(super) samples_per_series: u64,
    pub(super) start_unix_millis: i64,
    pub(super) step_millis: i64,
    pub(super) chunk_series_count: u64,
    pub(super) timeout_seconds: u64,
    pub(super) sample_chunk_size: Option<u64>,
    pub(super) flush_every_sample_chunks: u64,
    pub(super) visibility_timeout_seconds: u64,
    #[serde(default)]
    pub(super) base_setup_sql: Vec<String>,
    #[serde(default)]
    pub(super) candidate_setup_sql: Vec<String>,
    pub(super) prom_store: PromStore,
    pub(super) value: RemoteValue,
    pub(super) storage: Option<StorageConfig>,
    pub(super) read_bench: Option<ReadBenchConfig>,
}

#[derive(Clone, Debug, Deserialize)]
pub(super) struct PromStore {
    pub(super) pending_rows_flush_interval: String,
    pub(super) max_batch_rows: u64,
    pub(super) max_concurrent_flushes: u64,
    pub(super) worker_channel_capacity: u64,
    pub(super) max_inflight_requests: u64,
}

#[derive(Clone, Debug, Deserialize)]
pub(super) struct RemoteValue {
    pub(super) pattern: String,
    pub(super) base: f64,
    pub(super) step: f64,
    pub(super) cardinality: u64,
    pub(super) seed: u64,
    pub(super) run_length: u64,
    pub(super) stall_every: u64,
    pub(super) stall_length: u64,
    pub(super) mixed_every: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct OtlpTraceLoad {
    pub(super) load: OtlpLoad,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct OtlpLoad {
    pub(super) database: String,
    pub(super) table: String,
    pub(super) pipeline: String,
    pub(super) duration_seconds: u64,
    pub(super) warmup_seconds: u64,
    pub(super) rate: u64,
    pub(super) workers: usize,
    pub(super) exporter_shards: usize,
    pub(super) workload: String,
    pub(super) visibility_timeout_seconds: u64,
    pub(super) thresholds: OtlpThresholds,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct OtlpThresholds {
    pub(super) max_candidate_throughput_regression_pct: f64,
    pub(super) max_candidate_mean_latency_regression_pct: f64,
    pub(super) max_failure_count: u64,
}

#[derive(Clone, Debug, Deserialize)]
pub(super) struct StorageConfig {
    pub(super) inspect: bool,
    pub(super) column: String,
    pub(super) root_suffix: Option<String>,
    pub(super) include_metadata_files: bool,
    pub(super) min_files: u64,
    pub(super) min_files_with_column: u64,
    pub(super) require_encodings: Vec<String>,
    pub(super) forbid_encodings: Vec<String>,
    pub(super) max_total_file_size_bytes: Option<u64>,
    pub(super) max_column_compressed_size_bytes: Option<u64>,
    pub(super) max_column_uncompressed_size_bytes: Option<u64>,
    pub(super) max_candidate_total_file_size_regression_pct: Option<f64>,
    pub(super) max_candidate_column_compressed_size_regression_pct: Option<f64>,
    pub(super) max_candidate_column_uncompressed_size_regression_pct: Option<f64>,
}

#[derive(Clone, Debug, Deserialize)]
pub(super) struct ReadBenchConfig {
    pub(super) enabled: bool,
    pub(super) parquetbench: bool,
    pub(super) scanbench: bool,
    pub(super) iterations: u64,
    pub(super) projection: Vec<String>,
    pub(super) parquet_reader: String,
    pub(super) scan_scanner: String,
    pub(super) parallelism: u64,
    pub(super) max_files: Option<usize>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct Query {
    #[serde(default)]
    pub(super) name: Option<String>,
    #[serde(default)]
    pub(super) kind: Option<String>,
    pub(super) query: String,
    /// Prometheus HTTP range query parameters (`kind = "prom_http"` only).
    #[serde(default)]
    pub(super) start: Option<String>,
    #[serde(default)]
    pub(super) end: Option<String>,
    #[serde(default)]
    pub(super) step: Option<String>,
    /// Statements the candidate target executes in the same request before `query`.
    ///
    /// `/v1/sql` gives every request its own session context, so a statement that configures the
    /// session, e.g. `SET experimental_dist_join = true`, only affects the statements of the
    /// request it is sent with. The runner therefore sends these statements and `query` as one
    /// multi-statement SQL string for every request of this query (validation, warmup and
    /// measurement). Only the candidate target runs them, so a base build that does not know the
    /// setting yet still measures the same query without it; use [`Self::base_session_sql`] to
    /// opt the base target in as well.
    #[serde(default)]
    pub(super) candidate_session_sql: Vec<String>,
    /// Statements the base target executes in the same request before `query`.
    ///
    /// Use this to opt the base build into the same session setting as the candidate, e.g. to
    /// compare two rewrite implementations of the same query instead of the rewrite with the
    /// default plan. The candidate keeps using [`Self::candidate_session_sql`].
    #[serde(default)]
    pub(super) base_session_sql: Vec<String>,
    /// Opts the direct-SST targets into waiting for their tables' leader/size reports before any
    /// measurements. Defaults to false.
    #[serde(default)]
    pub(super) require_region_statistics: bool,
    /// An operator that a separate candidate `EXPLAIN ANALYZE` must execute remotely, not in
    /// stage 0. Failure aborts all candidate measurements. Only SQL queries are supported;
    /// the preflight uses the same session prefix but proves only its own execution.
    #[serde(default)]
    pub(super) candidate_remote_operator: Option<String>,
    #[serde(default)]
    pub(super) warmup: usize,
    #[serde(default = "one")]
    pub(super) iterations: usize,
    #[serde(default)]
    pub(super) thresholds: Map<String, Value>,
    /// Whether this query must be planned on the native PromQL route.
    ///
    /// The runner states `query.experimental_native_promql=true` in the request
    /// hints of every request it makes for the query, on every target, and proves
    /// the plan tree of the statement names a `FusedSeries`/`FusedSeriesExec` node
    /// before it records a timing sample. Only a `TQL ANALYZE ... FORMAT JSON`
    /// statement answers that plan tree, so any other statement is a configuration
    /// error.
    #[serde(default, skip_serializing_if = "is_false")]
    pub(super) require_native: bool,
}

impl Query {
    /// The SQL text of one request of this query for the target: the target's session
    /// statements followed by `query`, or just `query`.
    ///
    /// Statements are joined with `;` separators, so both a prefixed and a bare statement stay
    /// valid SQL.
    pub(super) fn request_sql(&self, candidate: bool) -> String {
        let statements = if candidate {
            &self.candidate_session_sql
        } else {
            &self.base_session_sql
        };
        if statements.is_empty() {
            return self.query.clone();
        }
        let prefix = statements
            .iter()
            .map(|statement| statement.trim().trim_end_matches(';'))
            .collect::<Vec<_>>()
            .join(";\n");
        format!("{prefix};\n{}", self.query)
    }
}

const fn one() -> usize {
    1
}

/// Skips the default value of [`Query::require_native`] in reports, so a case
/// that does not declare it serializes as it did before the field existed.
fn is_false(value: &bool) -> bool {
    !*value
}

#[derive(Debug, Serialize)]
pub(super) struct QueryResult {
    pub(super) validation: Vec<Value>,
    pub(super) validation_errors: Vec<Value>,
    pub(super) measurements: Vec<Measurement>,
    pub(super) status: String,
}

#[derive(Debug, Serialize)]
pub(super) struct Measurement {
    pub(super) name: Option<String>,
    pub(super) kind: Option<String>,
    pub(super) iterations: usize,
    pub(super) samples: Vec<Value>,
    pub(super) latency_ms_median: Option<f64>,
    pub(super) latency_ms_p95: Option<f64>,
    pub(super) status: String,
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn query(candidate_session_sql: Vec<&str>) -> Query {
        Query {
            name: Some("q".to_string()),
            kind: Some("sql".to_string()),
            query: "SELECT 1".to_string(),
            start: None,
            end: None,
            step: None,
            candidate_session_sql: candidate_session_sql
                .into_iter()
                .map(ToString::to_string)
                .collect(),
            base_session_sql: Vec::new(),
            require_region_statistics: false,
            candidate_remote_operator: None,
            warmup: 0,
            iterations: 1,
            thresholds: Map::new(),
            require_native: false,
        }
    }

    #[test]
    fn request_sql_prefixes_only_the_candidate() {
        let query = query(vec!["SET experimental_dist_join = true"]);
        assert_eq!(
            query.request_sql(true),
            "SET experimental_dist_join = true;\nSELECT 1"
        );
        // The base target keeps the plain statement unless it has its own prefix.
        assert_eq!(query.request_sql(false), "SELECT 1");
    }

    #[test]
    fn request_sql_prefixes_the_base_session() {
        let mut query = query(vec![]);
        query.base_session_sql = vec!["SET experimental_dist_join = true".to_string()];
        assert_eq!(
            query.request_sql(false),
            "SET experimental_dist_join = true;\nSELECT 1"
        );
        assert_eq!(query.request_sql(true), "SELECT 1");
    }

    #[test]
    fn request_sql_without_a_prefix_is_the_plain_statement() {
        let query = query(vec![]);
        assert_eq!(query.request_sql(true), "SELECT 1");
        assert_eq!(query.request_sql(false), "SELECT 1");
    }

    #[test]
    fn request_sql_normalizes_statement_separators() {
        let query = query(vec![
            "SET experimental_dist_join = true;",
            " SET statement_timeout = '60s' ",
        ]);
        assert_eq!(
            query.request_sql(true),
            "SET experimental_dist_join = true;\nSET statement_timeout = '60s';\nSELECT 1"
        );
    }

    #[test]
    fn query_deserializes_without_session_sql() {
        let query: Query = serde_json::from_value(json!({"query": "SELECT 1"})).unwrap();
        assert!(query.candidate_session_sql.is_empty());
        assert!(query.base_session_sql.is_empty());
    }

    #[test]
    fn query_defaults_to_not_requiring_region_statistics() {
        let query: Query = serde_json::from_value(json!({"query": "SELECT 1"})).unwrap();
        assert!(!query.require_region_statistics);
        let opted_in: Query = serde_json::from_value(json!({
            "query": "SELECT 1",
            "require_region_statistics": true,
        }))
        .unwrap();
        assert!(opted_in.require_region_statistics);
    }

    #[test]
    fn query_defaults_to_no_candidate_remote_operator() {
        let query: Query = serde_json::from_value(json!({"query": "SELECT 1"})).unwrap();
        assert!(query.candidate_remote_operator.is_none());
        let configured: Query = serde_json::from_value(json!({
            "query": "SELECT 1",
            "candidate_remote_operator": "HashJoinExec",
        }))
        .unwrap();
        assert_eq!(
            Some("HashJoinExec"),
            configured.candidate_remote_operator.as_deref()
        );
    }
}
