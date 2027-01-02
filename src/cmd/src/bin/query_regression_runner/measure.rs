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

use std::collections::HashMap;
use std::path::Path;
use std::time::Duration;
use std::{fs, io};

use query::promql::planner::NATIVE_PROMQL_EXTENSION_KEY;
use reqwest::Client;
use serde_json::{Map, Value, json};
use sql::dialect::GreptimeDbDialect;
use sql::parser::{ParseOptions, ParserContext};
use sql::statements::statement::Statement;
use sql::statements::tql::Tql;
use sqlparser::ast::AnalyzeFormat;

use crate::query_regression_runner::model::{
    Measurement, Query, QueryResult, RangeCacheCounters, Scenario, Table,
};
use crate::query_regression_runner::plan::{load_plan, normalize_scenario};
use crate::query_regression_runner::sql::{
    extract_rows, http_post_multi_statement_sql, http_post_prom_range_query, http_post_sql,
    http_post_sql_with_hints, plan_trees_from_response, required_hints, row_u64, row_value,
    sql_ident, sql_string,
};
use crate::query_regression_runner::{MeasureArgs, Result};

/// The plan node names that mark the native fused-series route: the logical
/// extension node and its physical form, the shape `src/query/src/planner.rs`
/// asserts on.
const NATIVE_PROMQL_OPERATORS: [&str; 2] = ["FusedSeries", "FusedSeriesExec"];

/// How long a run waits for the region statistics of the case tables when the scenario sets
/// `require_region_statistics`.
///
/// Datanodes report the role and the size of their regions on every heartbeat (`interval` of the
/// heartbeat options, three seconds by default) and a region is reported as a leader with a
/// non-zero size only after the metasrv granted its lease and the datanode applied the reported
/// role. A rewrite that prices tables by those statistics, like the materialized broadcast join,
/// sees nothing before that, so a case would measure the un-rewritten plan without noticing.
const REGION_STATS_TIMEOUT: Duration = Duration::from_secs(60);
/// Poll interval of [`wait_for_region_statistics`].
const REGION_STATS_POLL_INTERVAL: Duration = Duration::from_secs(1);

pub(super) async fn run_measure(args: MeasureArgs) -> Result<()> {
    if !args.http_timeout.is_finite() || args.http_timeout < 0.0 {
        return Err("--http-timeout must be a non-negative finite number".into());
    }

    let case_path = args.case.canonicalize()?;
    let plan = load_plan(&args.fixture_generator, &case_path)?;
    let case_text = fs::read_to_string(&case_path)?;
    let raw_case: toml::Value = toml::from_str(&case_text)?;
    let case_metadata = raw_case
        .get("case")
        .cloned()
        .unwrap_or(toml::Value::Table(toml::map::Map::new()));
    let case_metadata = serde_json::to_value(case_metadata)?;

    let scenario_value = plan
        .get("scenario")
        .cloned()
        .ok_or("fixture plan has no scenario")?;
    let scenario: Scenario = serde_json::from_value(scenario_value.clone())?;
    let (tables, configured_queries, wait_for_region_stats) = normalize_scenario(scenario)?;
    // A query the runner cannot measure as configured is a case defect, not a target
    // defect: reject it before either target is contacted.
    validate_queries(&case_path, &configured_queries)?;

    let client = Client::builder()
        .timeout(Duration::from_secs_f64(args.http_timeout))
        .build()?;
    // Both targets wait for region statistics when the scenario opts in: the opt-in may apply to
    // either build, and a case without it keeps measuring immediately.
    let base = run_target(
        "base",
        &case_path,
        args.base_http_port,
        &tables,
        &configured_queries,
        &client,
        false,
        wait_for_region_stats,
    )
    .await;
    let candidate = run_target(
        "candidate",
        &case_path,
        args.candidate_http_port,
        &tables,
        &configured_queries,
        &client,
        true,
        wait_for_region_stats,
    )
    .await;
    let thresholds = enforce_thresholds(&configured_queries, &base, &candidate)?;
    let status = if base.status == "failed"
        || candidate.status == "failed"
        || thresholds
            .iter()
            .any(|threshold| threshold["status"] == "failed")
    {
        "failed"
    } else {
        "ok"
    };
    let report = json!({
        "case_path": case_path,
        "case": case_metadata,
        "scenario": scenario_value,
        "queries": configured_queries,
        "query_mode": "endpoint",
        "http_timeout": args.http_timeout,
        "targets": [target_report("base", args.base_http_port, base), target_report("candidate", args.candidate_http_port, candidate)],
        "thresholds": thresholds,
        "status": status,
    });
    let text = format!("{}\n", serde_json::to_string_pretty(&report)?);
    if let Some(path) = args.output {
        fs::write(path, &text)?;
    }
    print!("{text}");
    if status == "failed" {
        std::process::exit(1);
    }
    Ok(())
}

fn target_report(name: &str, http_port: u16, result: QueryResult) -> Value {
    let status = if result.status == "ok" {
        "measured"
    } else {
        "failed"
    };
    json!({
        "name": name,
        "http_port": http_port,
        "validation": result.validation,
        "validation_errors": result.validation_errors,
        "measurements": result.measurements,
        "status": status,
    })
}

/// Routes a configured query to the right endpoint: `prom_http` queries hit
/// the Prometheus HTTP range API (which exercises the Prometheus JSON response
/// builder), everything else goes through `/v1/sql` (including `TQL ANALYZE`).
async fn post_query(client: &Client, port: u16, query: &Query, db: &str, candidate: bool) -> Value {
    post_query_with_hints(
        client,
        port,
        query,
        db,
        candidate,
        required_hints(query).as_deref(),
    )
    .await
}

/// Posts one configured query, stating `hints` on the wire when the caller has
/// any and the target's session statements ahead of the statement when it has
/// them. Every request the runner makes for a query goes through here, so a
/// `require_native` query states its hint on both targets and a session opt-in
/// travels with the statement it affects.
async fn post_query_with_hints(
    client: &Client,
    port: u16,
    query: &Query,
    db: &str,
    candidate: bool,
    hints: Option<&str>,
) -> Value {
    if query.kind.as_deref() == Some("prom_http") {
        http_post_prom_range_query(client, port, query, db, hints).await
    } else {
        let sql = query.request_sql(candidate);
        if sql == query.query {
            http_post_sql_with_hints(client, port, &sql, db, hints).await
        } else {
            // Statements of one request share the session context of that request, which is how
            // a session setting such as `SET experimental_dist_join = true` reaches the query of
            // the same request.
            http_post_multi_statement_sql(client, port, &sql, db).await
        }
    }
}

/// The region statistics of `table`: `(regions, ready_regions)`, where a ready region has an
/// ordinary leader report with a non-zero SST size.
///
/// This is the shape a rewrite that prices tables by region statistics needs, e.g. the cost
/// heuristic of the materialized broadcast join: a region that has not reported, reports no SST
/// bytes, or is not served by a leader makes the statistics of its table unusable. Both counts
/// answer a number for a table without any statistics, so an empty table is a round to retry
/// rather than an unreadable sample.
async fn region_statistics(client: &Client, port: u16, db: &str, table: &str) -> Value {
    let sql = format!(
        "SELECT count(*) AS regions, \
                count(CASE WHEN region_role = 'Leader' AND sst_size > 0 THEN 1 END) \
                    AS ready_regions \
         FROM information_schema.region_statistics \
         WHERE table_id = (SELECT table_id FROM information_schema.tables \
                           WHERE table_schema = {} AND table_name = {})",
        sql_string(db),
        sql_string(table)
    );
    http_post_sql(client, port, &sql, db).await
}

/// What one region statistics sample says about its table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RegionStatisticsVerdict {
    /// Every region of the table is an ordinary leader with a non-zero SST size.
    Ready,
    /// The reported regions are not all ready yet.
    Pending { regions: u64, ready_regions: u64 },
    /// The request failed, or its row carried no counts.
    Unreadable,
}

fn region_statistics_verdict(sample: &Value) -> RegionStatisticsVerdict {
    match sample.get("response").and_then(parse_region_statistics) {
        Some((regions, ready_regions)) if regions > 0 && ready_regions == regions => {
            RegionStatisticsVerdict::Ready
        }
        Some((regions, ready_regions)) => RegionStatisticsVerdict::Pending {
            regions,
            ready_regions,
        },
        None => RegionStatisticsVerdict::Unreadable,
    }
}

/// What one round of [`wait_for_region_statistics`] observed, kept outside the polled future so a
/// timeout still reports the samples and the tables it was waiting for.
#[derive(Default)]
struct RegionStatisticsProgress {
    samples: Vec<Value>,
    pending: Vec<Value>,
}

/// Waits until every table of the case has one leader report with a non-zero SST size per region,
/// and returns the samples of the last round plus an error sample when the statistics did not
/// settle in time.
///
/// The measurement of a query that depends on those statistics would otherwise start before the
/// datanode reported them and silently measure the plan the case is not about. The whole poll loop
/// runs under one deadline, so a slow request cannot stretch the wait by a round each.
async fn wait_for_region_statistics(
    client: &Client,
    port: u16,
    tables: &[Table],
) -> (Vec<Value>, Option<Value>) {
    let mut progress = RegionStatisticsProgress::default();
    let deadline = tokio::time::Instant::now() + REGION_STATS_TIMEOUT;
    let settled = tokio::time::timeout_at(
        deadline,
        poll_region_statistics(client, port, tables, &mut progress),
    )
    .await;
    let error = match settled {
        Ok(None) => return (progress.samples, None),
        Ok(Some(error)) => error,
        Err(_) => json!({
            "sql": "information_schema.region_statistics",
            "phase": "region_statistics",
            "error": format!(
                "region statistics did not settle within {}s",
                REGION_STATS_TIMEOUT.as_secs()
            ),
            "pending": progress.pending,
        }),
    };
    (progress.samples, Some(error))
}

/// Polls the region statistics of `tables` until every table is [`RegionStatisticsVerdict::Ready`],
/// and answers the error sample of a failed request.
async fn poll_region_statistics(
    client: &Client,
    port: u16,
    tables: &[Table],
    progress: &mut RegionStatisticsProgress,
) -> Option<Value> {
    loop {
        progress.samples = Vec::with_capacity(tables.len());
        progress.pending.clear();
        for table in tables {
            let sample = region_statistics(client, port, &table.database, &table.name).await;
            match region_statistics_verdict(&sample) {
                RegionStatisticsVerdict::Ready => {}
                RegionStatisticsVerdict::Pending {
                    regions,
                    ready_regions,
                } => progress.pending.push(json!({
                    "table": table.name,
                    "regions": regions,
                    "ready_regions": ready_regions,
                })),
                RegionStatisticsVerdict::Unreadable => {
                    return Some(json!({
                        "sql": "information_schema.region_statistics",
                        "phase": "region_statistics",
                        "table": table.name,
                        "error": "region statistics query failed",
                        "response": sample.get("response"),
                    }));
                }
            }
            progress.samples.push(with_table(sample, table));
        }
        if progress.pending.is_empty() {
            return None;
        }
        tokio::time::sleep(REGION_STATS_POLL_INTERVAL).await;
    }
}

fn with_table(mut sample: Value, table: &Table) -> Value {
    if let Some(object) = sample.as_object_mut() {
        object.insert("table".to_string(), Value::String(table.name.clone()));
    }
    sample
}

/// The `(regions, ready_regions)` row of a region statistics query.
fn parse_region_statistics(body: &Value) -> Option<(u64, u64)> {
    let rows = extract_rows(body);
    let row = rows.first()?;
    Some((
        row_u64(row, 0, "regions").ok()?,
        row_u64(row, 1, "ready_regions").ok()?,
    ))
}

/// A target result that failed before its measurement loops: the validation samples so far and
/// no measurement at all.
fn failed_before_measurement(validation: Vec<Value>, validation_errors: Vec<Value>) -> QueryResult {
    QueryResult {
        validation,
        validation_errors,
        measurements: Vec::new(),
        status: "failed".to_string(),
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_target(
    target: &str,
    case_path: &Path,
    port: u16,
    tables: &[Table],
    configured_queries: &[Query],
    client: &Client,
    candidate: bool,
    wait_for_region_stats: bool,
) -> QueryResult {
    let mut queries = configured_queries.to_vec();
    if queries.is_empty() {
        queries.push(Query {
            name: Some("count_all".to_string()),
            kind: Some("sql".to_string()),
            query: format!("SELECT count(*) FROM {}", sql_ident(&tables[0].name)),
            start: None,
            end: None,
            step: None,
            warmup: 0,
            iterations: 1,
            thresholds: Map::new(),
            require_native: false,
            base_session_sql: Vec::new(),
            candidate_session_sql: Vec::new(),
            candidate_require_plan_contains: Vec::new(),
        });
    }

    let db = &tables[0].database;
    let mut validation = Vec::new();
    let mut validation_errors = Vec::new();
    if wait_for_region_stats {
        let (stats, error) = wait_for_region_statistics(client, port, tables).await;
        validation.extend(stats);
        if let Some(error) = error {
            // Measuring now would silently time the plan the case is not about.
            validation_errors.push(error);
            return failed_before_measurement(validation, validation_errors);
        }
    }
    for table in tables {
        let sql = format!("SHOW CREATE TABLE {}", sql_ident(&table.name));
        let sample = http_post_sql(client, port, &sql, &table.database).await;
        if !sample["ok"].as_bool().unwrap_or(false) {
            validation_errors.push(json!({
                "sql": sql,
                "error": sample.get("error"),
                "response": sample.get("response"),
            }));
        } else {
            for error in validate_show_create(&sample, table) {
                validation_errors.push(json!({
                    "sql": sql,
                    "error": error,
                    "response": sample.get("response"),
                }));
            }
        }
        validation.push(sample);
    }
    let first = post_query(client, port, &queries[0], db, candidate).await;
    if !first["ok"].as_bool().unwrap_or(false) {
        validation_errors.push(json!({
            "sql": queries[0].query,
            "error": first.get("error"),
            "response": first.get("response"),
        }));
    }
    validation.push(first);

    let mut measurements = Vec::with_capacity(queries.len());
    for query in &queries {
        if query.require_native {
            // Asserted once per target per query, before warmup: a case routed to
            // the legacy planner fails in seconds and reports no latency.
            let outcome = probe_native_route(target, client, port, query, db, candidate).await;
            if !record_native_route_check(case_path, target, query, outcome, &mut validation_errors)
            {
                continue;
            }
        }
        if candidate && !query.candidate_require_plan_contains.is_empty() {
            // The untimed plan of the candidate is asserted once, before warmup: a query whose
            // rewrite did not fire is reported instead of being timed as another plan. The base
            // sends no opt-in, so it asserts no plan.
            let outcome = probe_plan_nodes(client, port, query, db).await;
            if !record_plan_check(case_path, target, query, outcome, &mut validation_errors) {
                continue;
            }
        }
        for _ in 0..query.warmup {
            let warmup = post_query(client, port, query, db, candidate).await;
            if !warmup["ok"].as_bool().unwrap_or(false) {
                validation_errors.push(json!({
                    "sql": query.query,
                    "phase": "warmup",
                    "error": warmup.get("error"),
                    "response": warmup.get("response"),
                }));
            }
        }
        let mut samples = Vec::with_capacity(query.iterations);
        let mut good_latencies = Vec::with_capacity(query.iterations);
        for _ in 0..query.iterations {
            let mut sample = post_query(client, port, query, db, candidate).await;
            let execution_time = sample
                .get("response")
                .and_then(|response| {
                    extract_execution_time_for_kind(query.kind.as_deref(), response)
                })
                .cloned()
                .unwrap_or(Value::Null);
            sample
                .as_object_mut()
                .expect("HTTP samples are objects")
                .insert("execution_time_ms".to_string(), execution_time);
            if sample["ok"].as_bool().unwrap_or(false) {
                good_latencies.push(sample["latency_ms"].as_f64().unwrap_or_default());
            }
            samples.push(sample);
        }
        let median = (!good_latencies.is_empty()).then(|| median(&good_latencies));
        let p95 = (!good_latencies.is_empty()).then(|| percentile(&good_latencies, 95.0));
        let status = if good_latencies.len() == samples.len() {
            "ok"
        } else {
            "failed"
        };
        // Every sample is timed and recorded before this pass, so reading the
        // plan text out of the recorded responses cannot inflate a latency.
        let range_cache = range_cache_counters(&samples);
        measurements.push(Measurement {
            name: query.name.clone(),
            kind: query.kind.clone(),
            iterations: samples.len(),
            samples,
            latency_ms_median: median,
            latency_ms_p95: p95,
            status: status.to_string(),
            range_cache,
        });
    }
    let failed = !validation_errors.is_empty() || measurements.iter().any(|m| m.status == "failed");
    QueryResult {
        validation,
        validation_errors,
        measurements,
        status: if failed { "failed" } else { "ok" }.to_string(),
    }
}

/// What one failed native-route assertion observed on one target.
struct NativeRouteFailure {
    /// The plan tree that response carried, or the whole body when it carried none.
    observed: String,
    /// What went wrong, before the case, query, and target identification is added.
    reason: String,
}

/// Whether a statement is a `TQL ANALYZE ... FORMAT JSON` form, whose own response
/// carries the plan tree of the statement.
///
/// The statement is parsed rather than pattern-matched as text: only the parser
/// knows whether those keywords belong to the statement or to a comment, and only
/// `FORMAT JSON` makes the response a plan tree instead of plan text lines.
fn is_tql_plan_statement(statement: &str) -> bool {
    let Ok(mut statements) = ParserContext::create_with_dialect(
        statement,
        &GreptimeDbDialect {},
        ParseOptions::default(),
    ) else {
        return false;
    };
    statements.len() == 1
        && matches!(
            statements.pop(),
            Some(Statement::Tql(Tql::Analyze(analyze)))
                if analyze.format == Some(AnalyzeFormat::JSON)
        )
}

/// Whether a JSON plan tree names the native fused-series operator.
///
/// Only a node's own `name` counts. `param` holds the rest of that plan line,
/// where a label value or a filter can spell anything, so it is never read.
fn plan_tree_names_native(tree: &Value) -> bool {
    match tree {
        Value::Object(node) => {
            node.get("name")
                .and_then(Value::as_str)
                .is_some_and(is_native_operator_name)
                || node
                    .get("children")
                    .and_then(Value::as_array)
                    .is_some_and(|children| children.iter().any(plan_tree_names_native))
        }
        Value::Array(nodes) => nodes.iter().any(plan_tree_names_native),
        _ => false,
    }
}

/// Whether a plan node name is the native fused-series operator.
///
/// A name may carry the rest of its plan line (`FusedSeriesExec metrics=[]`), so
/// the operator has to match as a whole word.
fn is_native_operator_name(name: &str) -> bool {
    NATIVE_PROMQL_OPERATORS.iter().any(|operator| {
        name.strip_prefix(operator).is_some_and(|rest| {
            rest.chars()
                .next()
                .is_none_or(|character| !character.is_alphanumeric() && character != '_')
        })
    })
}

/// The name of a query in messages: its declared name, or its statement.
fn query_label(query: &Query) -> &str {
    query.name.as_deref().unwrap_or(&query.query)
}

/// Rejects queries whose configuration the runner cannot honour, before either target is
/// contacted: a case defect must stop the run instead of being measured as a different query.
///
/// Two kinds of combination cannot work:
///
/// * `require_native` needs both the plan tree of its own statement and the request hints of
///   every request. Only `TQL ANALYZE ... FORMAT JSON` answers that plan tree, and a request that
///   carries session statements ahead of it is answered in the default multi-statement format
///   without the hints, so the assertion would read a response that can prove nothing.
/// * `prom_http` sends a Prometheus range query, which carries no session statements and answers
///   no plan, so both a session prefix and a plan requirement would be silently ignored.
fn validate_queries(case_path: &Path, queries: &[Query]) -> Result<()> {
    for query in queries {
        let label = query_label(query);
        let prom_http = query.kind.as_deref() == Some("prom_http");
        let session_sql =
            !query.session_sql(true).is_empty() || !query.session_sql(false).is_empty();
        let plan_required = !query.candidate_require_plan_contains.is_empty();
        if query.require_native && (prom_http || !is_tql_plan_statement(&query.query)) {
            return Err(format!(
                "case {}: query `{}` declares require_native but is not a `TQL ANALYZE ... FORMAT \
                 JSON` request to `/v1/sql`; only that statement answers the plan tree of the \
                 query being timed, so nothing else can prove the native route",
                case_path.display(),
                label,
            )
            .into());
        }
        if query.require_native && session_sql {
            return Err(format!(
                "case {}: query `{}` declares require_native together with session statements; a \
                 request that carries statements ahead of the query is answered in the default \
                 multi-statement format without the native-route hints, so it proves nothing",
                case_path.display(),
                label,
            )
            .into());
        }
        if prom_http && session_sql {
            return Err(format!(
                "case {}: query `{}` is a prom_http query with session statements; the Prometheus \
                 range request carries none, so the statements would be silently ignored",
                case_path.display(),
                label,
            )
            .into());
        }
        if plan_required && (prom_http || query.require_native) {
            return Err(format!(
                "case {}: query `{}` declares a plan requirement but cannot be explained with \
                 `EXPLAIN ANALYZE`: a prom_http query sends no SQL to explain, and a \
                 require_native query already proves the plan tree of its own statement",
                case_path.display(),
                label,
            )
            .into());
        }
    }
    Ok(())
}

/// Proves one `require_native` query runs on the native fused-series route on one
/// target.
///
/// The assertion runs the same statement one extra time before any timing sample,
/// with the same hint, and reads the plan tree out of that untimed response.
async fn probe_native_route(
    target: &str,
    client: &Client,
    port: u16,
    query: &Query,
    db: &str,
    candidate: bool,
) -> std::result::Result<(), NativeRouteFailure> {
    let hints = required_hints(query);
    let sample = post_query_with_hints(client, port, query, db, candidate, hints.as_deref()).await;
    if !sample["ok"].as_bool().unwrap_or(false) {
        return Err(NativeRouteFailure {
            observed: sample
                .get("response")
                .map(response_text)
                .unwrap_or_default(),
            reason: request_failure_reason(target, &sample),
        });
    }
    native_route_verdict(&sample["response"]).map_err(|reason| NativeRouteFailure {
        observed: sample
            .get("response")
            .map(response_text)
            .unwrap_or_default(),
        reason,
    })
}

/// Whether one analyze response proves the native route, or why it does not.
fn native_route_verdict(body: &Value) -> std::result::Result<(), String> {
    const NOT_A_TREE: &str = "its response was not a JSON plan tree, so it names no plan node; \
                              the statement must be `TQL ANALYZE ... FORMAT JSON`";
    let Some(trees) = plan_trees_from_response(body) else {
        return Err(NOT_A_TREE.to_string());
    };
    if trees.iter().any(plan_tree_names_native) {
        Ok(())
    } else {
        Err(format!(
            "its plan tree names no {} node, so it took the legacy path",
            native_operator_list()
        ))
    }
}

/// Records one query's native-route outcome on one target.
///
/// Returns whether the target may time the query: a failed assertion records a
/// `validation_errors` entry and skips the query, so the target reports no
/// benchmark measurement for a query that ran on the legacy route.
fn record_native_route_check(
    case_path: &Path,
    target: &str,
    query: &Query,
    outcome: std::result::Result<(), NativeRouteFailure>,
    validation_errors: &mut Vec<Value>,
) -> bool {
    let Err(failure) = outcome else {
        return true;
    };
    let message = format!(
        "case {}: query `{}` on the {target} target must be planned on the native PromQL route, \
         but {}; expected a plan node named {}",
        case_path.display(),
        query_label(query),
        failure.reason,
        native_operator_list(),
    );
    validation_errors.push(json!({
        "sql": query.query,
        "error": message,
        "response": plan_excerpt(&failure.observed),
    }));
    false
}

/// The accepted plan node names, for a failure message.
fn native_operator_list() -> String {
    NATIVE_PROMQL_OPERATORS.join(" or ")
}

/// Proves that the untimed plan of one query on the candidate names every node of
/// [`Query::candidate_require_plan_contains`].
///
/// The statement is explained with the candidate's session statements in the same request, so a
/// query whose plan depends on a session opt-in is explained with that opt-in. The explain runs
/// once before any timing sample, and only the stage-0 plan is read: that is the frontend plan,
/// the only place a frontend rewrite adds a node to.
async fn probe_plan_nodes(
    client: &Client,
    port: u16,
    query: &Query,
    db: &str,
) -> std::result::Result<(), PlanNodeFailure> {
    let sql = query.explain_sql(true);
    // A request with statements ahead of the explain is answered in the default multi-statement
    // format, which the `json` format of a single statement rejects.
    let sample = if query.session_sql(true).is_empty() {
        http_post_sql(client, port, &sql, db).await
    } else {
        http_post_multi_statement_sql(client, port, &sql, db).await
    };
    if !sample["ok"].as_bool().unwrap_or(false) {
        return Err(PlanNodeFailure {
            sql,
            observed: sample
                .get("response")
                .map(response_text)
                .unwrap_or_default(),
            reason: format!(
                "the `EXPLAIN ANALYZE` request failed ({})",
                request_status(&sample)
            ),
        });
    }
    plan_node_verdict(&sample["response"], &query.candidate_require_plan_contains).map_err(
        |reason| PlanNodeFailure {
            sql,
            observed: sample
                .get("response")
                .map(response_text)
                .unwrap_or_default(),
            reason,
        },
    )
}

/// What one failed plan requirement observed on one target.
struct PlanNodeFailure {
    /// The explained statement, so the report shows the request the verdict is about.
    sql: String,
    /// The response body, short enough for a report entry.
    observed: String,
    /// What went wrong, before the case, query, and target identification is added.
    reason: String,
}

/// Whether an `EXPLAIN ANALYZE` response names every `required` node in its stage-0 plan, or why
/// it does not.
fn plan_node_verdict(body: &Value, required: &[String]) -> std::result::Result<(), String> {
    let Some(plan) = stage_plan_text(body) else {
        return Err("its response carried no stage-0 plan, so it names no plan node".to_string());
    };
    let missing = required
        .iter()
        .filter(|name| !plan_text_names(&plan, name))
        .map(String::as_str)
        .collect::<Vec<_>>();
    if missing.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "its stage-0 plan names no {} node",
            missing.join(" or ")
        ))
    }
}

/// The stage-0 plan text of an `EXPLAIN ANALYZE` response body.
///
/// The analyze result carries one row per `(stage, node)` pair plus a trailing `Total rows` row.
/// Stage 0 is the plan the frontend ran, with the sub-stage metrics of every merge scan reported
/// under stage 1.
fn stage_plan_text(body: &Value) -> Option<String> {
    extract_rows(body).into_iter().find_map(|row| {
        if row_u64(&row, 0, "stage").ok()? != 0 || row_u64(&row, 1, "node").ok()? != 0 {
            return None;
        }
        row_value(&row, 2, "plan")
            .and_then(Value::as_str)
            .map(ToString::to_string)
    })
}

/// Whether `plan` names a node called `name`, as the first word of a plan line.
///
/// A plan line starts with its node name and continues with the rest of the line, so a name that
/// only appears inside a node's parameters — a filter predicate, a label value — is not a node.
fn plan_text_names(plan: &str, name: &str) -> bool {
    plan.lines().any(|line| {
        let Some(rest) = line.trim_start().strip_prefix(name) else {
            return false;
        };
        rest.chars().next().is_none_or(is_plan_separator)
    })
}

fn is_plan_separator(character: char) -> bool {
    !character.is_alphanumeric() && character != '_'
}

/// Records one query's plan requirement on one target.
///
/// Returns whether the target may time the query: a failed requirement records a
/// `validation_errors` entry and skips the query, so the target reports no benchmark measurement
/// for a query whose plan is not the one the case is about.
fn record_plan_check(
    case_path: &Path,
    target: &str,
    query: &Query,
    outcome: std::result::Result<(), PlanNodeFailure>,
    validation_errors: &mut Vec<Value>,
) -> bool {
    let Err(failure) = outcome else {
        return true;
    };
    let message = format!(
        "case {}: query `{}` on the {target} target must name {} in its `EXPLAIN ANALYZE` plan, \
         but {}",
        case_path.display(),
        query_label(query),
        query.candidate_require_plan_contains.join(" and "),
        failure.reason,
    );
    validation_errors.push(json!({
        "sql": failure.sql,
        "error": message,
        "response": plan_excerpt(&failure.observed),
    }));
    false
}

/// Explains a failed hint-bearing request, including the base-binary hazard: an
/// unknown `query.*` option is a hard error, so a target whose binary predates the
/// option fails here instead of silently planning the legacy route.
fn request_failure_reason(target: &str, sample: &Value) -> String {
    format!(
        "the request failed ({}); the {target} binary may predate \
         `{NATIVE_PROMQL_EXTENSION_KEY}`, and require_native needs a base that supports it",
        request_status(sample)
    )
}

/// How a failed sample failed: its HTTP status, or its transport error.
fn request_status(sample: &Value) -> String {
    match sample.get("status").and_then(Value::as_u64) {
        Some(status) => format!("HTTP {status}"),
        None => sample
            .get("error")
            .and_then(Value::as_str)
            .unwrap_or("no response")
            .to_string(),
    }
}

/// The beginning of a plan or response body, short enough for a report entry.
fn plan_excerpt(text: &str) -> String {
    const MAX_CHARS: usize = 1200;
    match text.char_indices().nth(MAX_CHARS) {
        Some((index, _)) => format!("{}…", &text[..index]),
        None => text.to_string(),
    }
}

/// The range result cache counters one response's plan carried, or [`None`]
/// when it carried none.
///
/// A verbose region scan prints `"range_cache_hit":N` and `"range_cache_miss":N`
/// only for a non-zero counter, so a plan without either key holds no evidence
/// at all: a cold scan always prints its misses.
fn range_cache_counts(response: &Value) -> Option<(u64, u64)> {
    let mut hits = None;
    let mut misses = None;
    for line in plan_lines(response) {
        for (key, total) in [
            ("range_cache_hit", &mut hits),
            ("range_cache_miss", &mut misses),
        ] {
            if let Some(value) = counter_in_text(&line, key) {
                *total = Some(total.unwrap_or(0) + value);
            }
        }
    }
    (hits.is_some() || misses.is_some()).then(|| (hits.unwrap_or(0), misses.unwrap_or(0)))
}

/// The rest of every plan line one response carries.
///
/// A `FORMAT JSON` response answers each plan cell as a serialized `JsonMetrics`
/// tree, whose nodes keep the rest of their plan line in `param`; the raw cell
/// text spells a counter `\"range_cache_hit\":10`, which no `"key":` scan sees. A
/// plan that is not JSON keeps its counters in the cell itself, which is read as
/// it is.
fn plan_lines(response: &Value) -> Vec<String> {
    if let Some(trees) = plan_trees_from_response(response) {
        let mut lines = Vec::new();
        for tree in &trees {
            collect_node_params(tree, &mut lines);
        }
        return lines;
    }
    response
        .get("data")
        .and_then(Value::as_array)
        .map(|rows| {
            rows.iter()
                .filter_map(|row| row.get("plan").and_then(Value::as_str))
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

/// Appends the `param` of every node of one plan tree, descending into `children`.
fn collect_node_params(tree: &Value, lines: &mut Vec<String>) {
    match tree {
        Value::Object(node) => {
            if let Some(param) = node.get("param").and_then(Value::as_str) {
                lines.push(param.to_string());
            }
            if let Some(children) = node.get("children").and_then(Value::as_array) {
                for child in children {
                    collect_node_params(child, lines);
                }
            }
        }
        Value::Array(nodes) => {
            for node in nodes {
                collect_node_params(node, lines);
            }
        }
        _ => {}
    }
}

/// Sums every integer a plan text prints after `"key":`.
fn counter_in_text(text: &str, key: &str) -> Option<u64> {
    let marker = format!("\"{key}\":");
    let mut total = None;
    let mut rest = text;
    while let Some(at) = rest.find(&marker) {
        rest = &rest[at + marker.len()..];
        let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
        if let Ok(value) = digits.parse::<u64>() {
            total = Some(total.unwrap_or(0) + value);
        }
    }
    total
}

/// The per-iteration range result cache state of one measurement, or [`None`]
/// when no iteration's response carried those counters.
fn range_cache_counters(samples: &[Value]) -> Option<RangeCacheCounters> {
    let per_iteration = samples
        .iter()
        .map(|sample| sample.get("response").and_then(range_cache_counts))
        .collect::<Vec<_>>();
    if per_iteration.iter().all(Option::is_none) {
        return None;
    }
    Some(RangeCacheCounters {
        hits_per_iteration: per_iteration
            .iter()
            .map(|counts| counts.map(|counts| counts.0))
            .collect(),
        misses_per_iteration: per_iteration
            .iter()
            .map(|counts| counts.map(|counts| counts.1))
            .collect(),
        total_hits: per_iteration.iter().flatten().map(|counts| counts.0).sum(),
        total_misses: per_iteration.iter().flatten().map(|counts| counts.1).sum(),
        unmeasured_iterations: per_iteration
            .iter()
            .filter(|counts| counts.is_none())
            .count(),
    })
}

fn validate_show_create(result: &Value, table: &Table) -> Vec<&'static str> {
    let text = result
        .get("response")
        .map(response_text)
        .unwrap_or_default()
        .to_lowercase();
    let mut errors = Vec::new();
    if !text.contains(&table.name.to_lowercase()) {
        errors.push("SHOW CREATE output does not contain table name");
    }
    if table.validate_show_create_engine && (!text.contains("engine") || !text.contains("mito")) {
        errors.push("SHOW CREATE output does not mention ENGINE=mito");
    }
    if table.append_mode.is_some() && !text.contains("append_mode") {
        errors.push("SHOW CREATE output does not mention append_mode");
    }
    if table.sst_format.is_some() && !text.contains("sst_format") {
        errors.push("SHOW CREATE output does not mention sst_format");
    }
    errors
}

fn response_text(body: &Value) -> String {
    body.as_str()
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| serde_json::to_string(body).unwrap_or_default())
}

fn extract_execution_time_for_kind<'a>(kind: Option<&str>, body: &'a Value) -> Option<&'a Value> {
    if kind == Some("prom_http") {
        None
    } else {
        extract_execution_time(body)
    }
}

fn extract_execution_time(body: &Value) -> Option<&Value> {
    match body {
        Value::Object(map) => {
            for key in ["execution_time_ms", "execution_time", "elapsed"] {
                if let Some(value) = map.get(key) {
                    return Some(value);
                }
            }
            map.values().find_map(extract_execution_time)
        }
        Value::Array(values) => values.iter().find_map(extract_execution_time),
        _ => None,
    }
}

pub(super) fn median(values: &[f64]) -> f64 {
    let mut ordered = values.to_vec();
    ordered.sort_by(f64::total_cmp);
    let middle = ordered.len() / 2;
    if ordered.len().is_multiple_of(2) {
        (ordered[middle - 1] + ordered[middle]) / 2.0
    } else {
        ordered[middle]
    }
}

fn percentile(values: &[f64], pct: f64) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    let mut ordered = values.to_vec();
    ordered.sort_by(f64::total_cmp);
    let index = round_ties_even((pct / 100.0) * (ordered.len() - 1) as f64)
        .clamp(0, ordered.len() as isize - 1) as usize;
    ordered[index]
}

pub(super) fn round_ties_even(value: f64) -> isize {
    let floor = value.floor();
    let fraction = value - floor;
    if fraction < 0.5 {
        floor as isize
    } else if fraction > 0.5 {
        floor as isize + 1
    } else if (floor as isize) % 2 == 0 {
        floor as isize
    } else {
        floor as isize + 1
    }
}

/// The threshold that requires the candidate to be faster: the share of the base
/// median latency it has to save. A feature case sets it so a feature that did not
/// take effect fails instead of passing with base-equal latency.
const MIN_CANDIDATE_LATENCY_SPEEDUP_PCT: &str = "min_candidate_latency_speedup_pct";

fn enforce_thresholds(
    queries: &[Query],
    base: &QueryResult,
    candidate: &QueryResult,
) -> Result<Vec<Value>> {
    let base_by_name: HashMap<_, _> = base
        .measurements
        .iter()
        .map(|measurement| (measurement.name.as_deref(), measurement))
        .collect();
    let mut results = Vec::new();
    for candidate_measurement in &candidate.measurements {
        let query = queries
            .iter()
            .find(|query| query.name == candidate_measurement.name);
        let thresholds = query.map_or_else(Map::new, |query| query.thresholds.clone());
        let base_measurement = base_by_name.get(&candidate_measurement.name.as_deref());
        if let Some(limit) = thresholds
            .get("max_candidate_latency_regression_pct")
            .filter(|value| !value.is_null())
            .map(value_as_f64)
            .transpose()?
        {
            let result = match base_measurement {
                None => {
                    json!({"query": candidate_measurement.name, "threshold": "max_candidate_latency_regression_pct", "status": "failed", "reason": "missing base measurement"})
                }
                Some(base) if matches!(base.latency_ms_median, None | Some(0.0)) => {
                    json!({"query": candidate_measurement.name, "threshold": "max_candidate_latency_regression_pct", "status": "failed", "reason": "base median latency is missing or zero", "base_latency_ms_median": base.latency_ms_median})
                }
                Some(_) if candidate_measurement.latency_ms_median.is_none() => {
                    json!({"query": candidate_measurement.name, "threshold": "max_candidate_latency_regression_pct", "status": "failed", "reason": "missing candidate measurement"})
                }
                Some(base) => {
                    let actual = (candidate_measurement.latency_ms_median.unwrap()
                        - base.latency_ms_median.unwrap())
                        / base.latency_ms_median.unwrap()
                        * 100.0;
                    json!({"query": candidate_measurement.name, "threshold": "max_candidate_latency_regression_pct", "status": if actual <= limit { "passed" } else { "failed" }, "actual_pct": actual, "limit_pct": limit})
                }
            };
            results.push(result);
        }
        if let Some(limit) = thresholds
            .get(MIN_CANDIDATE_LATENCY_SPEEDUP_PCT)
            .filter(|value| !value.is_null())
            .map(value_as_f64)
            .transpose()?
        {
            let result = match base_measurement {
                None => {
                    json!({"query": candidate_measurement.name, "threshold": MIN_CANDIDATE_LATENCY_SPEEDUP_PCT, "status": "failed", "reason": "missing base measurement"})
                }
                Some(base) if matches!(base.latency_ms_median, None | Some(0.0)) => {
                    json!({"query": candidate_measurement.name, "threshold": MIN_CANDIDATE_LATENCY_SPEEDUP_PCT, "status": "failed", "reason": "base median latency is missing or zero", "base_latency_ms_median": base.latency_ms_median})
                }
                Some(_) if candidate_measurement.latency_ms_median.is_none() => {
                    json!({"query": candidate_measurement.name, "threshold": MIN_CANDIDATE_LATENCY_SPEEDUP_PCT, "status": "failed", "reason": "missing candidate measurement"})
                }
                Some(base) => {
                    let actual = (base.latency_ms_median.unwrap()
                        - candidate_measurement.latency_ms_median.unwrap())
                        / base.latency_ms_median.unwrap()
                        * 100.0;
                    json!({"query": candidate_measurement.name, "threshold": MIN_CANDIDATE_LATENCY_SPEEDUP_PCT, "status": if actual >= limit { "passed" } else { "failed" }, "actual_pct": actual, "limit_pct": limit})
                }
            };
            results.push(result);
        }
        for key in thresholds.keys().filter(|key| {
            *key != "max_candidate_latency_regression_pct"
                && *key != MIN_CANDIDATE_LATENCY_SPEEDUP_PCT
        }) {
            results.push(json!({"query": candidate_measurement.name, "threshold": key, "status": "failed", "reason": "unsupported threshold"}));
        }
    }
    Ok(results)
}

fn value_as_f64(value: &Value) -> Result<f64> {
    value.as_f64().ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidData, "threshold must be numeric").into()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn median_and_p95_match_python() {
        assert_eq!(median(&[1.0, 8.0, 3.0, 4.0]), 3.5);
        assert_eq!(
            percentile(
                &[0.0, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0],
                95.0
            ),
            10.0
        );
        assert_eq!(percentile(&[], 95.0), 0.0);
    }

    #[test]
    fn finds_nested_execution_time_in_priority_order() {
        let body = json!({"output": [{"elapsed": 3}], "execution_time": 2});
        assert_eq!(extract_execution_time(&body), Some(&json!(2)));
        assert_eq!(
            extract_execution_time(&json!({"output": [{"elapsed": 3}]})),
            Some(&json!(3))
        );
    }

    #[test]
    fn parses_region_statistics_counts() {
        let body = json!({
            "output": [{
                "records": {
                    "schema": {"column_schemas": [
                        {"name": "regions", "data_type": "UInt64"},
                        {"name": "ready_regions", "data_type": "UInt64"}
                    ]},
                    "rows": [[1, 1]],
                    "total_rows": 1
                }
            }]
        });
        assert_eq!(Some((1, 1)), parse_region_statistics(&body));
        assert_eq!(
            Some((2, 0)),
            parse_region_statistics(&json!({"data": [[2, 0]]}))
        );
        // A body without a row is not the shape the query answers.
        assert_eq!(
            None,
            parse_region_statistics(&json!({"output": [{"records": {"rows": []}}]}))
        );
    }

    #[test]
    fn region_statistics_verdict_retries_an_empty_table() {
        let sample = |body: Value| json!({"ok": true, "response": body});
        // A table without region statistics answers one row of zero counts: `count(...)` answers 0
        // where `sum(...)` answered `NULL`, so the round is pending instead of unreadable.
        assert_eq!(
            RegionStatisticsVerdict::Pending {
                regions: 0,
                ready_regions: 0,
            },
            region_statistics_verdict(&sample(json!({"data": [[0, 0]]})))
        );
        assert_eq!(
            RegionStatisticsVerdict::Pending {
                regions: 2,
                ready_regions: 1,
            },
            region_statistics_verdict(&sample(json!({"data": [[2, 1]]})))
        );
        assert_eq!(
            RegionStatisticsVerdict::Ready,
            region_statistics_verdict(&sample(json!({"data": [[2, 2]]})))
        );
        // A failed request answers no counts, which is not a table to wait for.
        assert_eq!(
            RegionStatisticsVerdict::Unreadable,
            region_statistics_verdict(&json!({"ok": false, "error": "connection refused"}))
        );
    }

    #[test]
    fn prom_http_does_not_extract_execution_time_from_response() {
        let response = json!({
            "data": {
                "result": [{"metric": {"job": "api", "elapsed": "label"}}],
                "elapsed": 42
            }
        });
        assert_eq!(
            extract_execution_time_for_kind(Some("prom_http"), &response),
            None
        );
        assert_eq!(
            extract_execution_time_for_kind(Some("sql"), &response),
            Some(&json!(42))
        );
    }

    #[test]
    fn threshold_rejects_unknown_keys_and_zero_base() {
        let query = Query {
            name: Some("q".to_string()),
            kind: None,
            query: "SELECT 1".to_string(),
            start: None,
            end: None,
            step: None,
            warmup: 0,
            iterations: 1,
            thresholds: Map::from_iter([
                ("max_candidate_latency_regression_pct".to_string(), json!(0)),
                ("other".to_string(), json!(1)),
            ]),
            require_native: false,
            base_session_sql: Vec::new(),
            candidate_session_sql: Vec::new(),
            candidate_require_plan_contains: Vec::new(),
        };
        let measurement = |median| Measurement {
            name: Some("q".to_string()),
            kind: None,
            iterations: 1,
            samples: vec![],
            latency_ms_median: median,
            latency_ms_p95: median,
            status: "ok".to_string(),
            range_cache: None,
        };
        let base = QueryResult {
            validation: vec![],
            validation_errors: vec![],
            measurements: vec![measurement(Some(0.0))],
            status: "ok".to_string(),
        };
        let candidate = QueryResult {
            validation: vec![],
            validation_errors: vec![],
            measurements: vec![measurement(Some(1.0))],
            status: "ok".to_string(),
        };
        let results = enforce_thresholds(&[query], &base, &candidate).unwrap();
        assert_eq!(
            results[0]["reason"],
            "base median latency is missing or zero"
        );
        assert_eq!(results[1]["reason"], "unsupported threshold");
    }

    fn native_query(kind: Option<&str>, query: &str) -> Query {
        let range_parameter =
            |value: &'static str| (kind == Some("prom_http")).then(|| value.to_string());
        Query {
            name: Some("native_range".to_string()),
            kind: kind.map(ToString::to_string),
            query: query.to_string(),
            start: range_parameter("1704067200"),
            end: range_parameter("1704070800"),
            step: range_parameter("15s"),
            warmup: 0,
            iterations: 1,
            thresholds: Map::new(),
            require_native: true,
            base_session_sql: Vec::new(),
            candidate_session_sql: Vec::new(),
            candidate_require_plan_contains: Vec::new(),
        }
    }

    /// An `ANALYZE ... FORMAT JSON` response body in the shape `format=json`
    /// answers: one object per row keyed by column name.
    fn analyze_body(cells: &[&str]) -> Value {
        json!({
            "data": cells
                .iter()
                .enumerate()
                .map(|(node, cell)| json!({"stage": 0, "node": node, "plan": cell}))
                .collect::<Vec<_>>(),
            "execution_time_ms": 3,
        })
    }

    /// One plan tree node, as `ANALYZE ... FORMAT JSON` prints it.
    fn plan_node(name: &str, param: &str, children: Vec<Value>) -> Value {
        json!({
            "name": name,
            "param": param,
            "output_rows": 4,
            "elapsed_compute": 7,
            "metrics": {},
            "children": children,
        })
    }

    /// The evidence pipeline [`probe_native_route`] applies to one response body.
    fn plans_native(body: &Value) -> bool {
        plan_trees_from_response(body).is_some_and(|trees| trees.iter().any(plan_tree_names_native))
    }

    #[test]
    fn native_plan_classification_reads_the_tree_node_names() {
        // The physical operator as its own node, and the logical extension node as
        // a node an operator runs inside itself. The analyze result always ends
        // with a plain-text `Total rows` cell, which is not evidence either way.
        let fused = plan_node(
            "FusedSeriesExec",
            "metric=some_metric",
            vec![plan_node("SeriesScan", "region=0", vec![])],
        )
        .to_string();
        let repartition = plan_node("SeriesRepartitionExec", "", vec![]).to_string();
        assert!(plans_native(&analyze_body(&[
            &fused,
            &repartition,
            "Total rows: 580"
        ])));

        let logical = plan_node(
            "CooperativeExec",
            "",
            vec![plan_node("FusedSeries", "metric=some_metric", vec![])],
        )
        .to_string();
        assert!(plans_native(&analyze_body(&[&logical, "Total rows: 4"])));
        assert!(
            native_route_verdict(&analyze_body(&[&fused, &repartition, "Total rows: 580"])).is_ok()
        );

        // A name may carry the rest of its plan line.
        let named_with_metrics =
            plan_node("FusedSeriesExec metrics=[]", "metric=m", vec![]).to_string();
        assert!(plans_native(&analyze_body(&[
            &named_with_metrics,
            "Total rows: 4"
        ])));

        // A legacy tree names no fused node at any depth.
        let legacy = plan_node(
            "PromInstantManipulateExec",
            "range=[0..10000]",
            vec![plan_node(
                "PromSeriesDivideExec",
                "tags=[\"host\"]",
                vec![plan_node("MergeScanExec", "peers=[]", vec![])],
            )],
        )
        .to_string();
        let body = analyze_body(&[&legacy, "Total rows: 580"]);
        assert!(!plans_native(&body));
        let reason = native_route_verdict(&body).unwrap_err();
        assert!(
            reason.contains("names no FusedSeries or FusedSeriesExec node"),
            "{reason}"
        );
    }

    #[test]
    fn native_plan_classification_never_reads_the_param_of_a_node() {
        // The marker in a node's `param` is the rest of a plan line: a filter or a
        // label value can spell it, so it is not evidence of the operator.
        let filtered =
            plan_node("TableScan", "m, filter=FusedSeries IS NOT NULL", vec![]).to_string();
        assert!(!plans_native(&analyze_body(&[&filtered, "Total rows: 4"])));

        let filtered_exec = plan_node(
            "Filter",
            "FusedSeriesExec = 1",
            vec![plan_node("SeriesScan", "metric=FusedSeries_x", vec![])],
        )
        .to_string();
        assert!(!plans_native(&analyze_body(&[
            &filtered_exec,
            "Total rows: 4"
        ])));

        // A name that only starts with the operator text is a different node.
        let similar = plan_node("FusedSeriesExtraExec", "metric=some_metric", vec![]).to_string();
        assert!(!plans_native(&analyze_body(&[&similar, "Total rows: 4"])));
    }

    #[test]
    fn native_plan_classification_fails_closed_without_a_plan_tree() {
        // A text plan cell is not a tree, so it proves no node; the same holds for
        // a body without a readable `plan` column.
        let text_only = json!({"data": [{"plan": "Total rows: 1"}]});
        assert!(plan_trees_from_response(&text_only).is_none());
        assert!(!plans_native(&text_only));
        let reason = native_route_verdict(&text_only).unwrap_err();
        assert!(reason.contains("was not a JSON plan tree"), "{reason}");
        assert!(reason.contains("TQL ANALYZE ... FORMAT JSON"), "{reason}");
        assert!(!plans_native(
            &json!({"data": [{"plan": "CooperativeExec\n  FusedSeriesExec"}]})
        ));
        assert!(!plans_native(&json!({"data": [{"note": "FusedSeries"}]})));
        assert!(!plans_native(&json!({"data": []})));
        assert!(!plans_native(
            &json!({"output": [{"rows": [["FusedSeries"]]}]})
        ));
    }

    #[test]
    fn require_native_query_must_be_a_tql_analyze_format_json_statement() {
        let case_path = Path::new("tests/perf/query_cases/prom_native/case.toml");
        for (kind, statement) in [
            (Some("prom_http"), "rate(some_metric[5m])"),
            (Some("sql"), "TQL EVAL (0, 10, '5s') some_metric"),
            (Some("sql"), "SELECT count(*) FROM t"),
            // The concrete false pass: a commented-out keyword in front of a
            // statement that echoes the marker.
            (
                Some("sql"),
                "/* TQL ANALYZE FORMAT JSON */ SELECT 'FusedSeries' AS plan",
            ),
            // The statement parses, but this kind sends it to the Prometheus
            // range endpoint, which answers no plan tree.
            (
                Some("prom_http"),
                "TQL ANALYZE FORMAT JSON (0, 10, '5s') some_metric",
            ),
        ] {
            let error = validate_queries(case_path, &[native_query(kind, statement)])
                .expect_err("require_native outside the JSON analyze form must be rejected")
                .to_string();
            assert!(error.contains("prom_native/case.toml"), "{error}");
            assert!(error.contains("native_range"), "{error}");
            assert!(error.contains("TQL ANALYZE ... FORMAT JSON"), "{error}");
        }

        for statement in [
            "TQL ANALYZE VERBOSE FORMAT JSON (0, 10, '5s') some_metric",
            "TQL ANALYZE FORMAT JSON (0, 10, '5s') some_metric",
            "tql analyze format json (0, 10, '5s') some_metric",
        ] {
            assert!(
                validate_queries(case_path, &[native_query(Some("sql"), statement)]).is_ok(),
                "{statement}"
            );
        }
    }

    #[test]
    fn require_native_rejects_session_statements() {
        let case_path = Path::new("tests/perf/query_cases/prom_native/case.toml");
        let mut query = native_query(
            Some("sql"),
            "TQL ANALYZE FORMAT JSON (0, 10, '5s') rate(some_metric[5m])",
        );
        query.candidate_session_sql = vec!["SET time_zone = 'UTC'".to_string()];
        let error = validate_queries(case_path, std::slice::from_ref(&query))
            .expect_err("require_native with a session prefix must be rejected")
            .to_string();
        assert!(error.contains("native_range"), "{error}");
        assert!(error.contains("session statements"), "{error}");
        assert!(error.contains("multi-statement format"), "{error}");

        query.candidate_session_sql.clear();
        query.base_session_sql = vec!["SET time_zone = 'UTC'".to_string()];
        assert!(validate_queries(case_path, &[query]).is_err());
    }

    #[test]
    fn prom_http_rejects_session_statements() {
        let case_path = Path::new("tests/perf/query_cases/prom_http/case.toml");
        let mut query: Query = serde_json::from_value(json!({
            "name": "range",
            "kind": "prom_http",
            "query": "rate(some_metric[5m])",
            "start": "1704067200",
            "end": "1704070800",
            "step": "15s",
        }))
        .unwrap();
        query.candidate_session_sql = vec!["SET time_zone = 'UTC'".to_string()];
        let error = validate_queries(case_path, std::slice::from_ref(&query))
            .expect_err("prom_http with a session prefix must be rejected")
            .to_string();
        assert!(error.contains("range"), "{error}");
        assert!(error.contains("silently ignored"), "{error}");

        query.candidate_session_sql.clear();
        query.base_session_sql = vec!["SET time_zone = 'UTC'".to_string()];
        assert!(validate_queries(case_path, &[query]).is_err());
    }

    #[test]
    fn plan_requirement_rejects_a_query_it_cannot_explain() {
        let case_path = Path::new("tests/perf/query_cases/plan/case.toml");
        let mut prom_http: Query = serde_json::from_value(json!({
            "name": "range",
            "kind": "prom_http",
            "query": "rate(some_metric[5m])",
        }))
        .unwrap();
        prom_http.candidate_require_plan_contains = vec!["MaterializeExec".to_string()];
        let error = validate_queries(case_path, std::slice::from_ref(&prom_http))
            .expect_err("a prom_http query has no plan to explain")
            .to_string();
        assert!(error.contains("EXPLAIN ANALYZE"), "{error}");

        // A native query's own assertion is the plan tree of its `TQL ANALYZE` statement, which
        // cannot be wrapped in `EXPLAIN ANALYZE`.
        let mut native = native_query(
            Some("sql"),
            "TQL ANALYZE FORMAT JSON (0, 10, '5s') rate(some_metric[5m])",
        );
        native.candidate_require_plan_contains = vec!["MaterializeExec".to_string()];
        assert!(validate_queries(case_path, &[native]).is_err());
    }

    #[test]
    fn plan_requirement_accepts_a_plain_sql_query() {
        let case_path = Path::new("tests/perf/query_cases/plan/case.toml");
        let mut query: Query = serde_json::from_value(json!({"query": "SELECT 1"})).unwrap();
        query.candidate_require_plan_contains = vec!["MaterializeExec".to_string()];
        query.candidate_session_sql = vec!["SET experimental_dist_join = true".to_string()];
        assert!(validate_queries(case_path, &[query]).is_ok());
    }

    /// An `EXPLAIN ANALYZE` response body of the default multi-statement format, with one row per
    /// `(stage, node)` pair and the trailing `Total rows` row.
    fn explain_body(rows: Vec<Value>) -> Value {
        json!({
            "output": [{
                "records": {
                    "schema": {"column_schemas": [
                        {"name": "stage", "data_type": "UInt32"},
                        {"name": "node", "data_type": "UInt32"},
                        {"name": "plan", "data_type": "Utf8"}
                    ]},
                    "rows": rows,
                    "total_rows": 2
                }
            }]
        })
    }

    #[test]
    fn plan_verdict_reads_the_stage_0_plan() {
        let required = vec!["MaterializeExec".to_string()];
        let rewritten = explain_body(vec![
            json!([
                0,
                0,
                "CoalescePartitionsExec\n  ProjectionExec\n    MergeScanExec: peers=[]\n      MaterializeExec\n        MergeScanExec: peers=[]"
            ]),
            json!([1, 0, "sub-stage metrics"]),
            json!([null, null, "Total rows: 10"]),
        ]);
        assert_eq!(Ok(()), plan_node_verdict(&rewritten, &required));

        // The frontend join keeps the build side of the join as a second merge scan, and only the
        // sub-stage rows below stage 0 name it once the rewrite fired there.
        let frontend_join = explain_body(vec![
            json!([
                0,
                0,
                "  HashJoinExec: mode=Partitioned\n    MergeScanExec: peers=[]\n    MergeScanExec: peers=[]"
            ]),
            json!([1, 0, "  MaterializeExec"]),
            json!([null, null, "Total rows: 10"]),
        ]);
        let reason = plan_node_verdict(&frontend_join, &required).unwrap_err();
        assert!(reason.contains("names no MaterializeExec node"), "{reason}");

        // A body without a stage-0 row proves no node.
        let reason = plan_node_verdict(&json!({"data": []}), &required).unwrap_err();
        assert!(reason.contains("no stage-0 plan"), "{reason}");
    }

    #[test]
    fn plan_text_names_a_node_but_not_a_value_that_spells_it() {
        let plan = "  ProjectionExec\n    MaterializeExec\n      TableScanExec: t";
        assert!(plan_text_names(plan, "MaterializeExec"));
        // A node line may carry the rest of itself after the name.
        assert!(plan_text_names("MergeScanExec: peers=[]", "MergeScanExec"));
        // A whole node name is not a prefix or a suffix of another name.
        assert!(!plan_text_names(plan, "Materialize"));
        assert!(!plan_text_names(plan, "MaterializeExecExtra"));
        // A filter or a label value spells the name without being a node.
        assert!(!plan_text_names(
            "  FilterExec: kind = MaterializeExec",
            "MaterializeExec"
        ));
        assert!(!plan_text_names("  TableScanExec: t", "MaterializeExec"));
    }

    #[test]
    fn failed_plan_check_records_a_validation_error_and_skips_the_query() {
        let case_path = Path::new("tests/perf/query_cases/plan/case.toml");
        let mut query: Query = serde_json::from_value(json!({
            "name": "join",
            "query": "SELECT 1",
            "candidate_require_plan_contains": ["MaterializeExec"],
        }))
        .unwrap();
        query.candidate_session_sql = vec!["SET experimental_dist_join = true".to_string()];
        let mut validation_errors = Vec::new();
        let failure = PlanNodeFailure {
            sql: query.explain_sql(true),
            observed: "MergeScanExec: peers=[]".to_string(),
            reason: "its stage-0 plan names no MaterializeExec node".to_string(),
        };

        let measure = record_plan_check(
            case_path,
            "candidate",
            &query,
            Err(failure),
            &mut validation_errors,
        );

        assert!(!measure);
        assert_eq!(validation_errors.len(), 1);
        let entry = &validation_errors[0];
        assert_eq!(
            entry["sql"],
            "SET experimental_dist_join = true;\nEXPLAIN ANALYZE SELECT 1"
        );
        let message = entry["error"].as_str().unwrap();
        assert!(message.contains("plan/case.toml"), "{message}");
        assert!(message.contains("join"), "{message}");
        assert!(message.contains("candidate"), "{message}");
        assert!(message.contains("MaterializeExec"), "{message}");
    }

    #[test]
    fn tql_plan_statement_requires_the_json_format() {
        for statement in [
            "TQL ANALYZE VERBOSE FORMAT JSON (0, 10, '5s') some_metric",
            "TQL ANALYZE FORMAT JSON (0, 10, '5s') some_metric",
        ] {
            assert!(is_tql_plan_statement(statement), "{statement:?}");
        }
        for statement in [
            // The text form answers plan lines, which a label value can imitate.
            "TQL ANALYZE VERBOSE (0, 10, '5s') some_metric",
            "TQL ANALYZE (0, 10, '5s') some_metric",
            "TQL ANALYZE FORMAT TEXT (0, 10, '5s') some_metric",
            "TQL EXPLAIN VERBOSE FORMAT JSON (0, 10, '5s') some_metric",
            "TQL EVAL (0, 10, '5s') some_metric",
            "SELECT 'TQL ANALYZE FORMAT JSON'",
            "ANALYZE TABLE t",
            "TQL",
        ] {
            assert!(!is_tql_plan_statement(statement), "{statement:?}");
        }
    }

    #[test]
    fn failed_native_route_check_records_a_validation_error_and_skips_the_query() {
        let case_path = Path::new("tests/perf/query_cases/prom_native/case.toml");
        let query = native_query(
            Some("sql"),
            "TQL ANALYZE FORMAT JSON (0, 10, '5s') rate(some_metric[5m])",
        );
        let mut validation_errors = Vec::new();
        let failure = NativeRouteFailure {
            observed: "CooperativeExec\n  MergeScanExec: peers=[]".to_string(),
            reason: "its plan tree names no FusedSeries or FusedSeriesExec node, so it took \
                     the legacy path"
                .to_string(),
        };

        let measure = record_native_route_check(
            case_path,
            "candidate",
            &query,
            Err(failure),
            &mut validation_errors,
        );

        // The query is skipped, so no `Measurement` is pushed for it.
        assert!(!measure);
        assert_eq!(validation_errors.len(), 1);
        let entry = &validation_errors[0];
        assert_eq!(
            entry["sql"],
            "TQL ANALYZE FORMAT JSON (0, 10, '5s') rate(some_metric[5m])"
        );
        assert_eq!(
            entry["response"],
            "CooperativeExec\n  MergeScanExec: peers=[]"
        );
        let message = entry["error"].as_str().unwrap();
        assert!(message.contains("prom_native/case.toml"), "{message}");
        assert!(message.contains("native_range"), "{message}");
        assert!(message.contains("candidate"), "{message}");
        assert!(
            message.contains("FusedSeries or FusedSeriesExec"),
            "{message}"
        );
        // The observed plan stays in `response`, like the other entries in this file.
        assert!(
            entry["response"]
                .as_str()
                .unwrap()
                .contains("MergeScanExec"),
            "{entry}"
        );

        // A passing check keeps the query and records nothing.
        let mut validation_errors = Vec::new();
        assert!(record_native_route_check(
            case_path,
            "base",
            &query,
            Ok(()),
            &mut validation_errors
        ));
        assert!(validation_errors.is_empty());
    }

    #[test]
    fn failed_hint_request_names_the_base_binary_hazard() {
        let rejected = json!({
            "ok": false,
            "status": 400,
            "latency_ms": 1.0,
            "error": "HTTP 400",
            "response": {"error": "Unknown or unsupported query option: query.experimental_native_promql"},
        });
        let reason = request_failure_reason("base", &rejected);
        assert!(reason.contains("HTTP 400"), "{reason}");
        assert!(reason.contains("may predate"), "{reason}");
        assert!(
            reason.contains("query.experimental_native_promql"),
            "{reason}"
        );
        assert!(
            reason.contains("require_native needs a base that supports it"),
            "{reason}"
        );

        let unreachable = json!({"ok": false, "status": null, "error": "connection refused"});
        assert!(request_failure_reason("candidate", &unreachable).contains("connection refused"));
    }

    #[test]
    fn plan_excerpt_caps_the_character_count() {
        let plan = "n".repeat(1_300);
        let excerpt = plan_excerpt(&plan);
        assert_eq!(excerpt.chars().count(), 1_201);
        assert!(excerpt.ends_with('…'));
        assert_eq!(plan_excerpt("short"), "short");
    }

    /// One `TQL ANALYZE VERBOSE` response body: one text cell per stage, keyed
    /// the way the `format=json` result keys its rows.
    fn verbose_analyze_body(cells: &[&str]) -> Value {
        json!({
            "data": cells
                .iter()
                .enumerate()
                .map(|(node, cell)| json!({"stage": 1, "node": node, "plan": cell}))
                .collect::<Vec<_>>(),
            "execution_time_ms": 11,
        })
    }

    #[test]
    fn range_cache_counts_sum_every_region_of_one_response() {
        // Two region scans, one all hits, one all misses: the scan-level totals
        // are the sum over regions, not the first region's numbers.
        let response = verbose_analyze_body(&[
            "CooperativeExec",
            "SeriesScan: region=1(0,0), {\"num_rows\":10, \"range_cache_hit\":10}",
            "SeriesScan: region=2(0,0), {\"num_rows\":10, \"range_cache_miss\":10}",
            "Total rows: 20",
        ]);
        assert_eq!(range_cache_counts(&response), Some((10, 10)));

        // A region reports its counters once per `metrics_per_partition` entry,
        // so the region's totals are the sum over its partitions.
        let per_partition = verbose_analyze_body(&[
            "SeriesScan: region=1, {\"partition_count\":{\"count\":2, \"mem_ranges\":0, \"files\":1, \"file_ranges\":1}, \"metrics_per_partition\": [{\"partition\":0, \"metrics\":{\"range_cache_hit\":2}}, {\"partition\":1, \"metrics\":{\"range_cache_hit\":3}}]}",
        ]);
        assert_eq!(range_cache_counts(&per_partition), Some((5, 0)));
    }

    /// One node of a `FORMAT JSON` analyze cell: a `JsonMetrics` node, whose
    /// `param` holds the rest of that node's plan line.
    fn json_plan_node(name: &str, param: &str, children: Vec<Value>) -> Value {
        json!({
            "name": name,
            "param": param,
            "output_rows": 10,
            "elapsed_compute": 0,
            "metrics": {},
            "children": children,
        })
    }

    #[test]
    fn range_cache_counts_read_the_param_of_a_format_json_plan_tree() {
        // A `FORMAT JSON` cell is a serialized plan tree, so a region scan's
        // counters sit in its `param` and the cell text spells them
        // `\"range_cache_hit\":10`; the analyze result still carries one text cell.
        let scan = json_plan_node(
            "SeriesScan",
            "region=1, {\"partition_count\":{\"count\":2, \"mem_ranges\":0, \"files\":1, \"file_ranges\":1}, \
             \"metrics_per_partition\": [{\"partition\":0, \"metrics\":{\"range_cache_hit\":10}}, \
             {\"partition\":1, \"metrics\":{\"range_cache_miss\":4}}]}",
            vec![],
        );
        let response = json!({
            "data": [
                {
                    "stage": 1,
                    "node": 0,
                    "plan": json_plan_node("CooperativeExec", "", vec![scan]).to_string(),
                },
                {"stage": 1, "node": 1, "plan": "Total rows: 12"},
            ],
            "execution_time_ms": 11,
        });
        assert_eq!(range_cache_counts(&response), Some((10, 4)));
    }

    #[test]
    fn range_cache_counts_report_none_without_a_counter() {
        // A scan that printed only its added bytes, or no cache metrics at all,
        // is not evidence of zero hits and zero misses.
        let added_bytes = verbose_analyze_body(&[
            "SeriesScan: region=1(0,0), {\"num_rows\":10, \"range_cache_size\":1024}",
        ]);
        assert_eq!(range_cache_counts(&added_bytes), None);
        assert_eq!(range_cache_counts(&verbose_analyze_body(&[""])), None);
        assert_eq!(range_cache_counts(&json!({"error": "boom"})), None);
        assert_eq!(range_cache_counts(&json!({"data": []})), None);
    }

    fn cache_sample(cell: &str) -> Value {
        json!({"ok": true, "latency_ms": 1.0, "response": verbose_analyze_body(&[cell])})
    }

    #[test]
    fn range_cache_counters_keep_unmeasured_iterations_null() {
        let samples = vec![
            cache_sample("SeriesScan: region=1(0,0), {\"range_cache_hit\":7}"),
            // A failed or cache-less iteration must not read as a cold cache.
            json!({"ok": false, "error": "connection refused", "response": null}),
            cache_sample("SeriesScan: region=1(0,0), {\"range_cache_miss\":3}"),
        ];
        let counters = range_cache_counters(&samples).expect("two iterations carry counters");
        assert_eq!(
            counters.hits_per_iteration,
            vec![Some(7), None, Some(0)],
            "a measured miss-only iteration has zero hits, an unmeasured one has null"
        );
        assert_eq!(counters.misses_per_iteration, vec![Some(0), None, Some(3)]);
        assert_eq!(counters.total_hits, 7);
        assert_eq!(counters.total_misses, 3);
        assert_eq!(counters.unmeasured_iterations, 1);

        // A query whose responses carry no plan text at all reports no summary.
        let without_plans = vec![
            json!({"ok": true, "response": {"data": [{"value": "1"}]}}),
            json!({"ok": true, "latency_ms": 2.0}),
        ];
        assert!(range_cache_counters(&without_plans).is_none());
    }

    #[test]
    fn failure_before_measurement_reports_no_measurement() {
        let result = failed_before_measurement(
            vec![json!({"sql": "SELECT count(*) FROM information_schema.region_statistics"})],
            vec![json!({
                "phase": "region_statistics",
                "error": "region statistics did not settle within 60s",
            })],
        );
        assert_eq!("failed", result.status);
        assert!(result.measurements.is_empty());
        assert_eq!(1, result.validation.len());
        assert_eq!(1, result.validation_errors.len());
    }

    fn speedup_query(limit: f64) -> Query {
        Query {
            name: Some("q".to_string()),
            kind: Some("prom_http".to_string()),
            query: "q".to_string(),
            start: None,
            end: None,
            step: None,
            warmup: 0,
            iterations: 3,
            thresholds: Map::from_iter([(
                MIN_CANDIDATE_LATENCY_SPEEDUP_PCT.to_string(),
                json!(limit),
            )]),
            require_native: false,
            base_session_sql: Vec::new(),
            candidate_session_sql: Vec::new(),
            candidate_require_plan_contains: Vec::new(),
        }
    }

    fn measured_result(median: f64) -> QueryResult {
        QueryResult {
            validation: vec![],
            validation_errors: vec![],
            measurements: vec![Measurement {
                name: Some("q".to_string()),
                kind: Some("prom_http".to_string()),
                iterations: 3,
                samples: vec![],
                latency_ms_median: Some(median),
                latency_ms_p95: Some(median),
                status: "ok".to_string(),
                range_cache: None,
            }],
            status: "ok".to_string(),
        }
    }

    #[test]
    fn speedup_threshold_requires_a_faster_candidate() {
        let base = measured_result(200.0);
        let candidate = measured_result(20.0);
        let results = enforce_thresholds(&[speedup_query(50.0)], &base, &candidate).unwrap();
        assert_eq!(1, results.len());
        assert_eq!("passed", results[0]["status"]);
        assert_eq!(results[0]["actual_pct"], json!(90.0));

        // The same case with the cache silently ineffective.
        let candidate = measured_result(200.0);
        let results = enforce_thresholds(&[speedup_query(50.0)], &base, &candidate).unwrap();
        assert_eq!("failed", results[0]["status"]);
        assert_eq!(results[0]["actual_pct"], json!(0.0));
        assert_eq!(results[0]["limit_pct"], json!(50.0));
    }

    #[test]
    fn speedup_threshold_fails_without_a_base_measurement() {
        let base = QueryResult {
            validation: vec![],
            validation_errors: vec![],
            measurements: vec![],
            status: "ok".to_string(),
        };
        let results =
            enforce_thresholds(&[speedup_query(50.0)], &base, &measured_result(20.0)).unwrap();
        assert_eq!("failed", results[0]["status"]);
        assert_eq!("missing base measurement", results[0]["reason"]);
    }
}
