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
use sql::statements::tql::{Tql, TqlAnalyze};
use sqlparser::ast::AnalyzeFormat;
use sqlparser::tokenizer::{Token, Tokenizer};

use crate::query_regression_runner::model::{Measurement, Query, QueryResult, Scenario, Table};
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

/// The largest per-query parallelism the frontend accepts through a public query
/// option, the value of `session::query_options::MAX_PUBLIC_PARALLELISM`. A
/// larger `query_parallelism` fails every request of the query, so a case that
/// declares one is rejected before either target is contacted.
const MAX_QUERY_PARALLELISM: u16 = 1024;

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
            query_parallelism: None,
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
        measurements.push(Measurement {
            name: query.name.clone(),
            kind: query.kind.clone(),
            iterations: samples.len(),
            samples,
            latency_ms_median: median,
            latency_ms_p95: p95,
            status: status.to_string(),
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

/// Whether `statement` holds one statement: a `;` outside a quoted literal may only terminate it.
///
/// The parser reads the whole PromQL tail of a TQL statement up to the end of the input, so it
/// reports one statement for `TQL EVAL (0, 10, '5s') m; SELECT 1`. The tokens tell the two apart,
/// and a comment or a quoted literal spelling a `;` is not a separator.
fn is_single_statement(statement: &str) -> bool {
    let dialect = GreptimeDbDialect {};
    let Ok(tokens) = Tokenizer::new(&dialect, statement).tokenize() else {
        return false;
    };
    let mut tokens: Vec<Token> = tokens
        .into_iter()
        .filter(|token| !matches!(token, Token::Whitespace(_)))
        .collect();
    // A `;` only ends the statement where it is the last token.
    if tokens
        .last()
        .is_some_and(|token| matches!(token, Token::SemiColon))
    {
        tokens.pop();
    }
    !tokens.iter().any(|token| matches!(token, Token::SemiColon))
}

/// The `TQL ANALYZE FORMAT JSON` twin of a `TQL EVAL` statement: the same start, end, step,
/// lookback, expression and alias, so it plans the statement the runner times.
///
/// [`None`] when the statement is not one `TQL EVAL`. Both forms hold the same parameters, so no
/// valid `TQL EVAL` needs restricting; a statement the parser does not accept, or several of
/// them, are not a twin either.
fn tql_eval_twin(statement: &str) -> Option<TqlAnalyze> {
    if !is_single_statement(statement) {
        return None;
    }
    let mut statements = ParserContext::create_with_dialect(
        statement,
        &GreptimeDbDialect {},
        ParseOptions::default(),
    )
    .ok()?;
    if statements.len() != 1 {
        return None;
    }
    let Some(Statement::Tql(Tql::Eval(eval))) = statements.pop() else {
        return None;
    };
    Some(TqlAnalyze {
        start: eval.start,
        end: eval.end,
        step: eval.step,
        lookback: eval.lookback,
        query: eval.query,
        alias: eval.alias,
        is_verbose: false,
        format: Some(AnalyzeFormat::JSON),
    })
}

/// Whether a statement is a `TQL ANALYZE ... FORMAT JSON` form, whose own response
/// carries the plan tree of the statement.
///
/// The statement is parsed rather than pattern-matched as text: only the parser
/// knows whether those keywords belong to the statement or to a comment, and only
/// `FORMAT JSON` makes the response a plan tree instead of plan text lines.
fn is_tql_plan_statement(statement: &str) -> bool {
    if !is_single_statement(statement) {
        return false;
    }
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
    NATIVE_PROMQL_OPERATORS
        .iter()
        .any(|operator| is_node_name(name, *operator))
}

/// Whether `name` is `operator` as a whole word, so a name that only starts with the operator text
/// is a different node.
fn is_node_name(name: &str, operator: &str) -> bool {
    name.strip_prefix(operator)
        .is_some_and(|rest| rest.chars().next().is_none_or(is_plan_separator))
}

/// The name of a query in messages: its declared name, or its statement.
fn query_label(query: &Query) -> &str {
    query.name.as_deref().unwrap_or(&query.query)
}

/// Rejects queries whose configuration the runner cannot honour, before either target is
/// contacted: a case defect must stop the run instead of being measured as a different query.
///
/// These combinations cannot work:
///
/// * `require_native` and `query_parallelism` travel in the request hints, which a request that
///   carries session statements drops, and `require_native` needs a plan tree that only
///   `TQL ANALYZE ... FORMAT JSON` answers, or the twin of a `TQL EVAL` answers for it.
/// * `prom_http` sends a Prometheus range query: it carries no session statements and answers no
///   plan, so a session prefix or a plan requirement would be silently ignored.
/// * `expected_single_value` reads the one data row of a timed `TQL EVAL`, not a plan tree, a
///   range response or a multi-statement response.
/// * A parallelism the frontend rejects as a public query option fails every request.
fn validate_queries(case_path: &Path, queries: &[Query]) -> Result<()> {
    for query in queries {
        let label = query_label(query);
        let prom_http = query.kind.as_deref() == Some("prom_http");
        let session_sql =
            !query.session_sql(true).is_empty() || !query.session_sql(false).is_empty();
        let plan_required = !query.candidate_require_plan_contains.is_empty();
        let mut bounds_declared = false;
        for key in [MIN_SCAN_METRICS, MAX_SCAN_METRICS] {
            let limits = scan_metric_limits(&query.thresholds, key).map_err(|error| {
                format!("case {}: query `{}`: {error}", case_path.display(), label)
            })?;
            bounds_declared |= limits.is_some();
        }
        if bounds_declared && !(query.require_native && is_tql_plan_statement(&query.query)) {
            return Err(format!(
                "case {}: query `{}` declares `{MIN_SCAN_METRICS}` or `{MAX_SCAN_METRICS}` without \
                 a require_native `TQL ANALYZE ... FORMAT JSON` statement; only that statement \
                 answers the plan tree of the timed query, so the bounds would never be checked",
                case_path.display(),
                label,
            )
            .into());
        }
        if bounds_declared
            && !query
                .name
                .as_deref()
                .is_some_and(|name| !name.trim().is_empty())
        {
            return Err(format!(
                "case {}: query `{}` declares `{MIN_SCAN_METRICS}` or `{MAX_SCAN_METRICS}` without \
                 a name; the runner reads the bounds of a measurement by query name",
                case_path.display(),
                label,
            )
            .into());
        }
        if bounds_declared
            && queries
                .iter()
                .filter(|other| other.name == query.name)
                .count()
                > 1
        {
            return Err(format!(
                "case {}: query `{}` declares `{MIN_SCAN_METRICS}` or `{MAX_SCAN_METRICS}` but its \
                 name is not unique in the case, so another query's samples would be checked \
                 against them",
                case_path.display(),
                label,
            )
            .into());
        }
        if query.require_native
            && (prom_http
                || (!is_tql_plan_statement(&query.query) && tql_eval_twin(&query.query).is_none()))
        {
            return Err(format!(
                "case {}: query `{}` declares require_native but is not a `TQL ANALYZE ... FORMAT \
                 JSON` or `TQL EVAL` request to `/v1/sql`; the EVAL form is proved by its untimed \
                 `TQL ANALYZE ... FORMAT JSON` twin, and nothing else answers the plan tree of the \
                 statement being timed, so nothing else can prove the native route",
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
        if let Some(parallelism) = query.query_parallelism
            && !(1..=MAX_QUERY_PARALLELISM).contains(&parallelism)
        {
            return Err(format!(
                "case {}: query `{}` declares query_parallelism = {parallelism}, but the frontend \
                 accepts `query.parallelism` only between 1 and {MAX_QUERY_PARALLELISM}, so every \
                 request of the query would fail",
                case_path.display(),
                label,
            )
            .into());
        }
        if query.query_parallelism.is_some() && session_sql {
            return Err(format!(
                "case {}: query `{}` declares query_parallelism together with session \
                 statements; a request that carries statements ahead of the query is answered in \
                 the default multi-statement format without the request hints, so the query would \
                 be timed with the server default parallelism",
                case_path.display(),
                label,
            )
            .into());
        }
        if let Some(expected) = query.thresholds.get(EXPECTED_SINGLE_VALUE) {
            let Some((column, _)) =
                expected_single_value(expected).filter(|(column, _)| !column.trim().is_empty())
            else {
                return Err(format!(
                    "case {}: query `{}` declares thresholds.expected_single_value = {expected}, \
                     which must be a table of exactly one non-blank column name to its expected \
                     number",
                    case_path.display(),
                    label,
                )
                .into());
            };
            if prom_http || session_sql || tql_eval_twin(&query.query).is_none() {
                return Err(format!(
                    "case {}: query `{}` declares thresholds.expected_single_value but is not a \
                     single-statement `TQL EVAL` request to `/v1/sql`; only that request answers \
                     the one data row `{column}` is read from",
                    case_path.display(),
                    label,
                )
                .into());
            }
            if query.iterations == 0 {
                return Err(format!(
                    "case {}: query `{}` declares thresholds.expected_single_value with iterations \
                     = 0; the value is read from every measured sample, so there has to be one",
                    case_path.display(),
                    label,
                )
                .into());
            }
            if query
                .name
                .as_deref()
                .is_none_or(|name| name.trim().is_empty())
                || queries
                    .iter()
                    .filter(|other| other.name == query.name)
                    .count()
                    > 1
            {
                return Err(format!(
                    "case {}: query `{}` declares thresholds.expected_single_value without its own \
                     non-blank `name`; the one data row is read from the measurement of that name, \
                     so it has to be unique",
                    case_path.display(),
                    label,
                )
                .into());
            }
        }
    }
    Ok(())
}

/// The single `(column, expected)` pair of an `expected_single_value` threshold, or
/// [`None`] when the value is not a table of exactly one column name to a number.
fn expected_single_value(expected: &Value) -> Option<(String, f64)> {
    let fields = expected.as_object().filter(|fields| fields.len() == 1)?;
    let (column, expected) = fields.iter().next()?;
    Some((column.clone(), expected.as_f64()?))
}

/// Proves one `require_native` query runs on the native fused-series route on one
/// target.
///
/// The assertion runs one extra untimed request before any timing sample, with the same
/// hint, and reads the plan tree out of that response. A `TQL ANALYZE ... FORMAT JSON`
/// statement proves itself; a `TQL EVAL` is proved by its twin, because only the analyze
/// form answers a plan tree, and the timed request stays the EVAL the case declares.
async fn probe_native_route(
    target: &str,
    client: &Client,
    port: u16,
    query: &Query,
    db: &str,
    candidate: bool,
) -> std::result::Result<(), NativeRouteFailure> {
    let hints = required_hints(query);
    let sql = tql_eval_twin(&query.query)
        .map_or_else(|| query.request_sql(candidate), |twin| twin.to_string());
    let sample = http_post_sql_with_hints(client, port, &sql, db, hints.as_deref()).await;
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
/// query whose plan depends on a session opt-in is explained with that opt-in, and with the
/// query's request hints, so the plan is read under the options the timed samples run with. The
/// explain runs once before any timing sample, and only the stage-0 plan is read: that is the
/// frontend plan, the only place a frontend rewrite adds a node to.
async fn probe_plan_nodes(
    client: &Client,
    port: u16,
    query: &Query,
    db: &str,
) -> std::result::Result<(), PlanNodeFailure> {
    let sql = query.explain_sql(true);
    // A request with statements ahead of the explain is answered in the default multi-statement
    // format, which the `json` format of a single statement rejects.
    let hints = required_hints(query);
    let sample = if query.session_sql(true).is_empty() {
        http_post_sql_with_hints(client, port, &sql, db, hints.as_deref()).await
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
         `{NATIVE_PROMQL_EXTENSION_KEY}`, and require_native needs a base that supports it; an \
         explicit native route does not fall back either, so a statement it declines fails here",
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

/// The threshold that pins the one data row of a timed `TQL EVAL` to a named number:
/// `expected_single_value = { <column> = <number> }`.
const EXPECTED_SINGLE_VALUE: &str = "expected_single_value";

/// Whether `key` is a threshold the runner enforces, as opposed to a key a case
/// misspelled into its `thresholds` table.
fn is_supported_threshold(key: &str) -> bool {
    matches!(
        key,
        "max_candidate_latency_regression_pct"
            | MIN_CANDIDATE_LATENCY_SPEEDUP_PCT
            | EXPECTED_SINGLE_VALUE
            | MIN_SCAN_METRICS
            | MAX_SCAN_METRICS
    )
}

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
    let mut results = enforce_expected_single_values(queries, base, candidate);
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
        for key in thresholds.keys().filter(|key| !is_supported_threshold(key)) {
            results.push(json!({"query": candidate_measurement.name, "threshold": key, "status": "failed", "reason": "unsupported threshold"}));
        }
    }
    // Scan metric bounds are a requirement on the candidate's measured samples alone: the base of a
    // case usually runs the build the bounds are measured against, and its samples are never read.
    for query in queries {
        for key in [MIN_SCAN_METRICS, MAX_SCAN_METRICS] {
            let Some(limits) = scan_metric_limits(&query.thresholds, key)? else {
                continue;
            };
            let measurement = candidate
                .measurements
                .iter()
                .find(|measurement| measurement.name == query.name);
            results.push(scan_metric_result(query, measurement, key, limits));
        }
    }
    Ok(results)
}

/// One result per target of a query that pins its one data row:
/// `expected_single_value = { <column> = <number> }`.
///
/// Every measured sample of both targets must answer exactly one object row whose
/// `column` is that number, and both targets must have measured the configured
/// iterations: a short measurement or a missing sample is a failure, not a pass.
fn enforce_expected_single_values(
    queries: &[Query],
    base: &QueryResult,
    candidate: &QueryResult,
) -> Vec<Value> {
    let mut results = Vec::new();
    for query in queries {
        let Some(expected) = query.thresholds.get(EXPECTED_SINGLE_VALUE) else {
            continue;
        };
        let gate = expected_single_value(expected).filter(|(column, _)| !column.trim().is_empty());
        let Some((column, expected)) = gate else {
            results.push(json!({"query": query.name, "threshold": EXPECTED_SINGLE_VALUE, "status": "failed", "reason": "invalid expected_single_value"}));
            continue;
        };
        for (target, result) in [("base", base), ("candidate", candidate)] {
            let measurement = result
                .measurements
                .iter()
                .find(|measurement| measurement.name == query.name);
            let Some(measurement) = measurement else {
                results.push(json!({"query": query.name, "threshold": EXPECTED_SINGLE_VALUE, "target": target, "status": "failed", "reason": "missing measurement"}));
                continue;
            };
            if query.iterations == 0 || measurement.samples.len() != query.iterations {
                let measured = measurement.samples.len();
                results.push(json!({"query": query.name, "threshold": EXPECTED_SINGLE_VALUE, "target": target, "status": "failed", "reason": format!("measured {measured} samples, not the {} configured", query.iterations), "limit": expected}));
                continue;
            }
            let failure = measurement
                .samples
                .iter()
                .enumerate()
                .find_map(|(index, sample)| {
                    match single_value_verdict(sample, &column, expected) {
                        Ok(()) => None,
                        Err((actual, reason)) => Some((index, actual, reason)),
                    }
                });
            results.push(match failure {
                None => json!({"query": query.name, "threshold": EXPECTED_SINGLE_VALUE, "target": target, "status": "passed", "limit": expected}),
                Some((index, actual, reason)) => json!({"query": query.name, "threshold": EXPECTED_SINGLE_VALUE, "target": target, "status": "failed", "reason": reason, "limit": expected, "actual": actual, "sample": index}),
            });
        }
    }
    results
}

/// Whether one measured sample answers exactly one data row whose `column` is `expected`.
///
/// The column is looked up as an object key, so a scalar row or an array row fails rather
/// than standing in for the named value. An integral JSON float (`20480.0`) equals the
/// integer the case declares.
fn single_value_verdict(
    sample: &Value,
    column: &str,
    expected: f64,
) -> std::result::Result<(), (Value, String)> {
    let rows = sample
        .get("response")
        .and_then(|response| response.get("data"))
        .and_then(Value::as_array);
    let Some(rows) = rows else {
        return Err((Value::Null, "response carries no data rows".to_string()));
    };
    match rows.len() {
        0 => return Err((Value::Null, "response carries no data rows".to_string())),
        1 => {}
        len => {
            return Err((
                json!(len),
                format!("response carries {len} data rows, not one"),
            ));
        }
    }
    let row = &rows[0];
    let Some(value) = row.as_object().and_then(|row| row.get(column)) else {
        return Err((
            row.clone(),
            format!("the data row carries no `{column}` value"),
        ));
    };
    match value.as_f64() {
        Some(actual) if actual == expected => Ok(()),
        Some(actual) => Err((
            json!(actual),
            format!("`{column}` is {actual}, expected {expected}"),
        )),
        None => Err((value.clone(), format!("`{column}` is not a number"))),
    }
}

fn value_as_f64(value: &Value) -> Result<f64> {
    value.as_f64().ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidData, "threshold must be numeric").into()
    })
}

/// The physical series scan of an `ANALYZE ... FORMAT JSON` plan: the node whose own figures a
/// scan metric bound is about.
const SERIES_SCAN_NODE: &str = "SeriesScanExec";

/// The thresholds key bounding every measured scan of the candidate from below.
const MIN_SCAN_METRICS: &str = "candidate_min_scan_metrics";

/// The thresholds key bounding every measured scan of the candidate from above.
const MAX_SCAN_METRICS: &str = "candidate_max_scan_metrics";

/// The limit table one thresholds key declares, or `None` when the query declares no such key.
///
/// A key whose value is not a non-empty table of metric names to unsigned integers is a case
/// defect, because a limit the runner cannot read would leave its metric unchecked.
fn scan_metric_limits<'a>(
    thresholds: &'a Map<String, Value>,
    key: &str,
) -> Result<Option<&'a Map<String, Value>>> {
    let Some(value) = thresholds.get(key) else {
        return Ok(None);
    };
    let invalid = || {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("`{key}` must be a non-empty table of metric names to unsigned integers"),
        )
    };
    let Some(limits) = value.as_object().filter(|limits| !limits.is_empty()) else {
        return Err(invalid().into());
    };
    if limits.values().any(|limit| limit.as_u64().is_none()) {
        return Err(invalid().into());
    }
    Ok(Some(limits))
}

/// Whether a `plan` cell is the trailing `Total rows: N` line an analyze answer ends with, which
/// `analyze.rs` writes with nothing but its row count after the colon.
fn is_total_rows_cell(cell: &str) -> bool {
    cell.trim().strip_prefix("Total rows:").is_some_and(|rows| {
        let rows = rows.trim();
        !rows.is_empty() && rows.bytes().all(|byte| byte.is_ascii_digit())
    })
}

/// Appends the figures of every [`SERIES_SCAN_NODE`] of the plan node `node`, and what each one
/// reports against the bound of `key`.
///
/// `JsonMetrics` in `src/query/src/analyze.rs` always serializes a nonempty `name`, the node's own
/// `metrics` table and its `children` array, so a node without them is not a plan the bounds can be
/// read from: it fails instead of leaving the scans it holds unchecked. Only `children` is walked,
/// and only a node's own `name` is read, so a `param` that spells the operator is not a scan.
fn scan_node_figures(
    node: &Value,
    limits: &Map<String, Value>,
    key: &str,
    sample: usize,
    scan: &mut usize,
    figures: &mut Vec<Value>,
    violations: &mut Vec<String>,
) -> std::result::Result<(), String> {
    let Some(node) = node.as_object() else {
        return Err("is not a plan node".to_string());
    };
    let Some(name) = node
        .get("name")
        .and_then(Value::as_str)
        .filter(|name| !name.trim().is_empty())
    else {
        return Err("is a plan node without a name".to_string());
    };
    let children = node
        .get("children")
        .and_then(Value::as_array)
        .ok_or_else(|| format!("is the plan node `{name}` without its children array"))?;
    let metrics = node
        .get("metrics")
        .and_then(Value::as_object)
        .ok_or_else(|| format!("is the plan node `{name}` without its metrics table"))?;
    if is_node_name(name, SERIES_SCAN_NODE) {
        let (max, phrase) = if key == MAX_SCAN_METRICS {
            (true, "above the maximum")
        } else {
            (false, "below the minimum")
        };
        *scan += 1;
        let number = *scan;
        let mut reported = Map::new();
        for (metric, limit) in limits {
            let actual = metrics.get(metric).cloned().unwrap_or(Value::Null);
            reported.insert(metric.clone(), actual.clone());
            let Some(limit) = limit.as_u64() else {
                violations.push(format!("the `{metric}` limit is not an unsigned integer"));
                continue;
            };
            let Some(actual) = actual.as_u64() else {
                violations.push(format!(
                    "sample {sample} scan {number} reports no unsigned `{metric}` figure"
                ));
                continue;
            };
            if (max && actual > limit) || (!max && actual < limit) {
                violations.push(format!(
                    "sample {sample} scan {number} reports `{metric}` = {actual}, {phrase} {limit}"
                ));
            }
        }
        figures.push(Value::Object(reported));
    }
    for child in children {
        scan_node_figures(child, limits, key, sample, scan, figures, violations)?;
    }
    Ok(())
}

/// One thresholds key of one query, checked against every measured sample of the candidate.
///
/// Every [`SERIES_SCAN_NODE`] of every sample has to report each bounded metric as an unsigned
/// integer within the bound. The figures are never summed or reduced across scans or samples, so a
/// bound on one scan is not met by another, and no sample is skipped.
fn scan_metric_result(
    query: &Query,
    measurement: Option<&Measurement>,
    key: &str,
    limits: &Map<String, Value>,
) -> Value {
    let mut actuals = Vec::new();
    let mut violations = Vec::new();
    let mut scans = 0;
    // `Measurement::iterations` repeats the samples it holds, so the count the case asks for is the
    // configured one: a query that measured nothing proves no bound however its report reads.
    if query.iterations == 0 {
        violations.push("the query asks for no measured iteration".to_string());
    }
    if let Some(measurement) = measurement {
        if measurement.samples.len() != query.iterations {
            violations.push(format!(
                "the candidate target measured {} samples of its {} iterations",
                measurement.samples.len(),
                query.iterations,
            ));
        }
        for (index, sample) in measurement.samples.iter().enumerate() {
            let number = index + 1;
            let rows = sample
                .get("response")
                .and_then(|body| body.get("data"))
                .and_then(Value::as_array)
                .map(Vec::as_slice)
                .unwrap_or_default();
            let mut figures = Vec::new();
            let mut found = 0;
            if rows.is_empty() {
                violations.push(format!(
                    "sample {number} carries no `data` rows of an `ANALYZE ... FORMAT JSON` answer"
                ));
            }
            for (row, cell) in rows.iter().enumerate() {
                let last = row + 1 == rows.len();
                let cell = cell.get("plan").and_then(Value::as_str).unwrap_or_default();
                match serde_json::from_str::<Value>(cell) {
                    Ok(node) => {
                        let walked = scan_node_figures(
                            &node,
                            limits,
                            key,
                            number,
                            &mut found,
                            &mut figures,
                            &mut violations,
                        );
                        if let Err(reason) = walked {
                            violations.push(format!("sample {number} row {} {reason}", row + 1));
                        }
                    }
                    Err(_) if last && is_total_rows_cell(cell) => {}
                    Err(_) => violations.push(format!(
                        "sample {number} row {} is not a JSON plan node: {}",
                        row + 1,
                        plan_excerpt(cell),
                    )),
                }
            }
            if found == 0 {
                violations.push(format!("sample {number} names no {SERIES_SCAN_NODE} node"));
            }
            scans += found;
            actuals.push(json!({"sample": number, "scans": figures}));
        }
    } else {
        violations.push("the candidate target reports no measurement for the query".to_string());
    }
    let mut result = json!({
        "query": query.name.as_deref().unwrap_or_default(),
        "threshold": key,
        "status": if violations.is_empty() { "passed" } else { "failed" },
        "limits": limits,
        "scans": scans,
        "actuals": actuals,
    });
    if !violations.is_empty() {
        result["reason"] = Value::String(plan_excerpt(&violations.join("; ")));
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query_regression_runner::model::planned_query;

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
            query_parallelism: None,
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

    fn expected_value_query() -> Query {
        planned_query(json!({
            "query": "TQL EVAL (0, 0, '5s') count(some_metric) AS result_count",
            "thresholds": {"expected_single_value": {"result_count": 20480}},
        }))
    }

    fn measured(name: &str, samples: Vec<Value>) -> QueryResult {
        QueryResult {
            validation: vec![],
            validation_errors: vec![],
            measurements: vec![Measurement {
                name: Some(name.to_string()),
                kind: Some("sql".to_string()),
                iterations: samples.len(),
                samples,
                latency_ms_median: Some(1.0),
                latency_ms_p95: Some(1.0),
                status: "ok".to_string(),
            }],
            status: "ok".to_string(),
        }
    }

    fn value_sample(rows: Value) -> Value {
        json!({"ok": true, "response": {"data": rows}})
    }

    #[test]
    fn expected_single_value_must_match_on_every_measured_sample_of_both_targets() {
        let query = expected_value_query();
        let good = measured(
            "planned",
            vec![value_sample(
                json!([{"result_count": 20480.0, "ts": "1970-01-01T00:00:00"}]),
            )],
        );
        let results = enforce_expected_single_values(std::slice::from_ref(&query), &good, &good);
        assert_eq!(2, results.len());
        assert!(
            results.iter().all(|result| result["status"] == "passed"),
            "{results:?}"
        );

        for (result, reason) in [
            (
                measured(
                    "planned",
                    vec![value_sample(json!([{"result_count": 20481.0}]))],
                ),
                "expected 20480",
            ),
            (
                measured(
                    "planned",
                    vec![value_sample(
                        json!([{"result_count": 20480}, {"result_count": 20480}]),
                    )],
                ),
                "2 data rows",
            ),
            (
                measured("planned", vec![value_sample(json!([]))]),
                "no data rows",
            ),
            // A scalar or an array row is no named column, whatever it holds.
            (
                measured("planned", vec![value_sample(json!([20480]))]),
                "carries no `result_count`",
            ),
            (
                measured("planned", vec![value_sample(json!([[20480]]))]),
                "carries no `result_count`",
            ),
            (
                measured("planned", vec![value_sample(json!([{"other": 20480}]))]),
                "carries no `result_count`",
            ),
            (
                measured(
                    "planned",
                    vec![value_sample(json!([{"result_count": "20480"}]))],
                ),
                "not a number",
            ),
            (
                measured(
                    "another_query",
                    vec![value_sample(json!([{"result_count": 20480}]))],
                ),
                "missing measurement",
            ),
        ] {
            let results =
                enforce_expected_single_values(std::slice::from_ref(&query), &good, &result);
            assert_eq!("failed", results[1]["status"], "{:?}", results[1]);
            let reason_text = results[1]["reason"].as_str().unwrap_or_default();
            assert!(reason_text.contains(reason), "{reason_text}");
        }

        // A measurement shorter than the configured iterations is not the whole gate.
        let two_iterations = planned_query(json!({
            "query": "TQL EVAL (0, 0, '5s') count(some_metric) AS result_count",
            "iterations": 2,
            "thresholds": {"expected_single_value": {"result_count": 20480}},
        }));
        let short = measured(
            "planned",
            vec![value_sample(json!([{"result_count": 20480}]))],
        );
        let two_samples = measured(
            "planned",
            vec![
                value_sample(json!([{"result_count": 20480}])),
                value_sample(json!([{"result_count": 20480}])),
            ],
        );
        let results = enforce_expected_single_values(
            std::slice::from_ref(&two_iterations),
            &two_samples,
            &short,
        );
        assert_eq!("passed", results[0]["status"]);
        assert_eq!("failed", results[1]["status"]);
        assert!(
            results[1]["reason"]
                .as_str()
                .unwrap_or_default()
                .contains("measured 1 samples, not the 2 configured"),
            "{results:?}"
        );
    }

    #[test]
    fn expected_single_value_fails_the_case_on_its_own() {
        let query = planned_query(json!({
            "query": "TQL EVAL (0, 0, '5s') count(some_metric) AS result_count",
            "thresholds": {
                "expected_single_value": {"result_count": 20480},
                "max_candidate_latency_regression_pct": 25,
            },
        }));
        let base = measured(
            "planned",
            vec![value_sample(json!([{"result_count": 20480}]))],
        );
        let candidate = measured("planned", vec![value_sample(json!([{"result_count": 7}]))]);
        let results = enforce_thresholds(std::slice::from_ref(&query), &base, &candidate).unwrap();
        assert_eq!(3, results.len(), "{results:?}");
        let expected = results
            .iter()
            .find(|result| result["threshold"] == EXPECTED_SINGLE_VALUE)
            .expect("the value gate is reported");
        assert_eq!("passed", expected["status"]);
        assert_eq!("candidate", results[1]["target"]);
        assert_eq!("failed", results[1]["status"]);
        assert_eq!(json!(7.0), results[1]["actual"]);
        let latency = results
            .iter()
            .find(|result| result["threshold"] == "max_candidate_latency_regression_pct")
            .expect("the latency gate is reported");
        assert_eq!("passed", latency["status"]);
    }

    #[test]
    fn expected_single_value_is_rejected_before_either_target_is_contacted() {
        let case_path = Path::new("tests/perf/query_cases/tql_eval/case.toml");
        let eval = || {
            planned_query(json!({
                "query": "TQL EVAL (0, 0, '5s') count(some_metric) AS result_count",
                "thresholds": {"expected_single_value": {"result_count": 20480}},
            }))
        };
        assert!(validate_queries(case_path, &[eval()]).is_ok());

        for expected in [
            json!(20480),
            json!({}),
            json!({"result_count": 20480, "other": 1}),
            json!({"result_count": "20480"}),
            json!({" ": 20480}),
        ] {
            let query = planned_query(json!({
                "query": "TQL EVAL (0, 0, '5s') count(some_metric) AS result_count",
                "thresholds": {"expected_single_value": expected},
            }));
            let error = validate_queries(case_path, std::slice::from_ref(&query))
                .expect_err("a bad expected_single_value must be rejected")
                .to_string();
            assert!(error.contains("expected_single_value"), "{error}");
        }

        let mut analyze = eval();
        analyze.query = "TQL ANALYZE FORMAT JSON (0, 0, '5s') count(some_metric)".to_string();
        assert!(validate_queries(case_path, &[analyze]).is_err());

        let mut prom_http = eval();
        prom_http.kind = Some("prom_http".to_string());
        assert!(validate_queries(case_path, &[prom_http]).is_err());

        let mut session = eval();
        session.base_session_sql = vec!["SET time_zone = 'UTC'".to_string()];
        assert!(validate_queries(case_path, &[session]).is_err());

        let mut unmeasured = eval();
        unmeasured.iterations = 0;
        let error = validate_queries(case_path, &[unmeasured])
            .expect_err("a result gate without a sample is rejected")
            .to_string();
        assert!(error.contains("iterations"), "{error}");

        // The row is read from the measurement of the query's own unique, non-blank name.
        for name in [json!("  "), json!(null)] {
            let query = planned_query(json!({
                "name": name,
                "query": "TQL EVAL (0, 0, '5s') count(some_metric) AS result_count",
                "thresholds": {"expected_single_value": {"result_count": 20480}},
            }));
            let error = validate_queries(case_path, std::slice::from_ref(&query))
                .expect_err("a result gate needs its own non-blank name")
                .to_string();
            assert!(error.contains("has to be unique"), "{error}");
        }
        let error = validate_queries(case_path, &[eval(), eval()])
            .expect_err("a duplicated query name cannot identify the measurement")
            .to_string();
        assert!(error.contains("has to be unique"), "{error}");

        let blank_column = planned_query(json!({
            "query": "TQL EVAL (0, 0, '5s') count(some_metric) AS result_count",
            "thresholds": {"expected_single_value": {" ": 20480}},
        }));
        let error = validate_queries(case_path, &[blank_column])
            .expect_err("a blank column name is rejected")
            .to_string();
        assert!(error.contains("non-blank column"), "{error}");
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
            query_parallelism: None,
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
    fn require_native_query_must_be_a_tql_analyze_format_json_or_eval_statement() {
        let case_path = Path::new("tests/perf/query_cases/prom_native/case.toml");
        for (kind, statement) in [
            (Some("prom_http"), "rate(some_metric[5m])"),
            (Some("sql"), "SELECT count(*) FROM t"),
            (Some("sql"), "TQL EXPLAIN (0, 10, '5s') some_metric"),
            (
                Some("sql"),
                "TQL EVAL (0, 10, '5s') some_metric; TQL EVAL (0, 10, '5s') m2",
            ),
            // The parser reads the raw PromQL tail up to the end of the input, so a second
            // statement behind a terminator is only visible in the tokens.
            (
                Some("sql"),
                "TQL ANALYZE FORMAT JSON (0, 10, '5s') some_metric; SELECT 1",
            ),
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
            "TQL EVAL (0, 10, '5s') some_metric",
            "tql eval (0, 0, '5s', 0) count(some_metric) AS result_count",
            "TQL ANALYZE FORMAT JSON (0, 10, '5s') some_metric;",
            "TQL ANALYZE FORMAT JSON (0, 10, '5s') some_metric{path=\"/a;b\"}",
        ] {
            assert!(
                validate_queries(case_path, &[native_query(Some("sql"), statement)]).is_ok(),
                "{statement}"
            );
        }
    }

    #[test]
    fn a_tql_eval_is_proved_by_its_analyze_twin() {
        let twin = tql_eval_twin(
            "tql eval (0, 10, '5s', '2s') count by (k) (some_metric) AS result_count",
        )
        .expect("an EVAL has a twin")
        .to_string();
        assert_eq!(
            twin,
            "TQL ANALYZE FORMAT JSON (0, 10, '5s', '2s') count by (k) (some_metric) AS result_count"
        );
        assert_eq!(
            tql_eval_twin("TQL EVAL (0, 0, '5s') count(some_metric)").map(|twin| twin.to_string()),
            Some("TQL ANALYZE FORMAT JSON (0, 0, '5s') count(some_metric)".to_string())
        );

        // One statement may carry a terminator, and a `;` inside a literal is not a separator.
        assert_eq!(
            tql_eval_twin("TQL EVAL (0, 0, '5s') some_metric;").map(|twin| twin.to_string()),
            Some("TQL ANALYZE FORMAT JSON (0, 0, '5s') some_metric".to_string())
        );
        assert_eq!(
            tql_eval_twin("TQL EVAL (0, 0, '5s') some_metric{path=\"/a;b\"}")
                .map(|twin| twin.to_string()),
            Some("TQL ANALYZE FORMAT JSON (0, 0, '5s') some_metric{path=\"/a;b\"}".to_string())
        );

        for statement in [
            "TQL ANALYZE FORMAT JSON (0, 10, '5s') some_metric",
            "TQL EXPLAIN (0, 10, '5s') some_metric",
            "SELECT count(*) FROM t",
            "TQL EVAL (0, 10, '5s') some_metric; SELECT 1",
        ] {
            assert!(tql_eval_twin(statement).is_none(), "{statement}");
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
    fn query_parallelism_is_validated_before_either_target_is_contacted() {
        let case_path = Path::new("tests/perf/query_cases/parallel/case.toml");
        for (parallelism, accepted) in [
            (1, true),
            (MAX_QUERY_PARALLELISM, true),
            (0, false),
            (MAX_QUERY_PARALLELISM + 1, false),
        ] {
            let query = planned_query(json!({"query_parallelism": parallelism}));
            assert_eq!(Some(parallelism), query.query_parallelism);
            assert_eq!(
                accepted,
                validate_queries(case_path, std::slice::from_ref(&query)).is_ok(),
                "{parallelism}"
            );
        }

        // The Prometheus range request carries the header; a multi-statement one does not.
        let prom_http = planned_query(json!({
            "kind": "prom_http",
            "query": "sum(rate(some_metric[5m]))",
            "query_parallelism": 1,
        }));
        assert!(validate_queries(case_path, std::slice::from_ref(&prom_http)).is_ok());
        let mut native_eval = planned_query(json!({
            "require_native": true,
            "query_parallelism": 1,
        }));
        assert!(validate_queries(case_path, std::slice::from_ref(&native_eval)).is_ok());
        native_eval.candidate_session_sql = vec!["SET time_zone = 'UTC'".to_string()];
        let error = validate_queries(case_path, std::slice::from_ref(&native_eval))
            .expect_err("require_native with a session prefix must be rejected")
            .to_string();
        assert!(error.contains("require_native"), "{error}");
        assert!(error.contains("session statements"), "{error}");

        let mut parallel = planned_query(json!({"query_parallelism": 1}));
        assert!(validate_queries(case_path, std::slice::from_ref(&parallel)).is_ok());
        parallel.candidate_session_sql = vec!["SET time_zone = 'UTC'".to_string()];
        let error = validate_queries(case_path, std::slice::from_ref(&parallel))
            .expect_err("query_parallelism with a session prefix must be rejected")
            .to_string();
        assert!(error.contains("query_parallelism"), "{error}");
        assert!(error.contains("session statements"), "{error}");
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
            query_parallelism: None,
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

    fn scan_node(metrics: Value) -> Value {
        let mut node = plan_node("SeriesScanExec", "source=primary_key", vec![]);
        node["metrics"] = metrics;
        node
    }

    fn sample(cells: &[&str]) -> Value {
        json!({"ok": true, "status": 200, "latency_ms": 3.0, "response": analyze_body(cells)})
    }

    fn scan_measurement(iterations: usize, samples: Vec<Value>) -> Measurement {
        Measurement {
            name: Some("q".to_string()),
            kind: Some("sql".to_string()),
            iterations,
            samples,
            latency_ms_median: Some(1.0),
            latency_ms_p95: Some(1.0),
            status: "ok".to_string(),
        }
    }

    /// The result entry of one thresholds key of a query asking for `iterations` samples.
    fn scan_result(
        key: &str,
        limits: Value,
        iterations: usize,
        measurement: Option<&Measurement>,
    ) -> Value {
        let thresholds = Map::from_iter([(key.to_string(), limits)]);
        let limits = scan_metric_limits(&thresholds, key).unwrap().unwrap();
        let mut query = native_query(
            Some("sql"),
            "TQL ANALYZE FORMAT JSON (0, 10, '5s') rate(some_metric[5m])",
        );
        query.name = Some("q".to_string());
        query.iterations = iterations;
        scan_metric_result(&query, measurement, key, limits)
    }

    #[test]
    fn scan_metric_bounds_fail_a_plan_row_of_the_wrong_shape() {
        let valid = plan_node(
            "CooperativeExec",
            "",
            vec![scan_node(json!({"num_rows": 5}))],
        )
        .to_string();
        let nameless = json!({"name": " ", "children": [], "metrics": {}}).to_string();
        // Every row of a timed answer is a plan node of the shape `analyze.rs` serializes, apart
        // from the trailing `Total rows` line, so a row the bounds cannot be read from fails
        // instead of being dropped while its scans stay unchecked.
        for (malformed, reason) in [
            (nameless.as_str(), "without a name"),
            (
                r#"{"name":"a","children":[{"name":"b"}],"metrics":{}}"#,
                "children",
            ),
            ("{}", "without a name"),
            ("[false]", "is not a plan node"),
            ("Total rows corrupted", "is not a JSON plan node"),
        ] {
            let measured = scan_measurement(1, vec![sample(&[valid.as_str(), malformed])]);
            let result = scan_result(MIN_SCAN_METRICS, json!({"num_rows": 5}), 1, Some(&measured));
            assert_eq!(result["status"], "failed", "{malformed}");
            let text = result["reason"].as_str().unwrap();
            assert!(text.contains(reason), "{malformed}: {text}");
        }

        let measured = scan_measurement(1, vec![sample(&[valid.as_str(), "Total rows: 580"])]);
        let result = scan_result(MIN_SCAN_METRICS, json!({"num_rows": 5}), 1, Some(&measured));
        assert_eq!(result["status"], "passed", "{result}");
    }

    #[test]
    fn scan_metric_bounds_read_every_stage_row() {
        let nested = plan_node(
            "CooperativeExec",
            "",
            vec![scan_node(json!({"num_rows": 7}))],
        )
        .to_string();
        let stage = scan_node(json!({"num_rows": 9})).to_string();
        let measured = scan_measurement(1, vec![sample(&[nested.as_str(), stage.as_str()])]);
        let result = scan_result(MIN_SCAN_METRICS, json!({"num_rows": 5}), 1, Some(&measured));
        assert_eq!(result["status"], "passed", "{result}");
        assert_eq!(result["actuals"][0]["scans"][1]["num_rows"], json!(9));

        // A distributed answer repeats `(stage, node)` identifiers, so every row is read: the scan
        // that went out of bounds fails even though the other one satisfies the bound.
        let row =
            |metrics: Value| json!({"stage": 1, "node": 0, "plan": scan_node(metrics).to_string()});
        let repeated = json!({"ok": true, "status": 200, "latency_ms": 3.0, "response": {"data": [
            row(json!({"num_rows": 5})),
            row(json!({"num_rows": 50})),
        ]}});
        let measured = scan_measurement(1, vec![repeated]);
        let result = scan_result(
            MAX_SCAN_METRICS,
            json!({"num_rows": 10}),
            1,
            Some(&measured),
        );
        assert_eq!(result["status"], "failed");
        assert_eq!(result["scans"], json!(2));
        let text = result["reason"].as_str().unwrap();
        assert!(
            text.contains("scan 2 reports `num_rows` = 50, above"),
            "{text}"
        );
    }

    #[test]
    fn scan_metric_bounds_check_every_measured_sample() {
        let first = scan_node(json!({"num_rows": 7})).to_string();
        let second = scan_node(json!({"num_rows": 3})).to_string();
        let third = plan_node(
            "CooperativeExec",
            "",
            vec![
                scan_node(json!({"other_metric": 40})),
                scan_node(json!({"num_rows": "8"})),
            ],
        )
        .to_string();
        let measured = scan_measurement(
            3,
            vec![
                sample(&[first.as_str()]),
                sample(&[second.as_str()]),
                sample(&[third.as_str()]),
            ],
        );
        let result = scan_result(MIN_SCAN_METRICS, json!({"num_rows": 5}), 3, Some(&measured));
        assert_eq!(result["status"], "failed");
        // The first samples keep their figures although a later sample failed, and the minimum is
        // never read across samples: `7 + 3` would clear it.
        assert_eq!(result["actuals"][0]["scans"][0]["num_rows"], json!(7));
        assert_eq!(result["actuals"][1]["sample"], json!(2));
        let text = result["reason"].as_str().unwrap();
        assert!(
            text.contains("sample 2 scan 1 reports `num_rows` = 3, below"),
            "{text}"
        );
        assert!(
            text.contains("sample 3 scan 1 reports no unsigned `num_rows`"),
            "{text}"
        );
        assert!(
            text.contains("sample 3 scan 2 reports no unsigned `num_rows`"),
            "{text}"
        );

        // A query the candidate skipped, a query that asks for no iteration, and a measurement
        // short of the configured iterations prove nothing. Every measurement below reports as many
        // samples as it holds, so the count has to come from the configured query.
        let missing = scan_result(MAX_SCAN_METRICS, json!({"num_rows": 10}), 3, None);
        assert_eq!(missing["status"], "failed");
        assert_eq!(missing["actuals"], json!([]));
        let none = scan_measurement(0, Vec::new());
        let result = scan_result(MAX_SCAN_METRICS, json!({"num_rows": 10}), 0, Some(&none));
        assert_eq!(result["status"], "failed");
        let text = result["reason"].as_str().unwrap();
        assert!(text.contains("asks for no measured iteration"), "{text}");
        let short = scan_measurement(1, vec![sample(&[first.as_str()])]);
        let result = scan_result(MAX_SCAN_METRICS, json!({"num_rows": 10}), 3, Some(&short));
        let text = result["reason"].as_str().unwrap();
        assert!(
            text.contains("measured 1 samples of its 3 iterations"),
            "{text}"
        );
    }

    #[test]
    fn scan_metric_bounds_keep_the_latency_entry_and_exempt_the_base() {
        let mut query = native_query(
            Some("sql"),
            "TQL ANALYZE FORMAT JSON (0, 10, '5s') rate(some_metric[5m])",
        );
        query.name = Some("q".to_string());
        query.thresholds = serde_json::from_value(json!({
            "max_candidate_latency_regression_pct": 25.0,
            "candidate_min_scan_metrics": {"num_rows": 5},
        }))
        .unwrap();
        // The base predates the metric and answers no plan at all; only the candidate is read.
        let scan = scan_node(json!({"num_rows": 7})).to_string();
        let candidate = QueryResult {
            validation: vec![],
            validation_errors: vec![],
            measurements: vec![scan_measurement(1, vec![sample(&[scan.as_str()])])],
            status: "ok".to_string(),
        };
        let results = enforce_thresholds(&[query], &measured_result(200.0), &candidate).unwrap();
        assert_eq!(2, results.len());
        assert_eq!(
            results[0]["threshold"],
            "max_candidate_latency_regression_pct"
        );
        assert_eq!(results[0]["status"], "passed");
        assert_eq!(results[1]["threshold"], MIN_SCAN_METRICS);
        assert_eq!(results[1]["status"], "passed");
        assert_eq!(results[1]["actuals"][0]["scans"][0]["num_rows"], json!(7));

        // A query without the keys keeps exactly the entries it produced before.
        let results = enforce_thresholds(
            &[speedup_query(50.0)],
            &measured_result(200.0),
            &measured_result(20.0),
        )
        .unwrap();
        assert_eq!(1, results.len());
    }

    #[test]
    fn scan_metric_bounds_are_rejected_as_a_case_defect() {
        let case_path = Path::new("tests/perf/query_cases/prom_native/case.toml");
        let analyze = "TQL ANALYZE FORMAT JSON (0, 10, '5s') rate(some_metric[5m])";
        let bounded = |statement: &str, thresholds: Value| {
            let mut query = native_query(Some("sql"), statement);
            query.thresholds = serde_json::from_value(thresholds).unwrap();
            query
        };

        // A limit table the runner cannot read would leave its metric unchecked.
        for thresholds in [
            json!({"candidate_min_scan_metrics": 5}),
            json!({"candidate_min_scan_metrics": {}}),
            json!({"candidate_min_scan_metrics": {"num_rows": -1}}),
            json!({"candidate_max_scan_metrics": {"num_rows": 1.5}}),
        ] {
            let query = bounded(analyze, thresholds.clone());
            let error = validate_queries(case_path, &[query])
                .expect_err("an unreadable limit table must be rejected")
                .to_string();
            assert!(error.contains("unsigned integers"), "{thresholds}: {error}");
        }

        // Only an ANALYZE JSON answer carries the plan trees of the query, so `require_native`
        // alone -- which a future EVAL form may also satisfy -- is not enough.
        let query = bounded(
            "TQL EVAL (0, 10, '5s') some_metric",
            json!({"candidate_min_scan_metrics": {"num_rows": 5}}),
        );
        let error = validate_queries(case_path, &[query])
            .expect_err("bounds need an ANALYZE JSON plan")
            .to_string();
        assert!(error.contains("TQL ANALYZE ... FORMAT JSON"), "{error}");

        // The runner reads a measurement's bounds by query name, so the name has to be there and
        // has to identify one query.
        let max_bounds = json!({"candidate_max_scan_metrics": {"num_rows": 5}});
        for name in [None, Some(String::new()), Some("  ".to_string())] {
            let mut query = bounded(analyze, max_bounds.clone());
            query.name = name;
            let error = validate_queries(case_path, &[query])
                .expect_err("bounds need a query name")
                .to_string();
            assert!(error.contains("without a name"), "{error}");
        }
        let unique = bounded(analyze, max_bounds);
        let error = validate_queries(
            case_path,
            &[unique.clone(), native_query(Some("sql"), analyze)],
        )
        .expect_err("bounds need a unique query name")
        .to_string();
        assert!(error.contains("not unique"), "{error}");

        // Two queries of one name stay legal without bounds, and a bounded query without one is.
        assert!(
            validate_queries(
                case_path,
                &[
                    native_query(Some("sql"), analyze),
                    native_query(Some("sql"), analyze)
                ],
            )
            .is_ok()
        );
        assert!(validate_queries(case_path, &[unique]).is_ok());
    }
}
