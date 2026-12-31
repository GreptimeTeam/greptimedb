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

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use api::v1::RowInsertRequests;
use common_error::ext::BoxedError;
use common_query::Output;
use futures::future::ready;
use operator::insert::{ExemplarBatch, PreparedMetricInserts};
use session::context::QueryContextRef;
use snafu::ResultExt;

use crate::batcher::logical_table::LogicalTablePendingRowsBatcher;
use crate::error::{self, Result};
use crate::exemplar::ExemplarRequests;
use crate::http::prom_store::{PHYSICAL_TABLE_PARAM, PromWriteBatch};
use crate::query_handler::PromStoreProtocolHandlerRef;

#[derive(Default)]
pub(super) struct Outcome {
    pub cost: usize,
    pub accepted: bool,
    /// Accepted rows on success; confirmed storage writes on error.
    pub written: [u64; 3],
    pub error: Option<error::Error>,
}

impl Outcome {
    async fn record(&mut self, kind: usize, output: Result<Output>) {
        match output {
            Ok(output) => {
                self.cost += output.meta.cost;
                let progress = output.write_progress().await;
                self.written[kind] += progress.affected_rows as u64;
                if let Err(error) = progress.into_result().context(error::ExecuteGrpcQuerySnafu) {
                    self.error.get_or_insert(error);
                }
            }
            Err(error) => {
                self.error.get_or_insert(error);
            }
        }
    }
}

enum PreparedWrite {
    Metric(PreparedMetricInserts),
    Rows(RowInsertRequests),
    Exemplars(ExemplarBatch),
}

/// Preflights all destinations together, retaining per-kind write progress.
pub(super) async fn write(
    handler: PromStoreProtocolHandlerRef,
    batcher: Option<Arc<LogicalTablePendingRowsBatcher>>,
    metric_engine: bool,
    samples: Vec<PromWriteBatch>,
    histograms: Vec<PromWriteBatch>,
    exemplars: ExemplarRequests,
    ctx: QueryContextRef,
) -> Outcome {
    match prepare(&handler, samples, histograms, exemplars, ctx).await {
        Ok((writes, targets)) => {
            let mut sources = Vec::new();
            let mut prepared = Vec::new();
            let mut source_failed = false;
            for (kind, ctx, batch) in writes {
                match (kind != 2 && metric_engine, batch) {
                    (true, PreparedWrite::Rows(request)) => {
                        let (pinned, other): (Vec<_>, Vec<_>) =
                            request.inserts.into_iter().partition(|request| {
                                targets.contains(&(
                                    ctx.current_catalog().to_string(),
                                    ctx.current_schema(),
                                    request.table_name.clone(),
                                ))
                            });
                        if !other.is_empty() {
                            prepared.push((
                                kind,
                                ctx.clone(),
                                Ok(PreparedWrite::Rows(RowInsertRequests { inserts: other })),
                            ));
                        }
                        if !pinned.is_empty() {
                            let result = handler
                                .prepare_metric_write(
                                    RowInsertRequests { inserts: pinned },
                                    ctx.clone(),
                                )
                                .await;
                            if let Ok(request) = &result {
                                sources.extend(request.source_tables().cloned());
                            } else {
                                source_failed = true;
                            }
                            prepared.push((kind, ctx, result.map(PreparedWrite::Metric)));
                        }
                    }
                    (_, write) => {
                        prepared.push((kind, ctx, Ok(write)));
                    }
                }
            }
            // A failed source preparation must not fall back to a newer table with the same name.
            if source_failed {
                prepared.retain(|(kind, _, _)| *kind != 2);
            }
            let sample_batches = prepared.iter().filter_map(|(kind, ctx, request)| {
                if *kind == 0
                    && let Ok(PreparedWrite::Rows(request)) = request
                {
                    Some((ctx, request))
                } else {
                    None
                }
            });
            let batcher = if metric_engine
                && let Some(batcher) = batcher.as_ref()
                && batcher.accepts_bulk_destinations(sample_batches).await
            {
                Some(batcher)
            } else {
                None
            };
            let (related, other): (Vec<_>, Vec<_>) =
                prepared.into_iter().partition(|(kind, _, request)| {
                    *kind == 2 || !matches!(request, Ok(PreparedWrite::Rows(_)))
                });
            let submit = async |(kind, ctx, request)| {
                let mut deferred = false;
                let output = match request {
                    Err(error) => Err(error),
                    Ok(PreparedWrite::Metric(request)) => {
                        handler.write_prepared_metric(request, ctx).await
                    }
                    Ok(PreparedWrite::Exemplars(batch)) => {
                        if !metric_engine {
                            error::NotSupportedSnafu {
                                feat: "exemplars require metric-engine ingestion",
                            }
                            .fail()
                        } else {
                            handler
                                .write_exemplars_with_sources(batch, ctx, &sources)
                                .await
                        }
                    }
                    Ok(PreparedWrite::Rows(request)) => {
                        if kind == 0
                            && let Some(batcher) = batcher
                        {
                            deferred = !batcher.is_synchronous();
                            batcher
                                .submit_output_with(request, ctx, |_| ready(Ok(())))
                                .await
                                .map(|(output, ())| output)
                        } else {
                            handler.write_prepared(request, ctx, metric_engine).await
                        }
                    }
                };
                (output, deferred)
            };
            let mut outcome = Outcome::default();
            let ((), outputs) = tokio::join!(
                async {
                    for write in related {
                        let kind = write.0;
                        if kind == 2 && source_failed {
                            continue;
                        }
                        let (output, _) = submit(write).await;
                        // Successful submissions can still carry source storage failures.
                        outcome.record(kind, output).await;
                        source_failed |= kind != 2 && outcome.error.is_some();
                    }
                },
                async {
                    let mut outputs = Vec::with_capacity(other.len());
                    // Serialize schema preparation for batches resolving to the same table.
                    for write in other {
                        let kind = write.0;
                        let (output, deferred) = submit(write).await;
                        outputs.push((kind, output, deferred));
                    }
                    outputs
                },
            );
            let mut pending_samples = Vec::new();
            for (kind, output, deferred) in outputs {
                match output {
                    Ok(output) if deferred && !output.meta.write_completions.is_empty() => {
                        outcome.cost += output.meta.cost;
                        pending_samples.push(output);
                    }
                    output => outcome.record(kind, output).await,
                }
            }
            if outcome.error.is_none() {
                outcome.accepted = !pending_samples.is_empty();
                outcome.written[0] += pending_samples
                    .iter()
                    .map(|output| output.extract_rows_and_cost().0 as u64)
                    .sum::<u64>();
            } else {
                // Split submissions may share a counter; each completion owns its row count.
                for output in pending_samples {
                    outcome.written[0] += output.write_progress().await.affected_rows as u64;
                }
            }
            outcome
        }
        Err(error) => Outcome {
            error: Some(error),
            ..Default::default()
        },
    }
}

async fn prepare(
    handler: &PromStoreProtocolHandlerRef,
    samples: Vec<PromWriteBatch>,
    histograms: Vec<PromWriteBatch>,
    exemplars: ExemplarRequests,
    ctx: QueryContextRef,
) -> Result<(
    Vec<(usize, QueryContextRef, PreparedWrite)>,
    HashSet<(String, String, String)>,
)> {
    let mut writes = Vec::new();
    let mut targets = HashSet::new();
    let mut physical_tables = HashMap::new();
    for (kind, batches) in [samples, histograms].into_iter().enumerate() {
        for (ctx, request) in batches {
            // Match the decoded exemplar schema before interceptors can reroute the batch.
            for insert in &request.inserts {
                physical_tables
                    .entry((
                        ctx.current_catalog().to_string(),
                        ctx.current_schema(),
                        insert.table_name.clone(),
                    ))
                    .or_insert_with(|| ctx.extension(PHYSICAL_TABLE_PARAM).map(str::to_owned));
            }
            handler.pre_write(&request, ctx.clone()).await?;
            // Keep per-batch routing options when admitting database-wide totals.
            writes.push((
                kind,
                Arc::new(ctx.with_confirmed_writes()),
                PreparedWrite::Rows(request),
            ));
        }
    }
    for (schema, exemplars) in exemplars {
        let target = ctx.fork();
        if let Some(schema) = schema {
            target.set_current_schema(&schema);
        }
        let mut groups = BTreeMap::<_, Vec<_>>::new();
        for exemplar in exemplars {
            let key = (
                target.current_catalog().to_string(),
                target.current_schema(),
                exemplar.metric.to_string(),
            );
            let physical = physical_tables
                .get(&key)
                .and_then(Option::as_deref)
                .or_else(|| target.extension(PHYSICAL_TABLE_PARAM));
            groups.entry(physical).or_default().push(exemplar);
        }
        for (physical, rows) in groups {
            let mut target = target.fork();
            if let Some(physical) = physical {
                target.set_extension(PHYSICAL_TABLE_PARAM, physical);
            }
            let batch = ExemplarBatch::try_new(rows)?;
            let target = Arc::new(target);
            handler.pre_write_exemplars(&batch, target.clone()).await?;
            let target = Arc::new(target.with_confirmed_writes());
            targets.extend(batch.sources().iter().map(|name| {
                (
                    target.current_catalog().to_string(),
                    target.current_schema(),
                    name.clone(),
                )
            }));
            writes.push((2, target, PreparedWrite::Exemplars(batch)));
        }
    }
    let counts = writes
        .iter()
        .map(|(_, _, write)| match write {
            PreparedWrite::Rows(requests) => requests
                .inserts
                .iter()
                .filter_map(|r| r.rows.as_ref())
                .try_fold(0u64, |total, rows| {
                    total.checked_add(rows.rows.len() as u64).ok_or_else(|| {
                        error::InvalidPromRemoteRequestSnafu {
                            msg: "Insert row count exceeds u64::MAX",
                        }
                        .build()
                    })
                }),
            PreparedWrite::Exemplars(batch) => Ok(batch.len() as u64),
            PreparedWrite::Metric(_) => unreachable!(),
        })
        .collect::<Result<Vec<_>>>()?;
    operator::insert::admit_insert_row_counts(
        writes
            .iter_mut()
            .zip(counts)
            .map(|((_, ctx, _), count)| (ctx, count)),
    )
    .await
    .map_err(BoxedError::new)
    .context(error::ExecuteGrpcQuerySnafu)?;
    Ok((writes, targets))
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, Ordering};

    use api::prom_store::remote::ReadRequest;
    use api::v1::{Row, RowInsertRequest, Rows};
    use async_trait::async_trait;
    use common_query::{Output, OutputData, OutputMeta, WriteCompletion, WriteProgress};
    use session::context::QueryContext;
    use tokio::sync::Notify;

    use super::*;
    use crate::exemplar::Exemplar;
    use crate::query_handler::{PromStoreProtocolHandler, PromStoreResponse};

    #[derive(Clone, Copy, Default)]
    enum WriteResult {
        #[default]
        Success,
        ImmediateFailure,
        CompletionFailure,
    }

    #[derive(Default)]
    struct Handler {
        events: Mutex<Vec<String>>,
        source_result: WriteResult,
        other_result: WriteResult,
        source_completion: Option<Arc<Notify>>,
        other_submission: Option<Arc<Notify>>,
        deny_schema: bool,
        fail_preparation: bool,
        check_serial: bool,
        writing: AtomicBool,
    }

    impl Handler {
        async fn write_metric(&self, ctx: QueryContextRef, source: bool) -> Result<Output> {
            if self.check_serial && !source {
                assert!(!self.writing.swap(true, Ordering::SeqCst));
                tokio::task::yield_now().await;
                self.writing.store(false, Ordering::SeqCst);
            }
            assert!(ctx.confirmed_writes());
            assert_eq!(
                ctx.write_rows_to_admit(ctx.current_catalog(), &ctx.current_schema(), 3),
                0
            );
            self.events.lock().unwrap().push("metric".into());
            let result = if source {
                self.source_result
            } else {
                self.other_result
            };
            if matches!(result, WriteResult::ImmediateFailure) {
                return error::InternalSnafu {
                    err_msg: "immediate metric failure",
                }
                .fail();
            }
            let gate = source.then(|| self.source_completion.clone()).flatten();
            let counter = ctx.write_progress().cloned();
            let completion = WriteCompletion::with_progress(async move {
                if let Some(gate) = gate {
                    gate.notified().await;
                }
                let failed = matches!(result, WriteResult::CompletionFailure);
                let affected_rows = if failed { 1 } else { 2 };
                if let Some(counter) = counter {
                    counter.add_written(affected_rows);
                }
                WriteProgress {
                    affected_rows,
                    error: failed.then(|| {
                        Arc::new(BoxedError::new(
                            error::InternalSnafu {
                                err_msg: "late metric failure",
                            }
                            .build(),
                        ))
                    }),
                }
            });
            Ok(Output::new(
                OutputData::AffectedRows(2),
                OutputMeta {
                    cost: 2,
                    write_completions: vec![completion],
                    ..Default::default()
                },
            ))
        }
    }

    #[async_trait]
    impl PromStoreProtocolHandler for Handler {
        async fn prepare_metric_write(
            &self,
            _: RowInsertRequests,
            _: QueryContextRef,
        ) -> Result<PreparedMetricInserts> {
            if self.fail_preparation {
                return error::InvalidPromRemoteRequestSnafu {
                    msg: "source preparation failed",
                }
                .fail();
            }
            Ok(PreparedMetricInserts::default())
        }

        async fn write_prepared_metric(
            &self,
            _: PreparedMetricInserts,
            ctx: QueryContextRef,
        ) -> Result<Output> {
            self.write_metric(ctx, true).await
        }

        async fn pre_write(&self, request: &RowInsertRequests, ctx: QueryContextRef) -> Result<()> {
            self.events
                .lock()
                .unwrap()
                .push(format!("pre:{}", ctx.current_schema()));
            assert!(!request.inserts.is_empty());
            if self.deny_schema && ctx.current_schema() == "other" {
                return error::InvalidPromRemoteRequestSnafu {
                    msg: "denied destination",
                }
                .fail();
            }
            if let Some(schema) = ctx.extension("resolved_schema") {
                ctx.set_current_schema(schema);
            }
            Ok(())
        }

        async fn pre_write_exemplars(
            &self,
            exemplars: &ExemplarBatch,
            ctx: QueryContextRef,
        ) -> Result<()> {
            self.events
                .lock()
                .unwrap()
                .push(format!("pre:{}", ctx.current_schema()));
            assert!(!exemplars.is_empty());
            if let Some(phy) = ctx.extension(PHYSICAL_TABLE_PARAM) {
                self.events
                    .lock()
                    .unwrap()
                    .push(format!("{}:{phy}", exemplars.sources().first().unwrap()));
            } else {
                assert_eq!(exemplars.sources(), &BTreeSet::from(["metric".into()]));
            }
            if self.deny_schema && ctx.current_schema() == "other" {
                return error::InvalidPromRemoteRequestSnafu {
                    msg: "denied destination",
                }
                .fail();
            }
            if let Some(schema) = ctx.extension("resolved_schema") {
                ctx.set_current_schema(schema);
            }
            Ok(())
        }

        async fn write_prepared(
            &self,
            _request: RowInsertRequests,
            ctx: QueryContextRef,
            _: bool,
        ) -> Result<Output> {
            if let Some(gate) = &self.other_submission {
                gate.notified().await;
            }
            self.write_metric(ctx, false).await
        }

        async fn write_exemplars_prepared(
            &self,
            _: ExemplarBatch,
            ctx: QueryContextRef,
        ) -> Result<Output> {
            assert!(ctx.confirmed_writes());
            assert_eq!(
                ctx.write_rows_to_admit(ctx.current_catalog(), &ctx.current_schema(), 1),
                0
            );
            self.events.lock().unwrap().push("exemplar".into());
            if let Some(counter) = ctx.write_progress() {
                counter.add_written(1);
            }
            Ok(Output::new(
                OutputData::AffectedRows(1),
                OutputMeta::new_with_cost(1),
            ))
        }

        async fn write(&self, _: RowInsertRequests, _: QueryContextRef, _: bool) -> Result<Output> {
            unreachable!()
        }
        async fn write_all(
            &self,
            _: Vec<(QueryContextRef, RowInsertRequests)>,
            _: bool,
        ) -> Result<Vec<Result<Output>>> {
            unreachable!()
        }
        async fn read(&self, _: ReadRequest, _: QueryContextRef) -> Result<PromStoreResponse> {
            unreachable!()
        }
    }

    fn metric_request(tables: &[&str], num_rows: usize) -> RowInsertRequests {
        RowInsertRequests {
            inserts: tables
                .iter()
                .map(|name| RowInsertRequest {
                    table_name: (*name).into(),
                    rows: Some(Rows {
                        schema: vec![],
                        rows: vec![Row { values: vec![] }; num_rows],
                    }),
                })
                .collect(),
        }
    }

    fn exemplar_requests(schema: Option<String>) -> ExemplarRequests {
        ExemplarRequests::from([(
            schema,
            vec![Exemplar {
                metric: "metric".into(),
                series_labels: BTreeMap::new().into(),
                labels: BTreeMap::new(),
                timestamp: 1,
                value: 1.0,
            }],
        )])
    }

    #[tokio::test]
    async fn exemplar_requires_successful_metric_engine_source_preparation() {
        for metric_engine in [false, true] {
            let handler = Arc::new(Handler {
                fail_preparation: true,
                ..Default::default()
            });
            let ctx = QueryContext::arc();
            let samples = if metric_engine {
                vec![(ctx.clone(), metric_request(&["metric"], 1))]
            } else {
                vec![]
            };
            let outcome = write(
                handler.clone(),
                None,
                metric_engine,
                samples,
                vec![],
                exemplar_requests(None),
                ctx,
            )
            .await;
            assert!(outcome.error.is_some());
            assert_eq!(outcome.written, [0, 0, 0]);
            assert!(
                !handler
                    .events
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|e| e == "metric" || e == "exemplar")
            );
        }
    }

    #[tokio::test]
    async fn exemplar_preflight_uses_each_series_physical_table() {
        let handler = Arc::new(Handler::default());
        let ctx = QueryContext::arc();
        let batch = |metric: &str, phy: &str| {
            let mut local = ctx.fork();
            local.set_extension(PHYSICAL_TABLE_PARAM, phy);
            (Arc::new(local), metric_request(&[metric], 1))
        };
        let mut requests = exemplar_requests(None);
        let rows = requests.get_mut(&None).unwrap();
        rows.push(Exemplar {
            metric: "latency".into(),
            ..rows[0].clone()
        });
        let (writes, _) = prepare(
            &(handler.clone() as PromStoreProtocolHandlerRef),
            vec![batch("metric", "phy_b")],
            vec![batch("latency", "phy_a")],
            requests,
            ctx,
        )
        .await
        .unwrap();
        assert_eq!(writes.len(), 4);
        let events = handler.events.lock().unwrap();
        assert!(events.contains(&"metric:phy_b".into()));
        assert!(events.contains(&"latency:phy_a".into()));
    }

    #[tokio::test]
    async fn exemplar_only_series_shares_request_physical_table() {
        let handler = Arc::new(Handler::default());
        let mut ctx = QueryContext::with("greptime", "public");
        ctx.set_extension(PHYSICAL_TABLE_PARAM, "url_phy");
        let ctx = Arc::new(ctx);
        let mut requests = exemplar_requests(None);
        let rows = requests.get_mut(&None).unwrap();
        rows.push(Exemplar {
            metric: "only".into(),
            ..rows[0].clone()
        });
        let (writes, _) = prepare(
            &(handler.clone() as PromStoreProtocolHandlerRef),
            vec![(ctx.clone(), metric_request(&["metric"], 1))],
            vec![],
            requests,
            ctx,
        )
        .await
        .unwrap();
        assert_eq!(writes.len(), 2);
        assert!(matches!(&writes[1].2, PreparedWrite::Exemplars(batch) if batch.len() == 2));
        assert_eq!(
            *handler.events.lock().unwrap(),
            ["pre:public", "pre:public", "metric:url_phy"]
        );
    }

    #[tokio::test]
    async fn exemplar_preserves_batch_routing_after_preflight() {
        let handler: PromStoreProtocolHandlerRef = Arc::new(Handler::default());
        let mut ctx = QueryContext::with("greptime", "public");
        ctx.set_extension("resolved_schema", "tenant");
        let ctx = Arc::new(ctx);
        let batch = |physical: Option<&str>| {
            let mut target = ctx.fork();
            if let Some(physical) = physical {
                target.set_extension(PHYSICAL_TABLE_PARAM, physical);
            }
            (Arc::new(target), metric_request(&["metric"], 1))
        };
        let (writes, targets) = prepare(
            &handler,
            vec![
                batch(Some("physical_a")),
                batch(Some("physical_b")),
                batch(None),
            ],
            vec![batch(Some("histogram_physical"))],
            exemplar_requests(None),
            ctx,
        )
        .await
        .unwrap();
        assert_eq!(
            targets,
            HashSet::from([("greptime".into(), "tenant".into(), "metric".into())])
        );
        let expected = [
            (0, Some("physical_a")),
            (0, Some("physical_b")),
            (0, None),
            (1, Some("histogram_physical")),
            (2, Some("physical_a")),
        ];
        assert_eq!(writes.len(), expected.len());
        for ((kind, ctx, request), (expected_kind, physical)) in writes.into_iter().zip(expected) {
            assert_eq!(kind, expected_kind);
            assert_eq!(ctx.extension(PHYSICAL_TABLE_PARAM), physical);
            assert_eq!(ctx.current_schema(), "tenant");
            assert!(ctx.confirmed_writes());
            assert_eq!(ctx.write_rows_to_admit("greptime", "tenant", 1), 0);
            match request {
                PreparedWrite::Rows(request) => assert_eq!(request.inserts.len(), 1),
                PreparedWrite::Exemplars(batch) => assert_eq!(batch.len(), 1),
                PreparedWrite::Metric(_) => unreachable!(),
            }
        }
    }

    #[tokio::test]
    async fn exemplar_submits_unrelated_metric_batches_sequentially() {
        let handler = Arc::new(Handler {
            check_serial: true,
            ..Default::default()
        });
        let ctx = QueryContext::arc();
        let samples = ["metric", "other", "other"]
            .into_iter()
            .map(|name| (Arc::new(ctx.fork()), metric_request(&[name], 2)))
            .collect();
        let outcome = write(
            handler,
            None,
            true,
            samples,
            vec![],
            exemplar_requests(None),
            ctx,
        )
        .await;
        assert!(outcome.error.is_none());
        assert_eq!(outcome.written, [6, 0, 1]);
    }

    #[tokio::test]
    async fn exemplar_waits_for_source_completion() {
        for histogram in [false, true] {
            for failed in [false, true] {
                for block_source in [false, true] {
                    let gate = Arc::new(Notify::new());
                    let handler = Arc::new(Handler {
                        source_result: if failed {
                            WriteResult::CompletionFailure
                        } else {
                            WriteResult::Success
                        },
                        source_completion: block_source.then(|| gate.clone()),
                        other_submission: (!block_source).then(|| gate.clone()),
                        ..Default::default()
                    });
                    let ctx = QueryContext::arc();
                    let batch = |name: &str| (ctx.clone(), metric_request(&[name], 2));
                    let (samples, histograms) = if histogram {
                        (vec![batch("other")], vec![batch("metric")])
                    } else {
                        (vec![batch("metric"), batch("other")], vec![])
                    };
                    let response = write(
                        handler.clone(),
                        None,
                        true,
                        samples,
                        histograms,
                        exemplar_requests(None),
                        ctx,
                    );
                    tokio::pin!(response);
                    assert!(futures::poll!(&mut response).is_pending());
                    {
                        let events = handler.events.lock().unwrap();
                        assert_eq!(
                            events.iter().filter(|event| *event == "metric").count(),
                            1 + usize::from(block_source)
                        );
                        assert_eq!(
                            events.iter().any(|event| event == "exemplar"),
                            !block_source && !failed
                        );
                    }
                    gate.notify_one();
                    let outcome = response.await;
                    let source_rows = if failed { 1 } else { 2 };
                    let exemplars = u64::from(!failed);
                    assert_eq!(outcome.error.is_some(), failed);
                    assert_eq!(
                        outcome.written,
                        if histogram {
                            [2, source_rows, exemplars]
                        } else {
                            [2 + source_rows, 0, exemplars]
                        }
                    );
                    assert_eq!(outcome.cost, 4 + exemplars as usize);
                }
            }
        }
    }

    #[tokio::test]
    async fn exemplar_only_depends_on_its_source_writes() {
        for (source_result, other_result, source_rows, other_rows, exemplars) in [
            (
                WriteResult::ImmediateFailure,
                WriteResult::Success,
                Some(0),
                2,
                0,
            ),
            (
                WriteResult::Success,
                WriteResult::ImmediateFailure,
                Some(2),
                0,
                1,
            ),
            (
                WriteResult::Success,
                WriteResult::CompletionFailure,
                Some(2),
                1,
                1,
            ),
            (
                WriteResult::Success,
                WriteResult::CompletionFailure,
                None,
                1,
                1,
            ),
        ] {
            let handler = Arc::new(Handler {
                source_result,
                other_result,
                ..Default::default()
            });
            let ctx = QueryContext::arc();
            let tables = [Some("other"), source_rows.map(|_| "metric")]
                .into_iter()
                .flatten()
                .collect::<Vec<_>>();
            let outcome = write(
                handler,
                None,
                true,
                vec![(ctx.clone(), metric_request(&tables, 2))],
                vec![],
                exemplar_requests(None),
                ctx,
            )
            .await;
            assert!(outcome.error.is_some());
            assert_eq!(
                outcome.written,
                [source_rows.unwrap_or(0) + other_rows, 0, exemplars]
            );
        }
    }

    #[tokio::test]
    async fn exemplar_v2_batching_acknowledgement_and_partial_counts() {
        use api::greptime_proto::io::prometheus::write::v2;
        use common_memory_manager::OnExhaustedPolicy;
        use prost::Message;

        use crate::batcher::logical_table::submission::{WorkerCommand, submission_batcher};
        use crate::http::extractor::PipelineInfo;
        use crate::http::prom_store::{PromStoreState, RemoteWriteQuery, remote_write_v2};
        use crate::prom_remote_write::REMOTE_WRITE_V2_VERSION;
        use crate::prom_remote_write::validation::PromValidationMode;
        use crate::request_memory_limiter::ServerMemoryLimiter;

        for (sync, successful_writes) in
            [(false, false), (false, true), (true, false), (true, true)]
        {
            let (batcher, mut receiver) = submission_batcher(sync).await;
            let limiter = ServerMemoryLimiter::new(1024 * 1024, OnExhaustedPolicy::Fail);
            let db = "exemplar_confirmed_counts";
            let counters = [
                &*crate::metrics::PROM_STORE_REMOTE_WRITE_SAMPLES,
                &*crate::metrics::PROM_STORE_REMOTE_WRITE_EXEMPLARS,
            ]
            .map(|counter| counter.with_label_values(&[db, REMOTE_WRITE_V2_VERSION]));
            let before = counters.each_ref().map(|counter| counter.get());
            let request = v2::Request {
                symbols: vec![
                    String::new(),
                    "__name__".into(),
                    "metric".into(),
                    "cpu".into(),
                ],
                timeseries: vec![
                    v2::TimeSeries {
                        labels_refs: vec![1, 2],
                        samples: vec![
                            v2::Sample {
                                timestamp: 1,
                                value: 1.0,
                                ..Default::default()
                            };
                            2
                        ],
                        exemplars: vec![v2::Exemplar {
                            labels_refs: vec![],
                            value: 0.25,
                            timestamp: 1,
                        }],
                        ..Default::default()
                    },
                    v2::TimeSeries {
                        labels_refs: vec![1, 3],
                        samples: vec![
                            v2::Sample {
                                timestamp: 1,
                                value: 1.0,
                                ..Default::default()
                            };
                            2
                        ],
                        ..Default::default()
                    },
                ],
            };
            let handler = Arc::new(Handler {
                source_result: if successful_writes {
                    WriteResult::Success
                } else {
                    WriteResult::CompletionFailure
                },
                ..Default::default()
            });
            let response = remote_write_v2(
                PromStoreState {
                    prom_store_handler: handler.clone(),
                    pipeline_handler: None,
                    prom_store_with_metric_engine: true,
                    store_exemplars: true,
                    prom_validation_mode: PromValidationMode::Strict,
                    pending_rows_batcher: Some(batcher),
                    memory_limiter: limiter.clone(),
                },
                RemoteWriteQuery {
                    db: Some(db.into()),
                    ..Default::default()
                },
                QueryContext::with("greptime", "public"),
                PipelineInfo {
                    pipeline_name: None,
                    pipeline_version: None,
                    pipeline_params: Default::default(),
                },
                false,
                crate::prom_store::snappy_compress(&request.encode_to_vec())
                    .unwrap()
                    .into(),
                0,
            );
            tokio::pin!(response);
            let mut early_response = None;
            let command = tokio::select! {
                biased;
                result = &mut response => {
                    early_response = Some(result.unwrap());
                    receiver.try_recv().unwrap()
                }
                command = receiver.recv() => command.unwrap(),
            };
            assert_eq!(early_response.is_some(), !sync && successful_writes);
            assert_eq!(
                handler
                    .events
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|event| event == "exemplar"),
                successful_writes
            );
            assert!(limiter.used_bytes() > 0);
            let WorkerCommand::Submit {
                ctx,
                response_tx,
                _completion,
                ..
            } = command;
            let affected_rows = if successful_writes { 2 } else { 1 };
            ctx.write_progress().unwrap().add_written(affected_rows);
            let progress = WriteProgress {
                affected_rows,
                error: (!successful_writes).then(|| {
                    Arc::new(BoxedError::new(
                        error::InternalSnafu {
                            err_msg: "partial queued write",
                        }
                        .build(),
                    ))
                }),
            };
            assert_eq!(
                response_tx.send(progress).is_ok(),
                sync || !successful_writes
            );
            drop(_completion);
            let response = match early_response {
                Some(response) => response,
                None => response.await.unwrap(),
            };
            if successful_writes {
                assert_eq!(response.status(), if sync { 204 } else { 202 });
            } else {
                assert!(response.status().is_server_error());
            }
            let samples = if successful_writes { "4" } else { "2" };
            for (kind, count) in [
                ("samples", samples),
                ("histograms", "0"),
                ("exemplars", if successful_writes { "1" } else { "0" }),
            ] {
                assert_eq!(
                    response.headers()[format!("x-prometheus-remote-write-{kind}-written")],
                    count
                );
            }
            for ((counter, before), count) in counters.into_iter().zip(before).zip([
                if successful_writes { 4 } else { 2 },
                u64::from(successful_writes),
            ]) {
                assert_eq!(counter.get() - before, count);
            }
            drop(ctx);
            assert_eq!(limiter.used_bytes(), 0);
        }
    }

    #[tokio::test]
    async fn exemplar_preflights_all_databases_and_retains_delayed_partial_progress() {
        for denied in [false, true] {
            let handler = Arc::new(Handler {
                deny_schema: denied,
                source_result: WriteResult::CompletionFailure,
                ..Default::default()
            });
            let mut exemplars = exemplar_requests(None);
            if denied {
                exemplars.extend(exemplar_requests(Some("other".into())));
            }
            let ctx = QueryContext::arc();
            let samples = vec![(ctx.clone(), metric_request(&["metric"], 2))];
            let outcome = write(handler.clone(), None, true, samples, vec![], exemplars, ctx).await;
            assert!(outcome.error.is_some());
            let events = handler.events.lock().unwrap();
            if denied {
                assert_eq!(outcome.written, [0, 0, 0]);
                assert!(!events.iter().any(|e| e == "metric" || e == "exemplar"));
            } else {
                assert_eq!(outcome.written, [1, 0, 0]);
                assert_eq!(outcome.cost, 2);
                assert_eq!(*events, ["pre:public", "pre:public", "metric"]);
            }
        }
    }
}
