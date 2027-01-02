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

//! Process-local statement and region execution tokens. Never hold its TLS scope across await.

use std::any::Any;
use std::future::poll_fn;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use common_pprof::token::Registration;
use common_query::{Output, OutputData};
use common_recordbatch::adapter::RecordBatchMetrics;
use common_recordbatch::{OrderOption, RecordBatch, RecordBatchStream, SendableRecordBatchStream};
use common_telemetry::warn;
use datafusion::common::runtime::{JoinSetTracer, set_join_set_tracer};
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanVisitor, visit_execution_plan};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_physical_expr::PhysicalExpr;
use datatypes::schema::SchemaRef;
use futures::Stream;
use futures::future::BoxFuture;
use session::context::QueryContextRef;
use session::hints::{PROFILE_QUERY_ID, PROFILE_STATEMENT_NUMBER};

/// Format only capture snapshots. Never hand a modified expression to execution.
pub(crate) fn display_plan(plan: &dyn ExecutionPlan) -> String {
    if common_pprof::unredacted_plan_enabled() {
        return datafusion::physical_plan::displayable(plan)
            .indent(false)
            .to_string();
    }
    let mut visitor = RedactedPlan::default();
    if visit_execution_plan(plan, &mut visitor).is_err() {
        // A custom expression may reject the replacement children. Never fall
        // back to the unredacted formatter on error.
        return plan.name().to_string();
    }
    visitor.text
}

// DisplayAs may print aliases derived from literals or private scanner state
// that apply_expressions cannot rewrite. Render the execution tree from its
// expression roots instead, including the logical predicates pushed into Mito.
#[derive(Default)]
struct RedactedPlan {
    text: String,
    depth: usize,
}

impl ExecutionPlanVisitor for RedactedPlan {
    type Error = datafusion_common::DataFusionError;

    fn pre_visit(&mut self, plan: &dyn ExecutionPlan) -> Result<bool, Self::Error> {
        use datafusion::physical_plan::aggregates::AggregateExec;
        use table::table::scan::RegionScanExec;

        let mut details = Vec::new();
        if let Some(scan) = plan.downcast_ref::<RegionScanExec>() {
            details.push(format!(
                "projection=[{}]",
                plan.schema()
                    .fields()
                    .iter()
                    .map(|f| f.name().as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
            for filter in &scan.request().filters {
                details.push(redact_filter(filter.clone())?);
            }
        } else if let Some(scan) = plan.downcast_ref::<crate::dist_plan::MergeScanExec>() {
            details.push(format!(
                "table={}, regions={}",
                scan.table(),
                scan.region_count()
            ));
        } else if let Some(agg) = plan.downcast_ref::<AggregateExec>() {
            details.push(format!("mode={:?}", agg.mode()));
            for (expr, _) in agg.group_expr().expr() {
                details.push(format!("group={}", redact_expr(expr)?));
            }
            for expr in agg.aggr_expr() {
                let args = expr
                    .expressions()
                    .iter()
                    .map(redact_expr)
                    .collect::<datafusion_common::Result<Vec<_>>>()?;
                let distinct = if expr.is_distinct() { "DISTINCT " } else { "" };
                details.push(format!(
                    "{}({distinct}{})",
                    expr.fun().name(),
                    args.join(", ")
                ));
                for sort in expr.order_bys() {
                    details.push(format!("order_by={}", redact_expr(&sort.expr)?));
                }
            }
            for expr in agg.filter_expr().iter().flatten() {
                details.push(format!("filter={}", redact_expr(expr)?));
            }
        } else {
            plan.apply_expressions(&mut |expr| {
                details.push(redact_expr(expr)?);
                Ok(TreeNodeRecursion::Continue)
            })?;
        }
        self.text.push_str(&"  ".repeat(self.depth));
        self.text.push_str(plan.name());
        if !details.is_empty() {
            self.text.push_str(": ");
            self.text.push_str(&details.join(", "));
        }
        self.text.push('\n');
        self.depth += 1;
        Ok(true)
    }

    fn post_visit(&mut self, _: &dyn ExecutionPlan) -> Result<bool, Self::Error> {
        self.depth -= 1;
        Ok(true)
    }
}

fn redact_filter(filter: datafusion_expr::Expr) -> datafusion_common::Result<String> {
    use datafusion_expr::{Expr, placeholder};
    let masked = filter.transform_down(|expr| match expr {
        Expr::Literal(..) => Ok(Transformed::yes(placeholder("?"))),
        Expr::Like(mut like) if like.escape_char.is_some() => {
            like.escape_char = Some('?');
            Ok(Transformed::yes(Expr::Like(like)))
        }
        Expr::SimilarTo(mut like) if like.escape_char.is_some() => {
            like.escape_char = Some('?');
            Ok(Transformed::yes(Expr::SimilarTo(like)))
        }
        _ => Ok(Transformed::no(expr)),
    })?;
    Ok(masked.data.to_string())
}

fn redact_expr(expr: &Arc<dyn PhysicalExpr>) -> datafusion_common::Result<String> {
    use datafusion_physical_expr::expressions::{Column, DynamicFilterPhysicalExpr, Literal, lit};

    let masked = expr.clone().transform_down(|node| {
        if node.is::<crate::optimizer::constant_term::PreCompiledMatchesTermExpr>() {
            // The compiled term and its probes are not expression children.
            let text = redact_expr(node.children()[0])?;
            return Ok(Transformed::yes(lit(format!(
                "MatchesConstTerm({text}, ?)"
            ))));
        }
        if node.is::<datafusion_physical_expr::scalar_subquery::ScalarSubqueryExpr>() {
            return Ok(Transformed::yes(lit("scalar_subquery(?)")));
        }
        if node.is::<Literal>() || node.is::<DynamicFilterPhysicalExpr>() {
            return Ok(Transformed::yes(lit("?")));
        }
        // Derived column names can contain an entire expression, including
        // its original literals, even after constant folding.
        if let Some(col) = node.downcast_ref::<Column>()
            && col.name().contains(['(', '[', '\'', '"'])
        {
            return Ok(Transformed::yes(
                Arc::new(Column::new("?", col.index())) as Arc<dyn PhysicalExpr>
            ));
        }
        Ok(Transformed::no(node))
    })?;
    Ok(masked.data.to_string())
}

// DataFusion may poll a partition on a different worker after the parent
// returned Pending. Capture at spawn; never leave the token on that worker.
struct PartitionTracer;

type TaskOutput = Box<dyn Any + Send>;
type BlockingTask = Box<dyn FnOnce() -> TaskOutput + Send>;

impl JoinSetTracer for PartitionTracer {
    fn trace_future(
        &self,
        mut task: BoxFuture<'static, TaskOutput>,
    ) -> BoxFuture<'static, TaskOutput> {
        let Some(registration) = Registration::inherit() else {
            return task;
        };
        Box::pin(poll_fn(move |cx| {
            registration.token().enter(|| task.as_mut().poll(cx))
        }))
    }

    fn trace_block(&self, task: BlockingTask) -> BlockingTask {
        let Some(registration) = Registration::inherit() else {
            return task;
        };
        Box::new(move || registration.token().enter(task))
    }
}

pub fn init(unredacted: bool) {
    common_pprof::init_query_attribution(unredacted, || {
        if let Err(err) = set_join_set_tracer(&PartitionTracer) {
            warn!("Query token disabled: {err}");
            return false;
        }
        true
    });
}

/// Register each region read independently, even when running inside the frontend.
/// Local and remote entry points call this once per request, before Substrait
/// decoding or plan rewriting, and both spawn_query calls inherit the scope.
pub async fn profile_region<T, F: Future<Output = T>>(
    ctx: QueryContextRef,
    execute: impl FnOnce(QueryContextRef) -> F,
) -> T {
    if !common_pprof::query_attribution_enabled() {
        return execute(ctx).await;
    }
    let Some((id, number)) = region_identity(&ctx) else {
        return execute(ctx).await;
    };
    let registration = Registration::new(id.into(), number);
    let mut future = std::pin::pin!(execute(ctx));
    poll_fn(|cx| registration.token().enter(|| future.as_mut().poll(cx))).await
}

/// Only a context explicitly marked by [`profile`] is attributed. A generated
/// `remote_query_id` alone is present on every protocol's context.
fn region_identity(
    ctx: &session::context::QueryContext,
) -> Option<(session::query_id::QueryId, usize)> {
    let number = ctx.extension(PROFILE_STATEMENT_NUMBER)?.parse().ok()?;
    let id = ctx
        .extension(PROFILE_QUERY_ID)
        .and_then(|id| id.parse().ok())
        .or_else(|| ctx.remote_query_id_value())?;
    Some((id, number))
}

pub async fn profile<E, F: Future<Output = Result<Output, E>>>(
    mut ctx: QueryContextRef,
    statement_number: usize,
    execute: impl FnOnce(QueryContextRef) -> F,
) -> Result<Output, E> {
    if !common_pprof::query_attribution_enabled() {
        return execute(ctx).await;
    }
    let Some(query_id) = ctx.remote_query_id_value() else {
        return execute(ctx).await;
    };
    let registration = Registration::new(query_id.into(), statement_number);
    Arc::make_mut(&mut ctx).set_extension(PROFILE_STATEMENT_NUMBER, statement_number.to_string());
    run(registration, execute(ctx)).await
}

async fn run<E>(
    registration: Registration,
    future: impl Future<Output = Result<Output, E>>,
) -> Result<Output, E> {
    let scope = registration.token();
    let mut future = std::pin::pin!(future);
    let mut output = poll_fn(|cx| scope.enter(|| future.as_mut().poll(cx))).await?;
    if let OutputData::Stream(inner) = output.data {
        output.data = OutputData::Stream(Box::pin(ProfiledStream {
            inner,
            registration,
        }));
    }
    Ok(output)
}

struct ProfiledStream {
    inner: SendableRecordBatchStream,
    registration: Registration,
}

impl Stream for ProfiledStream {
    type Item = common_recordbatch::error::Result<RecordBatch>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.as_mut().get_mut();
        this.registration
            .token()
            .enter(|| this.inner.as_mut().poll_next(cx))
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

impl RecordBatchStream for ProfiledStream {
    fn name(&self) -> &str {
        self.inner.name()
    }
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }
    fn output_ordering(&self) -> Option<&[OrderOption]> {
        self.inner.output_ordering()
    }
    fn metrics(&self) -> Option<RecordBatchMetrics> {
        self.inner.metrics()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use common_pprof::token::Token;
    use common_recordbatch::RecordBatchStreamWrapper;
    use datatypes::schema::Schema;
    use std::task::Waker;

    #[test]
    fn redacts_expression_and_derived_alias_without_changing_plan() {
        use datafusion::arrow::datatypes::Schema as ArrowSchema;
        use datafusion::physical_plan::empty::EmptyExec;
        use datafusion::physical_plan::projection::ProjectionExec;
        use datafusion_physical_expr::expressions::lit;

        let input = Arc::new(EmptyExec::new(Arc::new(ArrowSchema::empty())));
        let plan = ProjectionExec::try_new(
            [
                (lit("secret"), "Utf8(\"secret\")".to_string()),
                (lit(12345i64), "n".to_string()),
            ],
            input,
        )
        .unwrap();
        let text = display_plan(&plan);
        assert_eq!(text, "ProjectionExec: ?, ?\n  EmptyExec\n");
        let original = datafusion::physical_plan::displayable(&plan)
            .indent(false)
            .to_string();
        assert!(original.contains("secret") && original.contains("12345"));
    }

    #[test]
    fn redacts_derived_column_references() {
        use datafusion_physical_expr::expressions::Column;
        for name in ["payload[secret]", "sum(Int64(12345))"] {
            let expr: Arc<dyn PhysicalExpr> = Arc::new(Column::new(name, 0));
            assert_eq!(redact_expr(&expr).unwrap(), "?@0");
        }
    }

    #[test]
    fn redacts_materialized_scalar_subquery() {
        use datafusion::arrow::datatypes::DataType;
        use datafusion_common::ScalarValue;
        use datafusion_expr::physical_planning_context::{ScalarSubqueryResults, SubqueryIndex};
        use datafusion_physical_expr::scalar_subquery::ScalarSubqueryExpr;

        let results = ScalarSubqueryResults::new(1);
        let index = SubqueryIndex::new(0);
        results.set(index, ScalarValue::Int32(Some(12345))).unwrap();
        let expr: Arc<dyn PhysicalExpr> = Arc::new(ScalarSubqueryExpr::new(
            DataType::Int32,
            false,
            index,
            results,
        ));
        assert_eq!(redact_expr(&expr).unwrap(), "scalar_subquery(?)");
        assert_eq!(expr.to_string(), "scalar_subquery(12345)");
    }

    #[test]
    fn redacts_pushed_filters_but_keeps_column_names() {
        use datafusion_expr::{col, lit};
        let filter = col("host").eq(lit("secret")).and(col("cpu").gt(lit(12345)));
        assert_eq!(redact_filter(filter).unwrap(), "host = ? AND cpu > ?");
    }

    // The runtime flag and the DataFusion hook are both process-global. Run
    // the enabled path in a fresh test process without mutating other tests.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn statement_propagates_through_datafusion() {
        const CHILD: &str = "GREPTIME_QUERY_TOKEN_TEST_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let test = std::thread::current().name().unwrap().to_owned();
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", &test, "--nocapture"])
                .env(CHILD, "1")
                .output()
                .unwrap();
            assert!(output.status.success(), "{output:?}");
            assert!(
                String::from_utf8_lossy(&output.stdout).contains("1 passed"),
                "{output:?}"
            );
            return;
        }
        init(false);
        assert!(!common_pprof::unredacted_plan_enabled());
        let request = session::context::QueryContext::arc();
        let query_id = request.remote_query_id_value().unwrap();
        let mut tokens = Vec::new();
        for _ in 0..2 {
            let captured = &mut tokens;
            profile(request.clone(), 1, |ctx| async move {
                assert_eq!(ctx.remote_query_id_value(), Some(query_id));
                let id = Token::current();
                assert_ne!(id, Token(0));
                captured.push(id);
                let mut window = (*ctx).clone();
                if captured.len() == 2 {
                    window.set_extension(PROFILE_QUERY_ID, query_id.to_string());
                    window.set_extension(
                        session::hints::REMOTE_QUERY_ID_EXTENSION_KEY,
                        session::context::generate_remote_query_id(),
                    );
                }
                let wire = api::v1::QueryContext::from(window);
                let remote = session::context::QueryContext::try_from(wire).unwrap();
                profile_region(Arc::new(remote), |region| async move {
                    assert_eq!(region_identity(&region), Some((query_id, 1)));
                    let child = Token::current();
                    assert_ne!(child, id);
                    assert_ne!(child, Token(0));
                    assert_eq!(
                        common_runtime::spawn_query(async { Token::current() })
                            .await
                            .unwrap(),
                        child
                    );
                })
                .await;
                assert_eq!(Token::current(), id);
                let mut tasks = datafusion::common::runtime::JoinSet::new();
                tasks.spawn(async {
                    tokio::task::yield_now().await;
                    Token::current()
                });
                tasks.spawn_blocking(Token::current);
                assert_eq!(
                    common_runtime::spawn_query(async { Token::current() })
                        .await
                        .unwrap(),
                    id
                );
                for _ in 0..2 {
                    assert_eq!(tasks.join_next().await.unwrap().unwrap(), id);
                }
                Ok::<_, ()>(Output::new_with_affected_rows(0))
            })
            .await
            .unwrap();
            assert_eq!(Token::current(), Token(0));
        }
        assert_ne!(tokens[0], tokens[1]);
        assert!(request.extension(PROFILE_QUERY_ID).is_none());
        assert!(request.extension(PROFILE_STATEMENT_NUMBER).is_none());

        // A generated remote ID is not sufficient for region attribution.
        let mysql = Arc::new(
            session::context::QueryContextBuilder::default()
                .channel(session::context::Channel::Mysql)
                .build(),
        );
        assert!(mysql.remote_query_id_value().is_some());
        profile_region(mysql, |_| async {
            assert_eq!(Token::current(), Token(0));
        })
        .await;
    }

    #[test]
    fn child_migrates_and_restores_worker() {
        let parent = Registration::new(Default::default(), 1);
        let expected = parent.token();
        let mut child = expected.enter(|| {
            let mut first = true;
            PartitionTracer.trace_future(Box::pin(poll_fn(move |_| {
                assert_eq!(Token::current(), expected);
                if std::mem::take(&mut first) {
                    Poll::Pending
                } else {
                    Poll::Ready(Box::new(42) as TaskOutput)
                }
            })))
        });
        Token(2).enter(|| {
            let mut cx = Context::from_waker(Waker::noop());
            assert!(child.as_mut().poll(&mut cx).is_pending());
            assert_eq!(Token::current(), Token(2));
        });
        assert_eq!(Token::current(), Token(0));
        std::thread::spawn(move || {
            let mut cx = Context::from_waker(Waker::noop());
            let Poll::Ready(value) = child.as_mut().poll(&mut cx) else {
                unreachable!()
            };
            assert_eq!(*value.downcast::<i32>().unwrap(), 42);
            assert_eq!(Token::current(), Token(0));
        })
        .join()
        .unwrap();
    }

    #[test]
    fn blocking_unwind_restores_parent() {
        let parent = Registration::new(Default::default(), 1);
        let expected = parent.token();
        let task = expected.enter(|| {
            PartitionTracer.trace_block(Box::new(move || {
                assert_eq!(Token::current(), expected);
                panic!("test unwind")
            }))
        });
        Token(4).enter(|| {
            let err = std::panic::catch_unwind(std::panic::AssertUnwindSafe(task)).unwrap_err();
            assert_eq!(err.downcast_ref::<&str>(), Some(&"test unwind"));
            assert_eq!(Token::current(), Token(4));
        });
    }

    #[tokio::test]
    async fn result_stream_keeps_token_until_early_close() {
        let registration = Registration::new(Default::default(), 1);
        let expected = registration.token();
        let output = run(registration, async {
            assert_eq!(Token::current(), expected);
            tokio::task::yield_now().await;
            assert_eq!(Token::current(), expected);
            let stream = futures::stream::poll_fn(move |_| {
                assert_eq!(Token::current(), expected);
                Poll::Pending
            });
            Ok::<_, ()>(Output::new_with_stream(Box::pin(
                RecordBatchStreamWrapper::new(std::sync::Arc::new(Schema::new(vec![])), stream),
            )))
        })
        .await
        .unwrap();
        assert_eq!(Token::current(), Token(0));
        let OutputData::Stream(mut stream) = output.data else {
            unreachable!()
        };
        assert!(
            stream
                .as_mut()
                .poll_next(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        drop(stream);
        assert_eq!(Token::current(), Token(0));
    }
}
