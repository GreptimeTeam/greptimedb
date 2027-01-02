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
use datatypes::schema::SchemaRef;
use futures::Stream;
use futures::future::BoxFuture;
use session::context::QueryContextRef;
use session::hints::{PROFILE_QUERY_ID, PROFILE_STATEMENT_NUMBER};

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

pub fn init() {
    common_pprof::init_query_attribution(|| {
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
        init();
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
