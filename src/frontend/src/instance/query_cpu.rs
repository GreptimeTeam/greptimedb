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

//! A process-local HTTP statement token. Never hold its TLS scope across await.

use std::any::Any;
use std::future::poll_fn;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};

use common_pprof::token::Token;
use common_query::{Output, OutputData};
use common_recordbatch::adapter::RecordBatchMetrics;
use common_recordbatch::{OrderOption, RecordBatch, RecordBatchStream, SendableRecordBatchStream};
use common_telemetry::tracing_context::TracingContext;
use common_telemetry::{info, warn};
use datafusion::common::runtime::{JoinSetTracer, set_join_set_tracer};
use datatypes::schema::SchemaRef;
use futures::Stream;
use futures::future::BoxFuture;

use crate::error::Result;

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
        let scope = Token::current();
        if scope.0 == 0 {
            return task;
        }
        Box::pin(poll_fn(move |cx| scope.enter(|| task.as_mut().poll(cx))))
    }

    fn trace_block(&self, task: BlockingTask) -> BlockingTask {
        let scope = Token::current();
        if scope.0 == 0 {
            return task;
        }
        Box::new(move || scope.enter(task))
    }
}

pub(super) fn init() {
    common_pprof::init_query_attribution(|| {
        if std::env::var("GREPTIME_EXPERIMENTAL_QUERY_TOKEN").as_deref() != Ok("1") {
            return false;
        }
        if let Err(err) = set_join_set_tracer(&PartitionTracer) {
            warn!("Query token disabled: {err}");
            return false;
        }
        true
    });
}

pub(super) async fn profile(
    request_id: Option<&str>,
    statement_number: usize,
    future: impl Future<Output = Result<Output>>,
) -> Result<Output> {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    if !common_pprof::query_attribution_enabled() {
        return future.await;
    }
    let id = NEXT.fetch_add(1, Ordering::Relaxed);
    if id == 0 {
        return future.await;
    }
    let traceparent = TracingContext::from_current_span()
        .to_w3c()
        .remove("traceparent");
    info!(execution_ref = id, request_id, statement_number, traceparent = ?traceparent, "HTTP SQL execution");
    run(Token(id), future).await
}

async fn run(scope: Token, future: impl Future<Output = Result<Output>>) -> Result<Output> {
    let mut future = std::pin::pin!(future);
    let mut output = poll_fn(|cx| scope.enter(|| future.as_mut().poll(cx))).await?;
    if let OutputData::Stream(inner) = output.data {
        output.data = OutputData::Stream(Box::pin(ProfiledStream { inner, scope }));
    }
    Ok(output)
}

struct ProfiledStream {
    inner: SendableRecordBatchStream,
    scope: Token,
}

impl Stream for ProfiledStream {
    type Item = common_recordbatch::error::Result<RecordBatch>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.as_mut().get_mut();
        this.scope.enter(|| this.inner.as_mut().poll_next(cx))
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
    use common_recordbatch::RecordBatchStreamWrapper;
    use datatypes::schema::Schema;
    use std::task::Waker;

    // The runtime flag and the DataFusion hook are both process-global. Run
    // the enabled path in a fresh test process without mutating other tests.
    #[tokio::test]
    async fn statement_propagates_through_datafusion() {
        const CHILD: &str = "GREPTIME_QUERY_TOKEN_TEST_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let test = std::thread::current().name().unwrap().to_owned();
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", &test, "--nocapture"])
                .env(CHILD, "1")
                .env("GREPTIME_EXPERIMENTAL_QUERY_TOKEN", "1")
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
        let mut tokens = Vec::new();
        for _ in 0..2 {
            profile(None, 1, async {
                let id = Token::current();
                assert_ne!(id, Token(0));
                tokens.push(id);
                let mut tasks = datafusion::common::runtime::JoinSet::new();
                tasks.spawn(async {
                    tokio::task::yield_now().await;
                    Token::current()
                });
                tasks.spawn_blocking(Token::current);
                for _ in 0..2 {
                    assert_eq!(tasks.join_next().await.unwrap().unwrap(), id);
                }
                Ok(Output::new_with_affected_rows(0))
            })
            .await
            .unwrap();
            assert_eq!(Token::current(), Token(0));
        }
        assert_ne!(tokens[0], tokens[1]);
    }

    #[test]
    fn child_migrates_and_restores_worker() {
        let mut child = Token(1).enter(|| {
            let mut first = true;
            PartitionTracer.trace_future(Box::pin(poll_fn(move |_| {
                assert_eq!(Token::current(), Token(1));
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
        let task = Token(3).enter(|| {
            PartitionTracer.trace_block(Box::new(|| {
                assert_eq!(Token::current(), Token(3));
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
        let output = run(Token(5), async {
            assert_eq!(Token::current(), Token(5));
            tokio::task::yield_now().await;
            assert_eq!(Token::current(), Token(5));
            let stream = futures::stream::poll_fn(|_| {
                assert_eq!(Token::current(), Token(5));
                Poll::Pending
            });
            Ok(Output::new_with_stream(Box::pin(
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
