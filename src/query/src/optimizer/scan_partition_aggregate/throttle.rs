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

//! Runs an execution plan's partitions through one stream with bounded concurrency.

use std::fmt;
use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::common::spawn_buffered;
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricBuilder, MetricsSet};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning,
    PlanProperties, SendableRecordBatchStream,
};
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{Result as DfResult, internal_err};
use futures::stream::{self, StreamExt, TryStreamExt};

pub(crate) struct ThrottleExec {
    input: Arc<dyn ExecutionPlan>,
    limit: usize,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl ThrottleExec {
    pub(crate) fn new(input: Arc<dyn ExecutionPlan>, limit: usize) -> Self {
        let limit = limit.max(1);
        let input_properties = input.properties();
        let properties = Arc::new(
            PlanProperties::new(
                EquivalenceProperties::new(input.schema()),
                Partitioning::UnknownPartitioning(1),
                input.pipeline_behavior(),
                input.boundedness(),
            )
            .with_scheduling_type(input_properties.scheduling_type)
            .with_evaluation_type(input_properties.evaluation_type),
        );
        Self {
            input,
            limit,
            properties,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }

    pub(crate) fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }
}

impl fmt::Debug for ThrottleExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ThrottleExec")
            .field("limit", &self.limit)
            .finish()
    }
}

impl DisplayAs for ThrottleExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "ThrottleExec: limit={}", self.limit)
    }
}

impl ExecutionPlan for ThrottleExec {
    fn name(&self) -> &str {
        "ThrottleExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn schema(&self) -> SchemaRef {
        self.input().schema()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![self.input()]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DfResult<TreeNodeRecursion>,
    ) -> DfResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return internal_err!("ThrottleExec expects one child, got {}", children.len());
        }
        Ok(Arc::new(ThrottleExec::new(
            Arc::clone(&children[0]),
            self.limit,
        )))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        if partition != 0 {
            return internal_err!("ThrottleExec only has one output partition");
        }
        let input = Arc::clone(self.input());
        let partition_count = input.output_partitioning().partition_count();
        let limit = self.limit;
        let schema = input.schema();
        let opened = MetricBuilder::new(&self.metrics).global_counter("partitions_opened");
        let mut batches = stream::iter(0..partition_count)
            .map(move |partition| {
                let input = Arc::clone(&input);
                let context = Arc::clone(&context);
                let opened = opened.clone();
                stream::once(async move {
                    let stream = input.execute(partition, context)?;
                    opened.add(1);
                    // Polling all aggregates in the consumer task interleaves I/O but
                    // serializes CPU work. Reserve at most one batch per worker.
                    let stream = if limit > 1 {
                        spawn_buffered(stream, 1)
                    } else {
                        stream
                    };
                    Ok::<_, datafusion_common::DataFusionError>(stream)
                })
                .try_flatten()
                .boxed()
            })
            .flatten_unordered(limit);
        let stream = async_stream::try_stream! {
            while let Some(batch) = batches.next().await {
                yield batch?;
            }
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::Poll;
    use std::time::Duration;

    use arrow::datatypes::Schema;
    use arrow::record_batch::RecordBatch;
    use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
    use futures::future::poll_fn;
    use tokio::sync::Notify;

    use super::*;

    #[derive(Debug)]
    struct Gate {
        schema: SchemaRef,
        opened: AtomicUsize,
        active: Arc<AtomicUsize>,
        peak: AtomicUsize,
        ready: Arc<Notify>,
    }

    struct Lease(Arc<AtomicUsize>);

    impl Drop for Lease {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }

    impl PartitionStream for Gate {
        fn schema(&self) -> &SchemaRef {
            &self.schema
        }

        fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
            self.opened.fetch_add(1, Ordering::SeqCst);
            let n = self.active.fetch_add(1, Ordering::SeqCst) + 1;
            self.peak.fetch_max(n, Ordering::SeqCst);
            let lease = Lease(self.active.clone());
            let ready = self.ready.clone();
            let schema = self.schema.clone();
            let batches = async_stream::stream! {
                let _lease = lease;
                ready.notified().await;
                yield Ok(RecordBatch::new_empty(schema));
            };
            Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), batches))
        }
    }

    #[tokio::test]
    async fn bounds_live_partitions_at_handoff_and_cancellation() {
        check_partition_lifetimes().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn bounds_worker_partitions_at_handoff_and_cancellation() {
        check_partition_lifetimes().await;
    }

    async fn check_partition_lifetimes() {
        for limit in [1, 2] {
            let gate = Arc::new(Gate {
                schema: Arc::new(Schema::empty()),
                opened: AtomicUsize::new(0),
                active: Arc::default(),
                peak: AtomicUsize::new(0),
                ready: Arc::default(),
            });
            let partitions = vec![gate.clone() as Arc<dyn PartitionStream>; 16];
            let source =
                StreamingTableExec::try_new(gate.schema.clone(), partitions, None, [], false, None)
                    .unwrap();
            let plan = ThrottleExec::new(Arc::new(source), limit);
            let mut stream = plan.execute(0, Arc::new(TaskContext::default())).unwrap();
            assert_eq!(gate.opened.load(Ordering::SeqCst), 0);
            for completed in 0..8 {
                // Observing EOF and filling the freed slot can take separate polls.
                tokio::time::timeout(
                    Duration::from_secs(5),
                    poll_fn(|cx| {
                        assert!(stream.poll_next_unpin(cx).is_pending());
                        if gate.opened.load(Ordering::SeqCst) >= completed + limit {
                            Poll::Ready(())
                        } else {
                            Poll::Pending
                        }
                    }),
                )
                .await
                .expect("partition slot was not refilled");
                assert_eq!(gate.opened.load(Ordering::SeqCst), completed + limit);
                assert_eq!(gate.active.load(Ordering::SeqCst), limit);
                gate.ready.notify_one();
                tokio::time::timeout(Duration::from_secs(5), stream.next())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
            }
            assert_eq!(gate.peak.load(Ordering::SeqCst), limit);
            drop(stream);
            // Dropping the receiver aborts worker tasks asynchronously.
            tokio::time::timeout(Duration::from_secs(5), async {
                while gate.active.load(Ordering::SeqCst) != 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("cancelled partition still live");
            assert_eq!(gate.opened.load(Ordering::SeqCst), 7 + limit);
        }
    }
}
