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
        let mut batches = stream::iter(0..partition_count)
            .map(move |partition| {
                let input = Arc::clone(&input);
                let context = Arc::clone(&context);
                stream::once(async move { input.execute(partition, context) })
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
