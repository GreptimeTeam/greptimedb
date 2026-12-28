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

//! Merges the partitions of a bulk scan, and tracks which metric tables it has passed.
//!
//! Each partition reports a table id that none of its later rows is below. The smallest
//! one over all partitions, the table watermark, tells a consumer of the merged stream
//! that it has all rows of the tables below.

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::task::{Context, Poll};

use common_recordbatch::adapter::RecordBatchMetrics;
use common_recordbatch::{OrderOption, RecordBatch, RecordBatchStream, SendableRecordBatchStream};
use datafusion::execution::TaskContext;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion_common::{DataFusionError, Result as DfResult};
use datatypes::schema::SchemaRef;
use futures::{Stream, StreamExt};
use store_api::region_engine::TableScanProgress;
use table::table::scan::RegionScanExec;
use tokio::sync::mpsc;
use tokio::task::JoinSet;

use crate::dist_plan::MergeScanExec;

/// Lower bounds of the tables that the regions of a merge scan still return.
#[derive(Debug)]
pub(crate) struct RegionTableProgress {
    bounds: Vec<AtomicU32>,
    partitions: usize,
}

impl RegionTableProgress {
    pub(crate) fn new(regions: usize, partitions: usize) -> Self {
        Self {
            bounds: (0..regions).map(|_| AtomicU32::new(0)).collect(),
            partitions,
        }
    }

    pub(crate) fn advance(&self, region: usize, table: u32) {
        self.bounds[region].store(table, Ordering::Release);
    }

    /// A partition reads every `partitions`-th region, one after the other.
    fn lower_bound(&self, partition: usize) -> u32 {
        let regions = self.bounds.iter().skip(partition).step_by(self.partitions);
        regions
            .map(|bound| bound.load(Ordering::Acquire))
            .min()
            .unwrap_or(u32::MAX)
    }
}

/// Where the partitions of a plan report their progress.
#[derive(Clone)]
pub(crate) enum TableProgress {
    Scan(Arc<TableScanProgress>),
    Regions(Arc<RegionTableProgress>),
}

impl TableProgress {
    /// Returns the progress of `plan` if its partitions return the rows of one scan, and
    /// no operator holds back rows that the scan has passed.
    pub(crate) fn of(plan: &Arc<dyn ExecutionPlan>) -> Option<Self> {
        if let Some(scan) = plan.downcast_ref::<RegionScanExec>() {
            return scan.table_progress().map(Self::Scan);
        }
        if let Some(scan) = plan.downcast_ref::<MergeScanExec>() {
            return scan.table_progress().map(Self::Regions);
        }
        if !plan.is::<ProjectionExec>() && !plan.is::<CooperativeExec>() {
            return None;
        }
        let [input] = plan.children()[..] else {
            return None;
        };
        Self::of(input)
    }

    fn lower_bound(&self, partition: usize) -> u32 {
        match self {
            Self::Scan(progress) => progress.lower_bound(partition),
            Self::Regions(progress) => progress.lower_bound(partition),
        }
    }
}

/// Merges all partitions of `plan` like `CoalescePartitionsExec`, and returns the table
/// watermark after each batch that the stream returns.
pub(crate) fn merge_partitions(
    plan: &Arc<dyn ExecutionPlan>,
    context: Arc<TaskContext>,
    progress: TableProgress,
) -> DfResult<(
    datafusion::physical_plan::SendableRecordBatchStream,
    Arc<AtomicU32>,
)> {
    let partitions = plan.properties().output_partitioning().partition_count();
    let (sender, mut receiver) = mpsc::channel(partitions.max(2));
    let mut tasks = JoinSet::new();
    for partition in 0..partitions {
        let mut stream = plan.execute(partition, context.clone())?;
        let (sender, progress) = (sender.clone(), progress.clone());
        tasks.spawn(async move {
            while let Some(batch) = stream.next().await {
                // The partition has no later rows below this bound, since it is polled
                // again only after the batch is sent.
                let bound = progress.lower_bound(partition);
                let failed = batch.is_err();
                if sender
                    .send((partition, Some((batch, bound))))
                    .await
                    .is_err()
                    || failed
                {
                    return;
                }
            }
            let _ = sender.send((partition, None)).await;
        });
    }
    drop(sender);

    let watermark = Arc::new(AtomicU32::new(0));
    let published = watermark.clone();
    let merged = async_stream::stream! {
        let mut bounds = vec![0; partitions];
        let mut running = partitions;
        while let Some((partition, output)) = receiver.recv().await {
            let batch = match output {
                Some((batch, bound)) => {
                    bounds[partition] = bound;
                    Some(batch)
                }
                None => {
                    bounds[partition] = u32::MAX;
                    running -= 1;
                    None
                }
            };
            let bound = bounds.iter().copied().min().unwrap_or(u32::MAX);
            published.store(bound, Ordering::Release);
            if let Some(batch) = batch {
                let failed = batch.is_err();
                yield batch;
                if failed {
                    return;
                }
            }
        }
        if running > 0 {
            while let Some(task) = tasks.join_next().await {
                if let Err(error) = task {
                    yield Err(DataFusionError::External(Box::new(error)));
                    return;
                }
            }
            yield Err(DataFusionError::Internal("a scan partition ended early".to_string()));
        }
    };
    let stream = RecordBatchStreamAdapter::new(plan.schema(), merged);
    Ok((Box::pin(stream), watermark))
}

/// Publishes the table watermark in the metrics of a stream until it ends.
pub(crate) struct TableWatermarkStream {
    stream: SendableRecordBatchStream,
    watermark: Arc<AtomicU32>,
    finished: bool,
}

impl TableWatermarkStream {
    pub(crate) fn new(stream: SendableRecordBatchStream, watermark: Arc<AtomicU32>) -> Self {
        Self {
            stream,
            watermark,
            finished: false,
        }
    }
}

impl RecordBatchStream for TableWatermarkStream {
    fn name(&self) -> &str {
        self.stream.name()
    }

    fn schema(&self) -> SchemaRef {
        self.stream.schema()
    }

    fn output_ordering(&self) -> Option<&[OrderOption]> {
        self.stream.output_ordering()
    }

    fn metrics(&self) -> Option<RecordBatchMetrics> {
        let metrics = self.stream.metrics();
        if self.finished {
            return metrics;
        }
        let mut metrics = metrics.unwrap_or_default();
        metrics.table_watermark = Some(self.watermark.load(Ordering::Acquire));
        Some(metrics)
    }
}

impl Stream for TableWatermarkStream {
    type Item = common_recordbatch::error::Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let poll = self.stream.as_mut().poll_next(cx);
        if matches!(poll, Poll::Ready(None)) {
            self.finished = true;
        }
        poll
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.stream.size_hint()
    }
}
