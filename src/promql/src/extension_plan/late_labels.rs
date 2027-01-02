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

//! Reads the labels of result series after evaluation.
//!
//! `m > 0` answers with all the labels of the series it keeps and computes with none. Its scan then
//! binds only the labels that the tree reads, and the node asks the region for the labels of the
//! series that are left. A query that keeps every series reads the index twice, so this is only
//! for trees that can drop series.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::error::{DataFusionError, Result as DataFusionResult};
use datafusion::physical_plan::ExecutionPlan;
use datatypes::series::SeriesLabels;
use futures::stream::BoxStream;
use futures::{Stream, StreamExt, TryStreamExt};
use store_api::region_engine::SeriesLabelReader;
use table::table::scan::SeriesScanExec;

use crate::evaluated::EvaluatedChunk;
use crate::extension_plan::FusedSeriesExec;
use crate::grid_series::{METADATA_LABELS, series_bytes};
use crate::map::drop_metric_name;
use crate::native::label_demand::{
    LabelDemand, ResultSeries, SERIES_ID_LABEL, result_series_source, source_label_demands,
};
use crate::native::plan::NativeTree;

/// The series whose labels one request reads.
const BATCH_SERIES: usize = 8192;
/// The evaluated bytes that wait for one request.
const BATCH_BYTES: usize = 4 << 20;

/// The source of `tree` whose labels can be read after evaluation, and the labels to read before.
///
/// `tags` are the labels of every source, and `metric` their metric name.
pub(super) fn late_label_source(
    tree: &NativeTree,
    tags: &[String],
    metric: Option<&Arc<str>>,
    sources: usize,
) -> Option<(usize, Vec<String>)> {
    let ResultSeries {
        source,
        drops_series,
        ..
    } = result_series_source(tree)?;
    // An operator that drops the metric name drops the metadata labels too, which would come back.
    let metadata = tags
        .iter()
        .any(|tag| METADATA_LABELS.contains(&tag.as_str()));
    if !drops_series || metadata {
        return None;
    }
    let mut demands = source_label_demands(
        tree,
        &LabelDemand::none(),
        &vec![tags.to_vec(); sources],
        &vec![metric.cloned(); sources],
    );
    let dropped = demands.remove(&source)?.dropped(tags)?;
    // To compare label sets, the scan has to read all the labels first anyway.
    if dropped.compared {
        return None;
    }
    let early = tags
        .iter()
        .filter(|tag| !dropped.labels.contains(*tag))
        .cloned()
        .collect();
    Some((source, early))
}

/// The scan below `input` that leaves its labels to the node above it.
pub(super) fn late_label_scan(input: &Arc<dyn ExecutionPlan>) -> Option<&SeriesScanExec> {
    if let Some(scan) = input.downcast_ref::<SeriesScanExec>() {
        return scan.late_labels().is_some().then_some(scan);
    }
    // A fused node below has read the labels of its own scans.
    if input.is::<FusedSeriesExec>() {
        return None;
    }
    input.children().into_iter().find_map(late_label_scan)
}

/// Replaces the labels of evaluated `chunks` with those that `reader` has for their series.
///
/// A series without a sample needs no labels, so its chunks are dropped. `drops_empty_labels` is
/// that of the tree that evaluated the chunks.
pub(super) fn with_late_labels(
    chunks: impl Stream<Item = DataFusionResult<EvaluatedChunk>> + Send + 'static,
    reader: Arc<dyn SeriesLabelReader>,
    drops_empty_labels: bool,
) -> BoxStream<'static, DataFusionResult<EvaluatedChunk>> {
    let batches = futures::stream::try_unfold(
        (chunks.boxed(), HashSet::new()),
        |(mut chunks, mut open): (BoxStream<'static, _>, HashSet<u64>)| async move {
            let mut batch: Vec<(u64, EvaluatedChunk)> = Vec::new();
            let mut ids = HashSet::new();
            let mut bytes = 0;
            while ids.len() < BATCH_SERIES && bytes < BATCH_BYTES {
                let Some(chunk) = chunks.try_next().await? else {
                    break;
                };
                let id = series_id(&chunk.series.metric)?;
                if chunk.series.time.is_empty() && !open.contains(&id) {
                    continue;
                }
                match chunk.is_last {
                    true => open.remove(&id),
                    false => open.insert(id),
                };
                bytes += series_bytes(&chunk.series);
                ids.insert(id);
                batch.push((id, chunk));
            }
            Ok::<_, DataFusionError>((!batch.is_empty()).then_some(((batch, ids), (chunks, open))))
        },
    );
    batches
        .and_then(move |(mut batch, ids)| {
            let reader = Arc::clone(&reader);
            async move {
                let mut ids = ids.into_iter().collect::<Vec<_>>();
                ids.sort_unstable();
                let labels = reader
                    .read_labels(&ids)
                    .await
                    .map_err(|error| DataFusionError::External(Box::new(error)))?;
                if labels.len() != ids.len() {
                    return Err(DataFusionError::Internal(format!(
                        "read the labels of {} of {} series",
                        labels.len(),
                        ids.len()
                    )));
                }
                let labels: HashMap<u64, SeriesLabels> = ids.into_iter().zip(labels).collect();
                for (id, chunk) in &mut batch {
                    let mut metric = labels[id].clone();
                    if drops_empty_labels {
                        metric = drop_metric_name(&metric)?;
                    } else if chunk.series.metric.name().is_none() {
                        metric.remove_all(&METADATA_LABELS);
                    }
                    chunk.series.metric = metric;
                }
                let chunks = batch.into_iter().map(|(_, chunk)| Ok(chunk));
                Ok(futures::stream::iter(chunks))
            }
        })
        .try_flatten()
        .boxed()
}

fn series_id(metric: &SeriesLabels) -> DataFusionResult<u64> {
    metric
        .get(SERIES_ID_LABEL)
        .and_then(|id| id.parse().ok())
        .ok_or_else(|| {
            DataFusionError::Internal("a series without labels has no series ID".to_string())
        })
}
