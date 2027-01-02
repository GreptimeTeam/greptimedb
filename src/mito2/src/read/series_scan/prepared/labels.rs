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

//! Reads the labels of chosen series after a scan returned the series without them.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use async_trait::async_trait;
use common_error::ext::BoxedError;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool};
use datatypes::arrow::array::{UInt32Array, UInt64Array};
use datatypes::arrow::datatypes::{DataType, Field, Schema};
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::series::{LabelNames, SeriesLabelBatch, SeriesLabels};
use futures::TryStreamExt;
use snafu::ResultExt;
use store_api::metric_engine_consts::{
    DATA_SCHEMA_TABLE_ID_COLUMN_NAME, DATA_SCHEMA_TSID_COLUMN_NAME,
};
use store_api::region_engine::{PartitionRange, RawLabelSource, SeriesLabelReader};
use store_api::storage::TableId;
use store_api::storage::consts::ReservedColumnId;

use crate::error::{Result, ScanMemoryExhaustedSnafu};
use crate::read::scan_region::StreamContext;
use crate::read::scan_util::PartitionMetricsList;
use crate::read::series_scan::prepared::{
    Preparation, invalid, label_columns, narthex, predicate_conjuncts, series_read_request,
};
use crate::series_index::MetricSeriesId;
use crate::series_index::format::{SeriesReadRequest, TableIdSelection};

pub(crate) struct PreparedLabelReader {
    context: Arc<StreamContext>,
    ranges: Vec<PartitionRange>,
    table_id: TableId,
    metric_name: Arc<str>,
    names: LabelNames,
    /// The table ID, the TSID and then the columns of `names`.
    projection: Vec<String>,
    /// The metrics of the scan, which starts before the first read.
    metrics: (Arc<PartitionMetricsList>, usize),
    pool: Arc<dyn MemoryPool>,
    preparation: Arc<Preparation>,
}

impl PreparedLabelReader {
    /// Returns `None` when a TSID does not identify a series of this scan, or `labels` are not
    /// stored tags.
    pub(crate) fn try_new(
        preparation: Arc<Preparation>,
        context: Arc<StreamContext>,
        ranges: Vec<PartitionRange>,
        labels: &RawLabelSource,
        metrics: (Arc<PartitionMetricsList>, usize),
        pool: Arc<dyn MemoryPool>,
    ) -> Result<Option<Self>> {
        let RawLabelSource::PrimaryKey {
            metric_name,
            physical_metadata,
            logical_tags,
        } = labels
        else {
            return Ok(None);
        };
        let input = &context.input;
        // A remote memtable returns the tags of all its series for each request.
        #[cfg(feature = "enterprise")]
        if !input.extension_ranges().is_empty() {
            return Ok(None);
        }
        let metadata = input.region_metadata();
        if !Arc::ptr_eq(metadata, physical_metadata) {
            return Ok(None);
        }
        let conjuncts = predicate_conjuncts(input.predicate_group().predicate());
        let table_id = Field::new(DATA_SCHEMA_TABLE_ID_COLUMN_NAME, DataType::UInt32, false);
        let (request, _) = series_read_request(&Schema::new(vec![table_id]), &conjuncts);
        let Some(table_id) = request.table_ids.as_singleton() else {
            return Ok(None);
        };
        let mut names = Vec::with_capacity(logical_tags.len());
        for tag in logical_tags.iter() {
            let stored = metadata
                .column_by_id(tag.column_id)
                .is_some_and(|column| column.column_schema.name == tag.name.as_ref());
            if !stored || ReservedColumnId::is_reserved(tag.column_id) {
                return Ok(None);
            }
            names.push(tag.name.clone());
        }
        names.sort_unstable();
        let projection = [
            DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
            DATA_SCHEMA_TSID_COLUMN_NAME,
        ]
        .into_iter()
        .chain(names.iter().map(|name| name.as_ref()))
        .map(str::to_string)
        .collect();
        Ok(Some(Self {
            table_id,
            metric_name: metric_name.clone(),
            names: LabelNames::try_new(names).map_err(|e| invalid(e.to_string()))?,
            projection,
            context,
            ranges,
            metrics,
            pool,
            preparation,
        }))
    }

    async fn read(&self, tsids: &[u64]) -> Result<Vec<SeriesLabels>> {
        let metrics = self.metrics.0.get(self.metrics.1);
        let candidates = match self.preparation.source.get() {
            Some(Ok(data)) => &data.candidates,
            _ => return Err(invalid("read the labels of series before the series")),
        };
        let sources = self
            .preparation
            .label_sources
            .get_or_try_init(|| async {
                let columns = self.projection[2..].iter().cloned().collect();
                narthex::open_series(
                    &self.context,
                    &self.ranges,
                    self.table_id,
                    candidates,
                    &columns,
                    metrics.as_ref(),
                    &self.pool,
                )
                .await
            })
            .await?;
        let mut missing = tsids
            .iter()
            .map(|tsid| MetricSeriesId {
                table_id: self.table_id,
                tsid: *tsid,
            })
            .collect::<BTreeSet<_>>();
        let mut found = HashMap::with_capacity(tsids.len());
        for source in sources {
            if missing.is_empty() {
                break;
            }
            let mut batches = source.read(SeriesReadRequest {
                metrics: metrics.clone(),
                projection: self.projection.clone(),
                dictionary_labels: true,
                table_ids: TableIdSelection::Singleton(self.table_id),
                ids: Some(missing.clone()),
                ..Default::default()
            })?;
            while !missing.is_empty()
                && let Some(batch) = batches.try_next().await?
            {
                self.collect(&batch, &mut missing, &mut found)?;
            }
        }
        tsids
            .iter()
            .map(|tsid| {
                found
                    .remove(tsid)
                    .ok_or_else(|| invalid(format!("no labels for series {tsid}")))
            })
            .collect()
    }

    /// Moves the series of `batch` from `missing` to `found`.
    fn collect(
        &self,
        batch: &RecordBatch,
        missing: &mut BTreeSet<MetricSeriesId>,
        found: &mut HashMap<u64, SeriesLabels>,
    ) -> Result<()> {
        if batch.num_columns() != self.projection.len() {
            return Err(invalid("unexpected series label columns"));
        }
        let (Some(tables), Some(series)) = (
            batch.column(0).as_any().downcast_ref::<UInt32Array>(),
            batch.column(1).as_any().downcast_ref::<UInt64Array>(),
        ) else {
            return Err(invalid("invalid series ID columns"));
        };
        let rows = (0..batch.num_rows())
            .map(|row| {
                let id = MetricSeriesId {
                    table_id: tables.value(row),
                    tsid: series.value(row),
                };
                (id, row)
            })
            .filter(|(id, _)| missing.remove(id))
            .collect::<Vec<_>>();
        if rows.is_empty() {
            return Ok(());
        }
        let positions = (2..batch.num_columns()).enumerate().collect::<Vec<_>>();
        let owner = Arc::new(MemoryConsumer::new("LateSeriesLabels").register(&self.pool));
        let labels = SeriesLabelBatch::try_new(
            self.names.clone(),
            rows.len(),
            label_columns(batch, &positions, &rows)?,
            owner.clone(),
        )
        .map_err(|e| invalid(e.to_string()))?;
        owner
            .try_grow(labels.estimated_size())
            .context(ScanMemoryExhaustedSnafu)?;
        let labels = Arc::new(labels);
        for (row, (id, _)) in rows.iter().enumerate() {
            let labels =
                SeriesLabels::from_batch(Some(self.metric_name.clone()), labels.clone(), row)
                    .map_err(|e| invalid(e.to_string()))?;
            found.insert(id.tsid, labels);
        }
        Ok(())
    }
}

#[async_trait]
impl SeriesLabelReader for PreparedLabelReader {
    async fn read_labels(
        &self,
        tsids: &[u64],
    ) -> std::result::Result<Vec<SeriesLabels>, BoxedError> {
        self.read(tsids).await.map_err(BoxedError::new)
    }
}
