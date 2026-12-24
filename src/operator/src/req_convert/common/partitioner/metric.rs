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
use std::sync::Arc;

use api::v1::value::ValueData;
use api::v1::{ColumnDataType, Rows, SemanticType};
use arrow::array::{BinaryArray, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use common_error::ext::BoxedError;
use mito_codec::batch_modifier::{TagColumnInfo, modify_batch_sparse_with_tsids};
use mito_codec::row_converter::sparse::{SparsePrimaryKeyCodec, sparse_key_size};
use mito_codec::tsid::TsidHash;
use partition::cache::MetricKey;
use partition::multi_dim::MultiDimPartitionRule;
use partition::partition::{PartitionEvalContext, RegionMask};
use partition::splitter::RowSplitter;
use snafu::{OptionExt, ResultExt, ensure};
use store_api::metric_engine_consts::{
    DATA_SCHEMA_TABLE_ID_COLUMN_NAME, DATA_SCHEMA_TSID_COLUMN_NAME,
};
use store_api::storage::consts::PRIMARY_KEY_COLUMN_NAME;
use store_api::storage::{ColumnId, RegionNumber};
use table::metadata::TableInfo;

use crate::error::{self, Result};
use crate::req_convert::common::partitioner::{
    SparsePartitionColumn, SparsePartitionColumnKind, TablePartitioner,
    restore_partition_tags_for_columns,
};

/// Only logical tags may be folded into a key, and their IDs belong to the physical table.
pub(crate) struct MetricEncoder {
    hash: TsidHash,
    tags: HashMap<String, ColumnId>,
}

impl MetricEncoder {
    /// Creates an encoder when all logical tags have physical column IDs.
    pub(crate) fn new(info: &TableInfo, key: &MetricKey) -> Option<Self> {
        let ids = key.sparse_ids.as_ref()?;
        // An old physical snapshot can lack a recently added tag. Leave the logical
        // request intact for the datanode rather than guessing a column ID.
        let tags = info
            .meta
            .row_key_column_names()
            .map(|name| ids.get(name).map(|id| (name.clone(), *id)))
            .collect::<Option<_>>()?;
        Some(Self {
            hash: key.hash,
            tags,
        })
    }

    fn columns<'a>(
        &self,
        names: impl Iterator<Item = &'a str>,
    ) -> Result<(Vec<TagColumnInfo>, Vec<usize>)> {
        let mut tags = Vec::new();
        let mut other = Vec::new();
        for (index, name) in names.enumerate() {
            if let Some(&column_id) = self.tags.get(name) {
                tags.push(TagColumnInfo {
                    name: name.to_string(),
                    index,
                    column_id,
                });
            } else {
                other.push(index);
            }
        }
        tags.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        ensure!(
            !tags.windows(2).any(|pair| pair[0].name == pair[1].name),
            error::InvalidInsertRequestSnafu {
                reason: "Duplicate metric tag"
            }
        );
        Ok((tags, other))
    }
}

/// A destination, its rows and any deferred sparse keys in row order.
pub(crate) type RowGroup = (RegionNumber, Rows, Vec<Vec<u8>>);

/// Instant inserts need the same routing inputs as stored inserts, but no storage key.
pub(crate) enum RowOperation {
    Insert,
    Instant,
    Delete,
}

/// Replaces tag columns in the schema and rows with encoded `__primary_key` values.
pub(crate) fn apply_keys(rows: &mut Rows, keys: Vec<Vec<u8>>) {
    if keys.is_empty() {
        return;
    }
    let mut keep: Vec<_> = rows
        .schema
        .iter()
        .enumerate()
        .filter_map(|(i, c)| (c.semantic_type() != SemanticType::Tag).then_some(i))
        .collect();
    keep.sort_by_key(|&i| rows.schema[i].semantic_type() != SemanticType::Timestamp);
    for (row, key) in rows.rows.iter_mut().zip(keys) {
        let mut values = Vec::with_capacity(1 + keep.len());
        values.push(ValueData::BinaryValue(key).into());
        values.extend(keep.iter().map(|&i| std::mem::take(&mut row.values[i])));
        row.values = values;
    }
    let mut schema = Vec::with_capacity(1 + keep.len());
    schema.push(api::v1::helper::tag_column_schema(
        PRIMARY_KEY_COLUMN_NAME,
        ColumnDataType::Binary,
    ));
    schema.extend(
        keep.into_iter()
            .map(|i| std::mem::take(&mut rows.schema[i])),
    );
    rows.schema = schema;
}

/// An existing key always carries the TSID, even if a newly added tag prevents
/// encoding new rows. Only tags referenced by the refreshed rule need IDs.
pub(crate) fn routing_columns(
    info: &TableInfo,
    key: &MetricKey,
    names: &[String],
) -> Vec<SparsePartitionColumn> {
    names
        .iter()
        .filter_map(|name| {
            let kind = if name == DATA_SCHEMA_TSID_COLUMN_NAME {
                SparsePartitionColumnKind::Tsid
            } else if name != DATA_SCHEMA_TABLE_ID_COLUMN_NAME
                && info.meta.row_key_column_names().any(|tag| tag == name)
            {
                match key.sparse_ids.as_ref().and_then(|ids| ids.get(name)) {
                    Some(&id) => SparsePartitionColumnKind::StringTag(id),
                    None => SparsePartitionColumnKind::UnresolvedTag,
                }
            } else {
                return None;
            };
            Some(SparsePartitionColumn {
                name: name.clone(),
                kind,
            })
        })
        .collect()
}

impl TablePartitioner {
    /// Rebuilds routing masks from the original batch after a route refresh.
    pub(crate) fn retry_masks(
        &self,
        batch: &RecordBatch,
        table_info: &TableInfo,
    ) -> Result<HashMap<RegionNumber, RegionMask>> {
        let routing = match self.rule.eval_context() {
            PartitionEvalContext::WithTableId { .. } => {
                if batch.column_by_name(PRIMARY_KEY_COLUMN_NAME).is_some() {
                    return self.encoded_masks(batch);
                }
                None
            }
            PartitionEvalContext::FromPayload => self.restore_partition_tags(batch, table_info)?,
        };
        self.rule
            .split_record_batch(routing.as_ref().unwrap_or(batch))
            .context(error::SplitInsertSnafu)
    }

    /// Returns an optional encoded payload and the destination masks for the input rows.
    pub(crate) fn prepare_bulk(
        &self,
        batch: &RecordBatch,
    ) -> Result<(Option<RecordBatch>, HashMap<RegionNumber, RegionMask>)> {
        if !matches!(
            self.rule.eval_context(),
            PartitionEvalContext::WithTableId { .. }
        ) {
            return Ok((None, self.split_bulk_batch(batch)?));
        }
        ensure!(
            batch.column_by_name(PRIMARY_KEY_COLUMN_NAME).is_none(),
            error::InvalidInsertRequestSnafu {
                reason: "Cannot supply a logical metric primary key"
            }
        );
        let Some(metric) = &self.metric else {
            let masks = self
                .rule
                .split_record_batch(batch)
                .context(error::SplitInsertSnafu)?;
            return Ok((None, masks));
        };
        let (tags, other) = metric.columns(
            batch
                .schema_ref()
                .fields()
                .iter()
                .map(|f| f.name().as_str()),
        )?;
        let (encoded, tsids, complete) = modify_batch_sparse_with_tsids(
            batch.clone(),
            self.table_id,
            &tags,
            &other,
            metric.hash,
        )
        .map_err(BoxedError::new)
        .context(error::ExternalSnafu)?;
        // A retry may need any tag under a refreshed partition rule.
        Ok((
            complete.then_some(encoded),
            self.metric_masks(batch, Some(tsids))?,
        ))
    }

    /// Groups logical rows and their optional sparse keys by destination region.
    pub(crate) fn split_metric_rows(
        &self,
        mut rows: Rows,
        retry: bool,
        operation: RowOperation,
    ) -> Result<Vec<RowGroup>> {
        let insert = !matches!(operation, RowOperation::Delete);
        let splitter = RowSplitter::new(self.rule.clone());
        let logical = matches!(
            self.rule.eval_context(),
            PartitionEvalContext::WithTableId { .. }
        );
        let encoded = logical
            && rows
                .schema
                .iter()
                .any(|c| c.column_name == PRIMARY_KEY_COLUMN_NAME);
        ensure!(
            !encoded || retry,
            error::InvalidInsertRequestSnafu {
                reason: "Cannot supply a logical metric primary key"
            }
        );
        if insert && !encoded {
            self.fill_partition_defaults(&mut rows, logical && retry)?;
        }
        if rows.rows.is_empty() && (encoded || self.metric.is_some()) {
            return Ok(Vec::new());
        }
        let mut keys = Vec::new();
        let masks = if encoded {
            // A refreshed route can decode an existing key even if it can't encode new rows.
            let routing = splitter
                .routing_batch(&rows)
                .context(error::SplitInsertSnafu)?;
            let pks =
                BinaryArray::from_iter(rows.rows.iter().map(
                    |row| match &row.values[0].value_data {
                        Some(ValueData::BinaryValue(key)) => Some(key.as_slice()),
                        _ => None,
                    },
                ));
            let mut fields = routing.schema().fields().to_vec();
            fields.push(Arc::new(Field::new(
                PRIMARY_KEY_COLUMN_NAME,
                DataType::Binary,
                false,
            )));
            let mut arrays = routing.columns().to_vec();
            arrays.push(Arc::new(pks));
            let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
                .context(error::ComputeArrowSnafu)?;
            self.encoded_masks(&batch)?
        } else if let Some(metric) = &self.metric {
            let routing = splitter
                .routing_batch(&rows)
                .context(error::SplitInsertSnafu)?;
            let (tags, _) =
                metric.columns(rows.schema.iter().map(|col| col.column_name.as_str()))?;
            for col in &rows.schema {
                let tag = metric.tags.contains_key(&col.column_name);
                ensure!(
                    tag == (col.semantic_type == SemanticType::Tag as i32)
                        && (!tag || col.datatype == ColumnDataType::String as i32),
                    error::InvalidInsertRequestSnafu {
                        reason: format!("Invalid logical metric column {}", col.column_name)
                    }
                );
            }
            let codec = SparsePrimaryKeyCodec::schemaless();
            let mut encode_keys = !matches!(operation, RowOperation::Instant);
            let needs_tsid = encode_keys
                || self
                    .rule
                    .partition_columns()
                    .iter()
                    .any(|name| name == DATA_SCHEMA_TSID_COLUMN_NAME);
            let mut tsids = needs_tsid.then(|| Vec::with_capacity(rows.rows.len()));
            if encode_keys {
                keys.reserve(rows.rows.len());
            }
            let mut labels = Vec::with_capacity(tags.len());
            for row in &rows.rows {
                ensure!(
                    row.values.len() == rows.schema.len(),
                    error::InvalidInsertRequestSnafu {
                        reason: "Metric row width differs from schema"
                    }
                );
                labels.clear();
                for tag in &tags {
                    match &row.values[tag.index].value_data {
                        Some(ValueData::StringValue(s)) => labels.push((tag, s.as_str())),
                        None => (),
                        _ => {
                            return error::InvalidInsertRequestSnafu {
                                reason: format!("Expected string tag {}", tag.name),
                            }
                            .fail();
                        }
                    }
                }
                let Some(tsids) = &mut tsids else {
                    continue;
                };
                let tsid = metric
                    .hash
                    .tsid_from_sorted_tags(labels.iter().map(|(tag, s)| (tag.name.as_str(), *s)));
                tsids.push(tsid);
                // Keep the entire request logical if any key would lose a tag.
                if !encode_keys {
                    continue;
                }
                let (size, retained) = sparse_key_size(labels.iter().map(|(_, s)| s.len()));
                if retained != labels.len() {
                    encode_keys = false;
                    keys.clear();
                    continue;
                }
                let mut key = Vec::with_capacity(size);
                codec
                    .encode_raw(
                        self.table_id,
                        tsid,
                        labels.iter().map(|(tag, s)| (tag.column_id, s.as_bytes())),
                        &mut key,
                    )
                    .map_err(BoxedError::new)
                    .context(error::ExternalSnafu)?;
                keys.push(key);
            }
            self.metric_masks(&routing, tsids.map(UInt64Array::from))?
        } else {
            let groups = if insert {
                splitter.split(rows).context(error::SplitInsertSnafu)?
            } else {
                splitter.split(rows).context(error::SplitDeleteSnafu)?
            };
            return Ok(groups
                .into_iter()
                .map(|(r, rows)| (r, rows, Vec::new()))
                .collect());
        };
        let mut groups = Vec::with_capacity(masks.len());
        for (region, mask) in masks {
            if mask.select_none() {
                continue;
            }
            if mask.select_all() {
                return Ok(vec![(region, rows, keys)]);
            }
            let indices = mask.array().values().set_indices();
            let selected = Rows {
                schema: rows.schema.clone(),
                rows: indices.map(|i| std::mem::take(&mut rows.rows[i])).collect(),
            };
            let selected_keys = if keys.is_empty() {
                Vec::new()
            } else {
                mask.array()
                    .values()
                    .set_indices()
                    .map(|i| std::mem::take(&mut keys[i]))
                    .collect()
            };
            groups.push((region, selected, selected_keys));
        }
        Ok(groups)
    }

    fn encoded_masks(&self, batch: &RecordBatch) -> Result<HashMap<RegionNumber, RegionMask>> {
        let restored = restore_partition_tags_for_columns(batch, &self.sparse_partition_columns)?;
        let routing = restored.as_ref().unwrap_or(batch);
        let tsids = routing
            .column_by_name(DATA_SCHEMA_TSID_COLUMN_NAME)
            .and_then(|a| a.as_any().downcast_ref::<UInt64Array>())
            .cloned();
        self.metric_masks(routing, tsids)
    }

    fn metric_masks(
        &self,
        batch: &RecordBatch,
        tsids: Option<UInt64Array>,
    ) -> Result<HashMap<RegionNumber, RegionMask>> {
        let rule = self
            .rule
            .as_any()
            .downcast_ref::<MultiDimPartitionRule>()
            .context(error::UnexpectedSnafu {
                violated: "Expected a multidimensional metric partition rule",
            })?;
        rule.split_with_tsids(batch, tsids)
            .context(error::SplitInsertSnafu)
    }
}
