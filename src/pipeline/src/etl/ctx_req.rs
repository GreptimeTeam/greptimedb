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

use std::collections::hash_map::IntoIter;
use std::sync::Arc;

use ahash::{HashMap, HashMapExt};
use api::v1::{Row, RowInsertRequest, RowInsertRequests, Rows, Value as GreptimeValue};
use session::context::{QueryContext, QueryContextRef};
use snafu::OptionExt;
use vrl::value::Value as VrlValue;

use crate::error::{Result, ValueMustBeMapSnafu};
use crate::tablesuffix::TableSuffixTemplate;

const GREPTIME_AUTO_CREATE_TABLE: &str = "greptime_auto_create_table";
const GREPTIME_TTL: &str = "greptime_ttl";
const GREPTIME_APPEND_MODE: &str = "greptime_append_mode";
const GREPTIME_MERGE_MODE: &str = "greptime_merge_mode";
const GREPTIME_PHYSICAL_TABLE: &str = "greptime_physical_table";
const GREPTIME_SKIP_WAL: &str = "greptime_skip_wal";
const GREPTIME_TABLE_SUFFIX: &str = "greptime_table_suffix";

pub(crate) const AUTO_CREATE_TABLE_KEY: &str = "auto_create_table";
pub(crate) const TTL_KEY: &str = "ttl";
pub(crate) const APPEND_MODE_KEY: &str = "append_mode";
pub(crate) const MERGE_MODE_KEY: &str = "merge_mode";
pub(crate) const PHYSICAL_TABLE_KEY: &str = "physical_table";
pub(crate) const SKIP_WAL_KEY: &str = "skip_wal";
pub(crate) const TABLE_SUFFIX_KEY: &str = "table_suffix";

pub const PIPELINE_HINT_KEYS: [&str; 7] = [
    GREPTIME_AUTO_CREATE_TABLE,
    GREPTIME_TTL,
    GREPTIME_APPEND_MODE,
    GREPTIME_MERGE_MODE,
    GREPTIME_PHYSICAL_TABLE,
    GREPTIME_SKIP_WAL,
    GREPTIME_TABLE_SUFFIX,
];

const PIPELINE_HINT_PREFIX: &str = "greptime_";

/// ContextOpt is a collection of options(including table options and pipeline options)
/// that should be extracted during the pipeline execution.
///
/// The options are set in the format of hint keys. See [`PIPELINE_HINT_KEYS`].
/// It's is used as the key in [`ContextReq`] for grouping the row insert requests.
#[derive(Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Clone)]
pub struct ContextOpt {
    // table options, that need to be set in the query context before making row insert requests
    auto_create_table: Option<String>,
    ttl: Option<String>,
    append_mode: Option<String>,
    merge_mode: Option<String>,
    physical_table: Option<String>,
    skip_wal: Option<String>,

    // reset the schema in query context
    schema: Option<String>,
}

impl ContextOpt {
    pub fn set_physical_table(&mut self, physical_table: String) {
        self.physical_table = Some(physical_table);
    }

    pub fn set_schema(&mut self, schema: String) {
        self.schema = Some(schema);
    }
}

impl ContextOpt {
    pub fn from_pipeline_map_to_opt(value: &mut VrlValue) -> Result<Self> {
        let map = value.as_object_mut().context(ValueMustBeMapSnafu)?;

        let mut opt = Self::default();
        for k in PIPELINE_HINT_KEYS {
            if let Some(v) = map.remove(k) {
                let v = v.to_string_lossy().to_string();
                match k {
                    GREPTIME_AUTO_CREATE_TABLE => {
                        opt.auto_create_table = Some(v);
                    }
                    GREPTIME_TTL => {
                        opt.ttl = Some(v);
                    }
                    GREPTIME_APPEND_MODE => {
                        opt.append_mode = Some(v);
                    }
                    GREPTIME_MERGE_MODE => {
                        opt.merge_mode = Some(v);
                    }
                    GREPTIME_PHYSICAL_TABLE => {
                        opt.physical_table = Some(v);
                    }
                    GREPTIME_SKIP_WAL => {
                        opt.skip_wal = Some(v);
                    }
                    GREPTIME_TABLE_SUFFIX => {}
                    _ => {}
                }
            }
        }
        Ok(opt)
    }

    pub(crate) fn resolve_table_suffix(
        table_suffix: Option<&TableSuffixTemplate>,
        pipeline_map: &VrlValue,
    ) -> Option<String> {
        pipeline_map
            .as_object()
            .and_then(|map| map.get(GREPTIME_TABLE_SUFFIX))
            .map(|value| value.to_string_lossy().to_string())
            .or_else(|| table_suffix.and_then(|s| s.apply(pipeline_map)))
    }

    pub fn set_query_context(self, ctx: &mut QueryContext) {
        if let Some(auto_create_table) = &self.auto_create_table {
            ctx.set_extension(AUTO_CREATE_TABLE_KEY, auto_create_table);
        }
        if let Some(ttl) = &self.ttl {
            ctx.set_extension(TTL_KEY, ttl);
        }
        if let Some(append_mode) = &self.append_mode {
            ctx.set_extension(APPEND_MODE_KEY, append_mode);
        }
        if let Some(merge_mode) = &self.merge_mode {
            ctx.set_extension(MERGE_MODE_KEY, merge_mode);
        }
        if let Some(physical_table) = &self.physical_table {
            ctx.set_extension(PHYSICAL_TABLE_KEY, physical_table);
        }
        if let Some(skip_wal) = &self.skip_wal {
            ctx.set_extension(SKIP_WAL_KEY, skip_wal);
        }
    }
}

/// ContextReq is a collection of row insert requests with different options.
/// The default option is all empty.
/// Because options are set in query context, we have to split them into sequential calls
/// The key is a [`ContextOpt`] struct for strong type.
/// e.g:
/// {
///     "skip_wal=true,ttl=1d": [RowInsertRequest],
///     "ttl=1d": [RowInsertRequest],
/// }
#[derive(Debug, Default)]
pub struct ContextReq {
    req: HashMap<ContextOpt, Vec<RowInsertRequest>>,
}

impl ContextReq {
    pub fn from_opt_map(opt_map: HashMap<ContextOpt, Rows>, table_name: String) -> Self {
        Self {
            req: opt_map
                .into_iter()
                .map(|(opt, rows)| {
                    (
                        opt,
                        vec![RowInsertRequest {
                            table_name: table_name.clone(),
                            rows: Some(rows),
                        }],
                    )
                })
                .collect::<HashMap<ContextOpt, Vec<RowInsertRequest>>>(),
        }
    }

    pub fn default_opt_with_reqs(reqs: Vec<RowInsertRequest>) -> Self {
        let mut req_map = HashMap::new();
        req_map.insert(ContextOpt::default(), reqs);
        Self { req: req_map }
    }

    pub fn add_row(&mut self, opt: &ContextOpt, req: RowInsertRequest) {
        match self.req.get_mut(opt) {
            None => {
                self.req.insert(opt.clone(), vec![req]);
            }
            Some(e) => {
                e.push(req);
            }
        }
    }

    pub fn add_rows(&mut self, opt: ContextOpt, reqs: impl IntoIterator<Item = RowInsertRequest>) {
        self.req.entry(opt).or_default().extend(reqs);
    }

    pub fn merge(&mut self, other: Self) {
        for (opt, req) in other.req {
            self.req.entry(opt).or_default().extend(req);
        }
    }

    pub fn as_req_iter(self, ctx: QueryContextRef) -> ContextReqIter {
        ContextReqIter {
            opt_req: self.req.into_iter(),
            ctx_template: ctx.fork(),
        }
    }

    pub fn all_req(self) -> impl Iterator<Item = RowInsertRequest> {
        self.req.into_values().flatten()
    }

    pub fn ref_all_req(&self) -> impl Iterator<Item = &RowInsertRequest> {
        self.req.values().flatten()
    }

    pub fn all_req_mut(&mut self) -> impl Iterator<Item = &mut RowInsertRequest> {
        self.req.values_mut().flatten()
    }

    pub fn map_len(&self) -> usize {
        self.req.len()
    }

    /// Splits the requests of several documents into batches by option group and table,
    /// so that a table whose write fails does not fail the other tables, and merges the
    /// rows of a batch whose schemas are compatible into one insert request.
    ///
    /// `keeps_omission(table, column)` tells whether leaving out a column differs from
    /// writing null to it, as for an existing column with a default or `NOT NULL`. A
    /// request joins the last batch of its table only when both have the same options and
    /// leave out the same such columns, otherwise it starts a new batch, so merging only fills nulls where a null
    /// means the same as leaving the column out, and batches of one table keep the
    /// document order. Written in the returned order, they keep the rows a last-row table
    /// keeps.
    ///
    /// Returns the batches in write order, and for each document the batches its rows
    /// went to.
    pub fn into_ordered_batches(
        docs: Vec<ContextReq>,
        ctx: QueryContextRef,
        keeps_omission: &impl Fn(&str, &str) -> bool,
    ) -> (Vec<TableBatch>, Vec<Vec<usize>>) {
        let template = ctx.fork();
        let mut contexts: HashMap<ContextOpt, QueryContextRef> = HashMap::new();
        let default_schema = template.current_schema();
        let mut batches: Vec<(TableBatch, ContextOpt, Vec<String>, Vec<RowInsertRequest>)> =
            Vec::new();
        // The last batch of each target table, whatever its options.
        let mut last_batch: HashMap<(String, String), usize> = HashMap::new();
        let mut doc_batches = Vec::with_capacity(docs.len());
        for doc in docs {
            let mut ids = Vec::new();
            for (opt, reqs) in doc.req {
                let ctx = contexts
                    .entry(opt.clone())
                    .or_insert_with(|| {
                        let mut ctx = template.fork();
                        if let Some(schema) = &opt.schema {
                            ctx.set_current_schema(schema);
                        }
                        opt.clone().set_query_context(&mut ctx);
                        Arc::new(ctx)
                    })
                    .clone();
                for req in reqs {
                    let sensitive = omission_sensitive_columns(&req, keeps_omission);
                    let schema = opt.schema.clone().unwrap_or_else(|| default_schema.clone());
                    let key = (schema, req.table_name.clone());
                    let id = match last_batch.get(&key) {
                        Some(&id) if batches[id].1 == opt && batches[id].2 == sensitive => id,
                        _ => {
                            batches.push((
                                TableBatch {
                                    table: req.table_name.clone(),
                                    ctx: ctx.clone(),
                                    inserts: RowInsertRequests::default(),
                                },
                                opt.clone(),
                                sensitive,
                                Vec::new(),
                            ));
                            last_batch.insert(key, batches.len() - 1);
                            batches.len() - 1
                        }
                    };
                    batches[id].3.push(req);
                    if ids.last() != Some(&id) {
                        ids.push(id);
                    }
                }
            }
            doc_batches.push(ids);
        }
        let batches = batches
            .into_iter()
            .map(|(mut batch, _, _, reqs)| {
                batch.inserts.inserts = merge_table_inserts(reqs);
                batch
            })
            .collect();
        (batches, doc_batches)
    }
}

/// A batch of [`ContextReq::into_ordered_batches`]: rows of one table and option group.
pub struct TableBatch {
    pub table: String,
    pub ctx: QueryContextRef,
    pub inserts: RowInsertRequests,
}

/// The columns a request has, of those whose omission differs from a null.
fn omission_sensitive_columns(
    req: &RowInsertRequest,
    keeps_omission: &impl Fn(&str, &str) -> bool,
) -> Vec<String> {
    let mut columns: Vec<String> = req
        .rows
        .iter()
        .flat_map(|rows| &rows.schema)
        .filter(|c| keeps_omission(&req.table_name, &c.column_name))
        .map(|c| c.column_name.clone())
        .collect();
    columns.sort_unstable();
    columns
}

/// Merges consecutive insert requests of one table: a request whose common columns with
/// the previous one have the same type and semantic joins it, over the union of their
/// columns, with nulls for the columns a row does not have. Rows keep their order.
fn merge_table_inserts(inserts: Vec<RowInsertRequest>) -> Vec<RowInsertRequest> {
    let mut merged: Vec<RowInsertRequest> = Vec::new();
    for insert in inserts {
        let Some(rows) = insert.rows else {
            merged.push(insert);
            continue;
        };
        let target = merged.last_mut().filter(|m| {
            m.rows.as_ref().is_some_and(|m| {
                rows.schema.iter().all(|column| {
                    m.schema
                        .iter()
                        .find(|c| c.column_name == column.column_name)
                        .is_none_or(|c| {
                            c.datatype == column.datatype
                                && c.datatype_extension == column.datatype_extension
                                && c.semantic_type == column.semantic_type
                                && c.options == column.options
                        })
                })
            })
        });
        let Some(target) = target else {
            merged.push(RowInsertRequest {
                table_name: insert.table_name,
                rows: Some(rows),
            });
            continue;
        };
        // SAFETY: only requests with rows are merge targets.
        let target = target.rows.as_mut().unwrap();
        let positions: Vec<usize> = rows
            .schema
            .into_iter()
            .map(|column| {
                match target
                    .schema
                    .iter()
                    .position(|c| c.column_name == column.column_name)
                {
                    Some(position) => position,
                    None => {
                        target.schema.push(column);
                        target.schema.len() - 1
                    }
                }
            })
            .collect();
        // Earlier rows are padded to the final width once, after all merges.
        let width = target.schema.len();
        for row in rows.rows {
            let mut values = vec![GreptimeValue { value_data: None }; width];
            for (value, position) in row.values.into_iter().zip(&positions) {
                values[*position] = value;
            }
            target.rows.push(Row { values });
        }
    }
    for rows in merged.iter_mut().filter_map(|m| m.rows.as_mut()) {
        let width = rows.schema.len();
        for row in &mut rows.rows {
            row.values.resize(width, GreptimeValue { value_data: None });
        }
    }
    merged
}

// ContextReqIter is an iterator that iterates over the ContextReq.
// The context template is cloned from the original query context.
// It will clone the query context for each option and set the options to the context.
// Then it will return the context and the row insert requests for actual insert.
pub struct ContextReqIter {
    opt_req: IntoIter<ContextOpt, Vec<RowInsertRequest>>,
    ctx_template: QueryContext,
}

impl Iterator for ContextReqIter {
    type Item = (QueryContextRef, RowInsertRequests);

    fn next(&mut self) -> Option<Self::Item> {
        let (mut opt, req_vec) = self.opt_req.next()?;
        let mut ctx = self.ctx_template.fork();
        if let Some(schema) = opt.schema.take() {
            ctx.set_current_schema(&schema);
        }
        opt.set_query_context(&mut ctx);

        Some((Arc::new(ctx), RowInsertRequests { inserts: req_vec }))
    }
}

#[cfg(test)]
mod tests {
    use api::v1::value::ValueData;
    use api::v1::{ColumnDataType, ColumnSchema, SemanticType};

    use super::*;

    fn insert(
        columns: &[(&str, ColumnDataType)],
        values: Vec<Option<ValueData>>,
    ) -> RowInsertRequest {
        RowInsertRequest {
            table_name: "logs".to_string(),
            rows: Some(Rows {
                schema: columns
                    .iter()
                    .map(|(name, datatype)| ColumnSchema {
                        column_name: name.to_string(),
                        datatype: *datatype as i32,
                        semantic_type: SemanticType::Field as i32,
                        ..Default::default()
                    })
                    .collect(),
                rows: vec![Row {
                    values: values
                        .into_iter()
                        .map(|value_data| GreptimeValue { value_data })
                        .collect(),
                }],
            }),
        }
    }

    #[test]
    fn test_merge_table_inserts() {
        use ColumnDataType::{Int64, String};
        let merged = merge_table_inserts(vec![
            insert(
                &[("a", String)],
                vec![Some(ValueData::StringValue("x".into()))],
            ),
            insert(
                &[("b", Int64), ("a", String)],
                vec![Some(ValueData::I64Value(1)), None],
            ),
            // A column of another type keeps its request apart.
            insert(&[("a", Int64)], vec![Some(ValueData::I64Value(2))]),
        ]);
        assert_eq!(merged.len(), 2);
        let rows = merged[0].rows.as_ref().unwrap();
        assert_eq!(
            rows.schema
                .iter()
                .map(|c| c.column_name.as_str())
                .collect::<Vec<_>>(),
            vec!["a", "b"]
        );
        let values = rows
            .rows
            .iter()
            .map(|row| {
                row.values
                    .iter()
                    .map(|v| v.value_data.clone())
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        assert_eq!(
            values,
            vec![
                vec![Some(ValueData::StringValue("x".into())), None],
                vec![None, Some(ValueData::I64Value(1))],
            ]
        );
    }

    #[test]
    fn test_collected_contexts_keep_independent_schemas() {
        let mut req = ContextReq::default();
        for schema in ["schema_a", "schema_b"] {
            let mut opt = ContextOpt::default();
            opt.set_schema(schema.to_string());
            req.add_row(
                &opt,
                RowInsertRequest {
                    table_name: "metrics".to_string(),
                    rows: None,
                },
            );
        }

        let original = Arc::new(QueryContext::with("greptime", "public"));
        let batches = req.as_req_iter(original.clone()).collect::<Vec<_>>();
        let mut schemas = batches
            .iter()
            .map(|(ctx, _)| ctx.current_schema())
            .collect::<Vec<_>>();
        schemas.sort_unstable();

        assert_eq!(vec!["schema_a", "schema_b"], schemas);
        assert_eq!("public", original.current_schema());

        let other_schema = batches[1].0.current_schema();
        batches[0].0.set_current_schema("changed");
        assert_eq!(other_schema, batches[1].0.current_schema());
        assert_eq!("public", original.current_schema());
    }
}
