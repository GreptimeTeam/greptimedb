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

//! Merge automatic logical table DDL for one physical table and compatible context.

use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use api::v1::{ColumnSchema, SemanticType};
use tokio::sync::oneshot;

use crate::error::Error;
use crate::statement::ddl::validate_create_table_names;

/// One request's missing logical tables or tag columns for a physical table.
pub enum SchemaChange {
    Create(Vec<(String, Vec<ColumnSchema>)>),
    Alter(Vec<(String, Vec<String>)>),
}

type ResponseSender<E> = oneshot::Sender<Result<(), Arc<E>>>;

/// One submission and the completion channel for its caller.
pub struct DdlRequest<E> {
    change: SchemaChange,
    response: ResponseSender<E>,
}

impl<E> DdlRequest<E> {
    /// The receiver completes when the submission has been rejected or executed.
    pub fn new(change: SchemaChange) -> (Self, oneshot::Receiver<Result<(), Arc<E>>>) {
        let (response, rx) = oneshot::channel();
        (Self { change, response }, rx)
    }
}

/// Executes compatible CREATEs together, splitting conflicting definitions.
/// ALTERs run after CREATEs. Only callers in the same execution share its result.
pub async fn execute_ddl_batch<E, F, Fut>(requests: Vec<DdlRequest<E>>, execute: F)
where
    E: From<Error>,
    F: Fn(SchemaChange) -> Fut,
    Fut: Future<Output = Result<(), E>>,
{
    let mut creates = HashMap::<String, LogicalTableSchema>::new();
    let mut alters = HashMap::<String, Vec<String>>::new();
    let mut create_waiters = Vec::new();
    let mut alter_waiters = Vec::new();
    for DdlRequest { change, response } in requests {
        match change {
            SchemaChange::Create(tables) => {
                // Reject the whole submission before any of its tables join another request.
                if let Err(err) =
                    validate_create_table_names(tables.iter().map(|(name, _)| name.as_str()))
                {
                    let _ = response.send(Err(Arc::new(err.into())));
                    continue;
                }
                if tables.iter().any(|(name, columns)| {
                    creates
                        .get(name)
                        .is_some_and(|schema| !schema.compatible(columns))
                }) {
                    notify(
                        std::mem::take(&mut create_waiters),
                        execute(merged_creates(std::mem::take(&mut creates))).await,
                    );
                }
                for (name, columns) in tables {
                    match creates.entry(name) {
                        Entry::Vacant(entry) => {
                            entry.insert(LogicalTableSchema::new(columns));
                        }
                        Entry::Occupied(mut entry) => entry.get_mut().merge(columns),
                    }
                }
                create_waiters.push(response);
            }
            SchemaChange::Alter(tables) => {
                for (name, columns) in tables {
                    alters.entry(name).or_default().extend(columns);
                }
                alter_waiters.push(response);
            }
        }
    }
    if !create_waiters.is_empty() {
        notify(create_waiters, execute(merged_creates(creates)).await);
    }
    if !alter_waiters.is_empty() {
        for columns in alters.values_mut() {
            let mut seen = HashSet::new();
            columns.retain(|name| seen.insert(name.clone()));
        }
        notify(
            alter_waiters,
            execute(SchemaChange::Alter(alters.into_iter().collect())).await,
        );
    }
}

fn merged_creates(tables: HashMap<String, LogicalTableSchema>) -> SchemaChange {
    SchemaChange::Create(
        tables
            .into_iter()
            .map(|(name, schema)| (name, schema.columns))
            .collect(),
    )
}

/// Keeps the first request's column order and appends new tags in arrival order.
struct LogicalTableSchema {
    columns: Vec<ColumnSchema>,
    positions: HashMap<String, usize>,
    non_tags: Vec<usize>,
}

impl LogicalTableSchema {
    fn new(columns: Vec<ColumnSchema>) -> Self {
        let mut positions = HashMap::with_capacity(columns.len());
        let mut non_tags = Vec::new();
        for (idx, column) in columns.iter().enumerate() {
            positions.insert(column.column_name.clone(), idx);
            if column.semantic_type != SemanticType::Tag as i32 {
                non_tags.push(idx);
            }
        }
        Self {
            columns,
            positions,
            non_tags,
        }
    }

    // Keep conflicting column definitions in separate executions. The caller
    // reconciles with the actual catalog schema after CREATE IF NOT EXISTS.
    fn compatible(&self, columns: &[ColumnSchema]) -> bool {
        self.non_tags
            .iter()
            .map(|&idx| &self.columns[idx])
            .eq(columns
                .iter()
                .filter(|col| col.semantic_type != SemanticType::Tag as i32))
            && columns.iter().all(|column| {
                self.positions
                    .get(&column.column_name)
                    .is_none_or(|&idx| self.columns[idx] == *column)
            })
    }

    fn merge(&mut self, columns: Vec<ColumnSchema>) {
        for column in columns {
            if !self.positions.contains_key(&column.column_name) {
                self.positions
                    .insert(column.column_name.clone(), self.columns.len());
                self.columns.push(column);
            }
        }
    }
}

fn notify<E>(waiters: Vec<ResponseSender<E>>, result: Result<(), E>) {
    let result = result.map_err(Arc::new);
    for waiter in waiters {
        let _ = waiter.send(result.clone());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn columns(tag: &str) -> Vec<ColumnSchema> {
        [
            ("greptime_timestamp", SemanticType::Timestamp),
            ("greptime_value", SemanticType::Field),
            (tag, SemanticType::Tag),
        ]
        .into_iter()
        .map(|(name, semantic_type)| ColumnSchema {
            column_name: name.into(),
            semantic_type: semantic_type as i32,
            ..Default::default()
        })
        .collect()
    }

    #[test]
    fn test_merge_only_compatible_tags() {
        let mut schema = LogicalTableSchema::new(columns("host"));
        let zone = columns("zone");
        assert!(schema.compatible(&zone));
        schema.merge(zone);
        schema.merge(columns("host"));
        let mut expected = columns("host");
        expected.push(columns("zone").pop().unwrap());
        assert_eq!(expected, schema.columns);

        let mut different_field = columns("host");
        different_field[1].column_name = "other_value".into();
        assert!(!schema.compatible(&different_field));
        assert!(!schema.compatible(&columns("greptime_value")));
    }
}
