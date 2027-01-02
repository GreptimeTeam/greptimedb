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

//! Resolve remote columns before submitting a relational table DDL.
use crate::error::{InvalidRemoteTableSnafu, InvalidSqlSnafu, MissingRemoteSchemaSnafu, Result};
use common_error::ext::{BoxedError, PlainError};
use common_error::status_code::StatusCode;
use common_relational::{RemoteTable, TargetError};
use datatypes::prelude::ConcreteDataType;
use snafu::{OptionExt, ensure};
use std::collections::{HashMap, HashSet};
use std::time::Duration;

pub(crate) mod mysql;
mod postgres;

/// Connect + handshake timeout for `CREATE EXTERNAL TABLE`; a silently
/// dropping host would otherwise hang the DDL until the OS timeout.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const QUERY_TIMEOUT: Duration = Duration::from_secs(10);

/// A remote column already mapped to a GreptimeDB [`ConcreteDataType`].
#[derive(Debug, Clone, PartialEq)]
pub struct RelationalColumn {
    pub name: String,
    pub data_type: ConcreteDataType,
}

fn box_timeout_error(what: &str, timeout: Duration) -> BoxedError {
    BoxedError::new(PlainError::new(
        format!("{what} timed out after {timeout:?}"),
        StatusCode::DeadlineExceeded,
    ))
}

/// Retain per-column failures until the user projection is known.
pub(crate) struct RemoteColumn {
    pub name: String,
    pub data_type: Result<ConcreteDataType>,
}

impl From<mysql::MySqlColumn> for RemoteColumn {
    fn from(col: mysql::MySqlColumn) -> Self {
        Self {
            name: col.name,
            data_type: mysql::map_mysql_column_type(&col.column_type),
        }
    }
}

pub(crate) async fn resolve_columns(
    connection: &str,
    remote_table: &str,
    declared: Option<&[datatypes::schema::ColumnSchema]>,
    access: &common_datasource::object_store::RemoteStorageAccess,
) -> Result<Vec<RelationalColumn>> {
    let target = RemoteTable::parse(connection, remote_table).map_err(|err| match err {
        TargetError::InvalidTable => InvalidRemoteTableSnafu {
            remote_table: remote_table.to_string(),
        }
        .build(),
        TargetError::MissingDatabase => MissingRemoteSchemaSnafu {
            remote_table: remote_table.to_string(),
        }
        .build(),
        TargetError::InvalidConnection => InvalidSqlSnafu {
            err_msg: "Invalid relational connection URI or unsupported protocol".to_string(),
        }
        .build(),
        TargetError::InvalidPostgresName => InvalidSqlSnafu {
            err_msg: "PostgreSQL remote_table requires unquoted schema.table".to_string(),
        }
        .build(),
        TargetError::UnsupportedOptions => InvalidSqlSnafu {
            err_msg: "PostgreSQL requires explicit ?sslmode=disable because TLS is unsupported"
                .to_string(),
        }
        .build(),
    })?;
    let raw = match target {
        RemoteTable::MySql {
            database, table, ..
        } => mysql::fetch_mysql_columns(connection, remote_table, &database, &table)
            .await?
            .into_iter()
            .map(Into::into)
            .collect(),
        RemoteTable::PostgreSql { schema, table, .. } => {
            postgres::fetch_columns(connection, &schema, &table, access).await?
        }
    };
    select_columns(raw, declared)
}

pub(crate) fn select_columns(
    raw: Vec<RemoteColumn>,
    declared: Option<&[datatypes::schema::ColumnSchema]>,
) -> Result<Vec<RelationalColumn>> {
    let Some(columns) = declared else {
        return raw
            .into_iter()
            .map(|col| {
                Ok(RelationalColumn {
                    name: col.name,
                    data_type: col.data_type?,
                })
            })
            .collect();
    };
    ensure!(
        !columns.is_empty(),
        InvalidSqlSnafu {
            err_msg: "Empty column list"
        }
    );
    let mut by_name = raw
        .into_iter()
        .map(|c| (c.name, c.data_type))
        .collect::<HashMap<_, _>>();
    let mut seen = HashSet::new();
    columns.iter().map(|col|{
        ensure!(seen.insert(&col.name),InvalidSqlSnafu{err_msg:format!("Duplicate column `{}`",col.name)});
        let data_type=by_name.remove(&col.name).with_context(||InvalidSqlSnafu{
            err_msg:format!("column `{}` is not found in the remote table",col.name)
        })??;
        ensure!(col.data_type==data_type,InvalidSqlSnafu{err_msg:format!(
            "column `{}` has type {}, but the remote column has type {}; relational external tables require an exact type match",col.name,col.data_type,data_type)});
        Ok(RelationalColumn{name:col.name.clone(),data_type})
    }).collect()
}
