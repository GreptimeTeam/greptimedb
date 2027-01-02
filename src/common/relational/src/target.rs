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

use tokio_postgres::config::Host;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RemoteTable {
    #[non_exhaustive]
    MySql { database: String, table: String },
    #[non_exhaustive]
    PostgreSql {
        database: String,
        schema: String,
        table: String,
    },
}

/// Never retain a driver error or a DSN in a target error.
#[derive(Debug, PartialEq, Eq)]
pub enum TargetError {
    InvalidConnection,
    MissingDatabase,
    InvalidTable,
    InvalidPostgresName,
    UnsupportedOptions,
}

impl RemoteTable {
    pub fn parse(connection: &str, remote_table: &str) -> Result<Self, TargetError> {
        match connection.split_once("://") {
            Some((scheme, _)) if scheme.eq_ignore_ascii_case("mysql") => {
                parse_mysql(connection, remote_table)
            }
            Some(("postgres" | "postgresql", _)) => parse_postgres(connection, remote_table),
            _ => Err(TargetError::InvalidConnection),
        }
    }
}

fn parse_mysql(connection: &str, name: &str) -> Result<RemoteTable, TargetError> {
    let (prefix, table) = name.rsplit_once('.').unwrap_or(("", name));
    if table.is_empty() {
        return Err(TargetError::InvalidTable);
    }
    let opts =
        mysql_async::Opts::from_url(connection).map_err(|_| TargetError::InvalidConnection)?;
    let database = if prefix.is_empty() {
        opts.db_name()
            .filter(|db| !db.is_empty())
            .ok_or(TargetError::MissingDatabase)?
    } else {
        prefix
    };
    Ok(RemoteTable::MySql {
        database: database.into(),
        table: table.into(),
    })
}

fn identifier(name: &str) -> bool {
    matches!(
        name.as_bytes().first(),
        Some(b'a'..=b'z' | b'A'..=b'Z' | b'_')
    ) && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

fn parse_postgres(connection: &str, name: &str) -> Result<RemoteTable, TargetError> {
    let (schema, table) = name
        .split_once('.')
        .filter(|(s, t)| identifier(s) && identifier(t))
        .ok_or(TargetError::InvalidPostgresName)?;
    // Disallow query overrides (including hostaddr, dbname and passwords).
    if connection.contains('#')
        || connection
            .split_once('?')
            .is_none_or(|(_, q)| q != "sslmode=disable")
    {
        return Err(TargetError::UnsupportedOptions);
    }
    let authority = connection
        .split_once("://")
        .ok_or(TargetError::InvalidConnection)?
        .1
        .split('/')
        .next()
        .unwrap_or_default();
    if authority
        .rsplit('@')
        .next()
        .is_none_or(|host| host.is_empty() || host.starts_with(':'))
    {
        return Err(TargetError::InvalidConnection);
    }
    let cfg = connection
        .parse::<tokio_postgres::Config>()
        .map_err(|_| TargetError::InvalidConnection)?;
    // Avoid defaulting to the OS user of the frontend handling the DDL.
    if cfg.get_user().is_none_or(str::is_empty) {
        return Err(TargetError::InvalidConnection);
    }
    if !matches!(cfg.get_hosts(), [Host::Tcp(h)] if !h.is_empty() && !h.contains([',','/']) && !h.contains(char::from(0)))
    {
        return Err(TargetError::InvalidConnection);
    }
    let database = cfg
        .get_dbname()
        .filter(|db| !db.is_empty() && !db.contains(['/', char::from(0)]))
        .ok_or(TargetError::MissingDatabase)?;
    Ok(RemoteTable::PostgreSql {
        database: database.into(),
        schema: schema.to_ascii_lowercase(),
        table: table.to_ascii_lowercase(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mysql_qualification() {
        for (name, db) in [("T", "defaultdb"), (".T", "defaultdb"), ("A.B.T", "A.B")] {
            assert_eq!(
                RemoteTable::parse("mysql://u@host/defaultdb", name).unwrap(),
                RemoteTable::MySql {
                    database: db.into(),
                    table: "T".into()
                }
            );
        }
        assert!(RemoteTable::parse("mysql://u@host", "db.T").is_ok());
        assert_eq!(
            RemoteTable::parse("mysql://u@host", "T"),
            Err(TargetError::MissingDatabase)
        );
        assert!(RemoteTable::parse("mysql://u@host/db", "db.").is_err());
    }

    #[test]
    fn postgres_identity() {
        for scheme in ["postgres", "postgresql"] {
            let uri = format!("{scheme}://reader@host/biz%20db?sslmode=disable");
            assert_eq!(
                RemoteTable::parse(&uri, "Sales.T_1").unwrap(),
                RemoteTable::PostgreSql {
                    database: "biz db".into(),
                    schema: "sales".into(),
                    table: "t_1".into()
                }
            );
            for name in ["T", ".T", "s.", "a.b.c", "1s.t", "s.-t", "s.é", "s.\"T\""] {
                assert!(RemoteTable::parse(&uri, name).is_err());
            }
        }
        for uri in [
            "other://u@h/db",
            "postgres://u@h?sslmode=disable",
            "postgres:///db?sslmode=disable",
            "postgres://host/db?sslmode=disable",
            "postgresql://@host/db?sslmode=disable",
            "postgres://:secret@host/db?sslmode=disable",
            "postgres://u@a,b/db?sslmode=disable",
            "postgres://a/db?host=b",
            "postgres://a/db?sslmode=require",
        ] {
            assert!(RemoteTable::parse(uri, "s.t").is_err());
        }
    }

    #[test]
    fn same_qualified_name_has_driver_specific_meaning() {
        let mysql = "mysql://reader@host/business";
        let pg = "postgresql://reader@host/business?sslmode=disable";
        assert_eq!(
            RemoteTable::parse(mysql, "Sales.Orders").unwrap(),
            RemoteTable::MySql {
                database: "Sales".into(),
                table: "Orders".into()
            }
        );
        assert_eq!(
            RemoteTable::parse(pg, "Sales.Orders").unwrap(),
            RemoteTable::PostgreSql {
                database: "business".into(),
                schema: "sales".into(),
                table: "orders".into()
            }
        );
        assert_eq!(
            mysql_async::Opts::from_url(mysql).unwrap().db_name(),
            Some("business")
        );
        for uri in [
            "postgres://reader@[::1]:5433/biz%20ops?sslmode=disable",
            "postgresql://reader@localhost/Business?sslmode=disable",
        ] {
            let RemoteTable::PostgreSql { database, .. } = RemoteTable::parse(uri, "s.t").unwrap()
            else {
                unreachable!()
            };
            let cfg = uri.parse::<tokio_postgres::Config>().unwrap();
            assert_eq!(cfg.get_dbname(), Some(database.as_str()));
        }
    }

    #[test]
    fn reject_ambiguous_or_unsafe_targets_without_echoing_credentials() {
        assert_eq!(
            RemoteTable::parse("postgres://reader@host/db", "s.t"),
            Err(TargetError::UnsupportedOptions)
        );
        for tail in [
            "?sslmode=disable",
            ":5432/db?sslmode=disable",
            "h:bad/db?sslmode=disable",
            "h/db/other?sslmode=disable",
            "a,b/db?sslmode=disable",
            "h/db?dbname=other",
            "h/db?hostaddr=127.0.0.1",
            "h/db?password=s%40fe",
            "h/db?sslmode=verify-full",
            "h/db?sslmode=disable&sslmode=require",
            "h/db#fragment",
        ] {
            let uri = format!("postgres://reader:s%40fe@{tail}");
            let err = RemoteTable::parse(&uri, "s.t").unwrap_err();
            let diagnostic = format!("{err:?}");
            assert!(
                !diagnostic.contains("s%40fe")
                    && !diagnostic.contains("s@fe")
                    && !diagnostic.contains("postgres://")
            );
        }
        for name in [
            " sales.orders",
            "sales.orders ",
            "sales.o-rders",
            "sales.1orders",
            "sales.orders;",
            "sales.`orders`",
        ] {
            assert_eq!(
                RemoteTable::parse("postgres://reader@host/db?sslmode=disable", name),
                Err(TargetError::InvalidPostgresName)
            );
        }
    }
}
