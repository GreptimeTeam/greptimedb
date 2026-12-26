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

//! PostgreSQL catalog access for CREATE EXTERNAL TABLE.
use common_error::ext::{BoxedError, PlainError};
use common_error::status_code::StatusCode;
use datatypes::prelude::ConcreteDataType;
use snafu::{IntoError, ResultExt, ensure};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_postgres::config::Host;
use tokio_postgres::{Config, NoTls, Row};

use super::{CONNECT_TIMEOUT, QUERY_TIMEOUT, RemoteColumn, box_timeout_error};
use crate::error::{
    ConnectRemoteSnafu, FetchMetadataSnafu, NotSupportedSnafu, RemotePermissionDeniedSnafu,
    RemoteTableNotFoundSnafu, Result,
};

const COLUMNS: &str = r#"
SELECT a.attname, a.atttypid, pg_catalog.format_type(a.atttypid,a.atttypmod),
       pg_catalog.has_schema_privilege(n.oid,'USAGE'),
       pg_catalog.has_column_privilege(c.oid,a.attnum,'SELECT')
FROM pg_catalog.pg_namespace n
JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid
JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid
WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind IN ('r','p')
  AND a.attnum > 0 AND NOT a.attisdropped
ORDER BY a.attnum
"#;

fn failure(message: &str) -> BoxedError {
    BoxedError::new(PlainError::new(message.to_string(), StatusCode::Internal))
}

pub(super) async fn fetch_columns(
    uri: &str,
    schema: &str,
    table: &str,
    access: &common_datasource::object_store::RemoteStorageAccess,
) -> Result<Vec<RemoteColumn>> {
    let remote_table = format!("{schema}.{table}");
    // Use the same driver parser as RemoteTable. Connect directly to a resolved
    // socket address so authentication cannot trigger a second DNS lookup.
    let connect = async {
        let config = uri
            .parse::<Config>()
            .map_err(|_| failure("Invalid PostgreSQL configuration"))?;
        let [Host::Tcp(host)] = config.get_hosts() else {
            return Err(failure("Expected one PostgreSQL TCP host"));
        };
        let port = config.get_ports().first().copied().unwrap_or(5432);
        let normalized = match host.parse::<std::net::Ipv6Addr>() {
            Ok(ip) => url::Host::Ipv6(ip),
            Err(_) => url::Host::parse(host).map_err(|_| failure("Invalid PostgreSQL host"))?,
        };
        if !access.allows_host(&normalized, port) {
            return Err(failure(
                "PostgreSQL host is not in query.remote_allowed_hosts",
            ));
        }
        let host = match normalized {
            url::Host::Domain(name) => name,
            url::Host::Ipv4(ip) => ip.to_string(),
            url::Host::Ipv6(ip) => ip.to_string(),
        };
        let addresses = tokio::net::lookup_host((host.as_str(), port))
            .await
            .map_err(|_| failure("PostgreSQL DNS resolution failed"))?
            .collect::<Vec<_>>();
        let socket = TcpStream::connect(addresses.as_slice())
            .await
            .map_err(|_| failure("PostgreSQL TCP connection failed"))?;
        config
            .connect_raw(socket, NoTls)
            .await
            .map_err(|_| failure("PostgreSQL handshake or authentication failed"))
    };
    let (client, driver) = timeout(CONNECT_TIMEOUT, connect)
        .await
        .map_err(|_| box_timeout_error("connecting to PostgreSQL", CONNECT_TIMEOUT))
        .and_then(|result| result)
        .context(ConnectRemoteSnafu {
            redacted_connection: "PostgreSQL".to_string(),
        })?;

    // Poll both futures in this request. Cancellation or timeout drops the
    // driver and socket together, without leaving a detached task behind.
    let query = async {
        let params: [&(dyn tokio_postgres::types::ToSql + Sync); 2] = [&schema, &table];
        tokio::select! {
            rows=client.query(COLUMNS,&params)=>rows,
            _=driver=>return Err(failure("PostgreSQL connection closed during catalog query")).context(FetchMetadataSnafu{remote_table:remote_table.clone()}),
        }.map_err(|err| {
            if err.code()==Some(&tokio_postgres::error::SqlState::INSUFFICIENT_PRIVILEGE) {
                RemotePermissionDeniedSnafu.build()
            } else {
                FetchMetadataSnafu{remote_table:remote_table.clone()}.into_error(failure("PostgreSQL catalog query failed"))
            }
        })
    };
    let rows = timeout(QUERY_TIMEOUT, query)
        .await
        .map_err(|_| box_timeout_error("querying PostgreSQL catalog", QUERY_TIMEOUT))
        .context(FetchMetadataSnafu {
            remote_table: remote_table.clone(),
        })??;
    ensure!(
        !rows.is_empty(),
        RemoteTableNotFoundSnafu {
            table: format!(
                "{remote_table} (expected a regular or partitioned table with visible columns)"
            )
        }
    );
    rows.iter().map(|row| decode(row, &remote_table)).collect()
}

fn decode(row: &Row, remote_table: &str) -> Result<RemoteColumn> {
    let bad_row = |_: tokio_postgres::Error| {
        FetchMetadataSnafu {
            remote_table: remote_table.to_string(),
        }
        .into_error(failure("Invalid PostgreSQL catalog row"))
    };
    let schema_ok: bool = row.try_get(3).map_err(bad_row)?;
    ensure!(schema_ok, RemotePermissionDeniedSnafu);
    let name: String = row.try_get(0).map_err(bad_row)?;
    let readable: bool = row.try_get(4).map_err(bad_row)?;
    let oid: u32 = row.try_get(1).map_err(bad_row)?;
    let native: String = row.try_get(2).map_err(bad_row)?;
    let data_type = if readable {
        map_type(oid, &name, &native)
    } else {
        RemotePermissionDeniedSnafu.fail()
    };
    Ok(RemoteColumn { name, data_type })
}

fn map_type(oid: u32, name: &str, native: &str) -> Result<ConcreteDataType> {
    // Only built-in OIDs. A domain or enum can have the same display name.
    Ok(match oid {
        16 => ConcreteDataType::boolean_datatype(),
        21 => ConcreteDataType::int16_datatype(),
        23 => ConcreteDataType::int32_datatype(),
        20 => ConcreteDataType::int64_datatype(),
        700 => ConcreteDataType::float32_datatype(),
        701 => ConcreteDataType::float64_datatype(),
        25 | 1043 => ConcreteDataType::string_datatype(),
        _ => {
            return NotSupportedSnafu {
                feat: format!("PostgreSQL column `{name}` with type {native}"),
            }
            .fail();
        }
    })
}

#[cfg(test)]
mod tests {
    use super::super::select_columns;
    use super::*;
    use datatypes::schema::ColumnSchema;

    #[tokio::test]
    #[ignore = "requires GREPTIME_TEST_POSTGRES_URI with read access to pg_catalog"]
    async fn real_catalog_projection() {
        let uri = std::env::var("GREPTIME_TEST_POSTGRES_URI").unwrap();
        let access = common_datasource::object_store::RemoteStorageAccess::unrestricted();
        let declared = [
            ColumnSchema::new("attnotnull", ConcreteDataType::boolean_datatype(), true),
            ColumnSchema::new("attnum", ConcreteDataType::int16_datatype(), true),
        ];
        let selected = super::super::resolve_columns(
            &uri,
            "pg_catalog.pg_attribute",
            Some(&declared),
            &access,
        )
        .await
        .unwrap();
        assert_eq!(selected[0].name, "attnotnull");
        assert_eq!(selected[1].name, "attnum");
        // pg_attribute also contains unsupported oid and name columns.
        assert!(
            super::super::resolve_columns(&uri, "pg_catalog.pg_attribute", None, &access)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn allowlist_precedes_dns_and_errors_hide_credentials() {
        let access = common_datasource::object_store::RemoteStorageAccess::new(
            &["allowed.invalid:5432".into()],
            false,
        )
        .unwrap();
        let err = super::super::resolve_columns(
            "postgres://reader:s%40fe@allowed.invalid:5433/db",
            "sales.orders",
            None,
            &access,
        )
        .await
        .unwrap_err();
        let detail = format!("{err:?}");
        assert!(detail.contains("remote_allowed_hosts"));
        assert!(
            !detail.contains("s%40fe")
                && !detail.contains("s@fe")
                && !detail.contains("postgres://")
        );
    }

    #[test]
    fn builtin_types_only() {
        for (oid, expected) in [
            (16, ConcreteDataType::boolean_datatype()),
            (21, ConcreteDataType::int16_datatype()),
            (23, ConcreteDataType::int32_datatype()),
            (20, ConcreteDataType::int64_datatype()),
            (700, ConcreteDataType::float32_datatype()),
            (701, ConcreteDataType::float64_datatype()),
            (25, ConcreteDataType::string_datatype()),
            (1043, ConcreteDataType::string_datatype()),
        ] {
            assert_eq!(map_type(oid, "x", "unused").unwrap(), expected);
        }
        for oid in [1009, 1700, 1082, 1083, 1114, 1184, 16384] {
            assert!(map_type(oid, "x", "text").is_err());
        }
    }

    #[test]
    fn projection_controls_permissions_and_types() {
        let raw = || {
            vec![
                RemoteColumn {
                    name: "id".into(),
                    data_type: map_type(20, "id", "bigint"),
                },
                RemoteColumn {
                    name: "tags".into(),
                    data_type: map_type(1009, "tags", "text[]"),
                },
                RemoteColumn {
                    name: "Name".into(),
                    data_type: map_type(25, "Name", "text"),
                },
                RemoteColumn {
                    name: "hidden".into(),
                    data_type: RemotePermissionDeniedSnafu.fail(),
                },
            ]
        };
        let string =
            |name: &str| ColumnSchema::new(name, ConcreteDataType::string_datatype(), true);
        let declared = [
            string("Name"),
            ColumnSchema::new("id", ConcreteDataType::int64_datatype(), true),
        ];
        let selected = select_columns(raw(), Some(&declared)).unwrap();
        assert_eq!(selected[0].name, "Name");
        assert_eq!(selected[1].name, "id");
        assert!(
            select_columns(raw(), None)
                .unwrap_err()
                .to_string()
                .contains("tags")
        );
        for name in ["tags", "hidden", "id", "name"] {
            assert!(select_columns(raw(), Some(&[string(name)])).is_err());
        }
        assert!(select_columns(raw(), Some(&[string("Name"), string("Name")])).is_err());
    }

    #[test]
    fn exact_types_and_diagnostics() {
        use crate::error::Error;
        let raw = || {
            vec![
                RemoteColumn {
                    name: "N".into(),
                    data_type: map_type(23, "N", "integer"),
                },
                RemoteColumn {
                    name: "id".into(),
                    data_type: map_type(20, "id", "bigint"),
                },
            ]
        };
        let all = select_columns(raw(), None).unwrap();
        assert_eq!(
            all.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
            ["N", "id"]
        );
        assert!(select_columns(raw(), Some(&[])).is_err());
        for (name, ty, local, remote) in [
            ("N", ConcreteDataType::int64_datatype(), "Int64", "Int32"),
            ("id", ConcreteDataType::int32_datatype(), "Int32", "Int64"),
        ] {
            let decl = [ColumnSchema::new(name, ty, true)];
            let err = select_columns(raw(), Some(&decl)).unwrap_err();
            let Error::InvalidSql { err_msg, .. } = err else {
                panic!("expected type mismatch")
            };
            assert!(err_msg.contains(name) && err_msg.contains(local) && err_msg.contains(remote));
        }
        let denied = || {
            vec![RemoteColumn {
                name: "private".into(),
                data_type: RemotePermissionDeniedSnafu.fail(),
            }]
        };
        let decl = [ColumnSchema::new(
            "private",
            ConcreteDataType::binary_datatype(),
            true,
        )];
        for projection in [None, Some(decl.as_slice())] {
            let err = select_columns(denied(), projection).unwrap_err();
            assert!(matches!(err, Error::RemotePermissionDenied { .. }));
            assert!(!err.to_string().contains("private"));
        }
    }

    // A loopback peer stalls at a controlled protocol boundary. No external
    // service, polling sleeps or wall-clock ten-second waits are needed.
    async fn stalled_request(after_auth: bool, cancel: bool) {
        use crate::error::Error;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;
        use tokio::time::{Duration, advance, pause};

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let request = tokio::spawn(async move {
            let access = common_datasource::object_store::RemoteStorageAccess::unrestricted();
            let uri = format!("postgres://reader:s%40fe@{addr}/db?sslmode=disable");
            super::super::resolve_columns(&uri, "sales.orders", None, &access).await
        });
        let (mut socket, _) = listener.accept().await.unwrap();
        let len = socket.read_u32().await.unwrap();
        assert!((8..=10000).contains(&len));
        let mut startup = vec![0; len as usize - 4];
        socket.read_exact(&mut startup).await.unwrap();
        assert!(startup.starts_with(&[0, 3, 0, 0]));
        if after_auth {
            // AuthenticationOk, BackendKeyData, ReadyForQuery (idle).
            socket
                .write_all(b"R\0\0\0\x08\0\0\0\0K\0\0\0\x0c\0\0\0\x01\0\0\0\x02Z\0\0\0\x05I")
                .await
                .unwrap();
            // Consume the extended-protocol prepare through Sync.
            loop {
                let tag = socket.read_u8().await.unwrap();
                let len = socket.read_u32().await.unwrap();
                assert!((4..=65536).contains(&len));
                let mut payload = vec![0; len as usize - 4];
                socket.read_exact(&mut payload).await.unwrap();
                if tag == b'P' {
                    let sql = String::from_utf8_lossy(&payload);
                    assert!(sql.contains("pg_catalog.pg_attribute"));
                    assert!(sql.contains("$1") && sql.contains("$2"));
                    assert!(!sql.contains("sales.orders"));
                }
                if tag == b'S' {
                    break;
                }
            }
        }
        if cancel {
            request.abort();
            assert!(request.await.unwrap_err().is_cancelled());
        } else {
            pause();
            advance(CONNECT_TIMEOUT + QUERY_TIMEOUT).await;
            let err = request.await.unwrap().unwrap_err();
            let detail = format!("{err:?}");
            assert!(detail.contains("timed out"));
            assert!(!detail.contains("s%40fe") && !detail.contains("s@fe"));
            if after_auth {
                assert!(matches!(err, Error::FetchMetadata { .. }));
            } else {
                assert!(matches!(err, Error::ConnectRemote { .. }));
            }
            tokio::time::resume();
        }
        let mut remaining = Vec::new();
        timeout(Duration::from_secs(2), socket.read_to_end(&mut remaining))
            .await
            .expect("socket still open after DDL ended")
            .unwrap();
    }

    #[tokio::test]
    async fn connection_and_catalog_timeouts_close_socket() {
        for authenticated in [false, true] {
            timeout(
                std::time::Duration::from_secs(60),
                stalled_request(authenticated, false),
            )
            .await
            .unwrap();
        }
    }

    #[tokio::test]
    async fn cancellation_closes_handshake_and_query_sockets() {
        for authenticated in [false, true] {
            timeout(
                std::time::Duration::from_secs(5),
                stalled_request(authenticated, true),
            )
            .await
            .unwrap();
        }
    }
}
