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

use std::time::Duration;

use common_base::secrets::{ExposeSecret, SecretString};
use common_catalog::consts::DEFAULT_SCHEMA_NAME;
use common_telemetry::info;
use object_store::util::{join_path, normalize_path};
use servers::http::GreptimeQueryOutput;
use snafu::ResultExt;
use url::Url;

use crate::common::ObjectStoreConfig;
use crate::data::export_v2::error::{DatabaseSnafu, InvalidUriSnafu, Result, UrlParseSnafu};
use crate::data::export_v2::manifest::{DataFormat, TimeRange};
use crate::data::path::data_dir_for_schema_chunk;
use crate::data::snapshot_storage::StorageScheme;
use crate::data::sql::{escape_sql_identifier, escape_sql_literal};
use crate::database::DatabaseClient;

pub(crate) struct CopyOptions {
    pub(crate) format: DataFormat,
    pub(crate) time_range: TimeRange,
    pub(crate) parallelism: usize,
    pub(crate) packed: bool,
}

pub(crate) struct CopyTarget {
    pub(crate) location: String,
    pub(crate) connection: String,
    secrets: Vec<Option<String>>,
}

pub(crate) struct CopySource {
    pub(crate) location: String,
    pub(crate) connection: String,
    secrets: Vec<Option<String>>,
}

impl CopyTarget {
    fn mask_sql(&self, sql: &str) -> String {
        mask_secrets(sql, &self.secrets)
    }
}

impl CopySource {
    fn mask_sql(&self, sql: &str) -> String {
        mask_secrets(sql, &self.secrets)
    }
}

pub(crate) fn build_copy_target(
    snapshot_uri: &str,
    storage: &ObjectStoreConfig,
    schema: &str,
    chunk_id: u32,
) -> Result<CopyTarget> {
    let location = build_copy_location(snapshot_uri, storage, schema, chunk_id)?;
    Ok(CopyTarget {
        location: location.location,
        connection: location.connection,
        secrets: location.secrets,
    })
}

pub(crate) fn build_copy_source(
    snapshot_uri: &str,
    storage: &ObjectStoreConfig,
    schema: &str,
    chunk_id: u32,
) -> Result<CopySource> {
    let location = build_copy_location(snapshot_uri, storage, schema, chunk_id)?;
    Ok(CopySource {
        location: location.location,
        connection: location.connection,
        secrets: location.secrets,
    })
}

struct CopyLocation {
    location: String,
    connection: String,
    secrets: Vec<Option<String>>,
}

fn build_copy_location(
    snapshot_uri: &str,
    storage: &ObjectStoreConfig,
    schema: &str,
    chunk_id: u32,
) -> Result<CopyLocation> {
    let url = Url::parse(snapshot_uri).context(UrlParseSnafu)?;
    let scheme = StorageScheme::from_uri(snapshot_uri)?;
    let suffix = data_dir_for_schema_chunk(schema, chunk_id);

    match scheme {
        StorageScheme::File => {
            let root = url.to_file_path().map_err(|_| {
                InvalidUriSnafu {
                    uri: snapshot_uri,
                    reason: "file:// URI must use an absolute path like file:///tmp/backup",
                }
                .build()
            })?;
            let location = normalize_path(&format!("{}/{}", root.to_string_lossy(), suffix));
            Ok(CopyLocation {
                location,
                connection: String::new(),
                secrets: Vec::new(),
            })
        }
        StorageScheme::S3 => {
            let (bucket, root) = extract_bucket_root(&url, snapshot_uri)?;
            let location = format!("s3://{}/{}", bucket, join_root(&root, &suffix));
            let (connection, secrets) = build_s3_connection(storage);
            Ok(CopyLocation {
                location,
                connection,
                secrets,
            })
        }
        StorageScheme::Oss => {
            let (bucket, root) = extract_bucket_root(&url, snapshot_uri)?;
            let location = format!("oss://{}/{}", bucket, join_root(&root, &suffix));
            let (connection, secrets) = build_oss_connection(storage);
            Ok(CopyLocation {
                location,
                connection,
                secrets,
            })
        }
        StorageScheme::Gcs => {
            let (bucket, root) = extract_bucket_root(&url, snapshot_uri)?;
            let location = format!("gcs://{}/{}", bucket, join_root(&root, &suffix));
            let (connection, secrets) = build_gcs_connection(storage, snapshot_uri)?;
            Ok(CopyLocation {
                location,
                connection,
                secrets,
            })
        }
        StorageScheme::Azblob => {
            let (bucket, root) = extract_bucket_root(&url, snapshot_uri)?;
            let location = format!("azblob://{}/{}", bucket, join_root(&root, &suffix));
            let (connection, secrets) = build_azblob_connection(storage);
            Ok(CopyLocation {
                location,
                connection,
                secrets,
            })
        }
    }
}

/// What one `COPY ... TO` request reported.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct CopyDatabaseOutput {
    pub(crate) rows: u64,
    pub(crate) server_time: Duration,
    /// Hostname of the server that ran the COPY, if it reported one.
    pub(crate) host: Option<String>,
}

pub(super) async fn execute_copy_database(
    database_client: &DatabaseClient,
    catalog: &str,
    schema: &str,
    target: &CopyTarget,
    options: &CopyOptions,
) -> Result<CopyDatabaseOutput> {
    let with_options = build_with_options(options);
    let sql = format!(
        r#"COPY DATABASE "{}"."{}" TO '{}' WITH ({}){};"#,
        escape_sql_identifier(catalog),
        escape_sql_identifier(schema),
        escape_sql_literal(&target.location),
        with_options,
        target.connection
    );
    execute_copy_to(database_client, target, &sql).await
}

/// Exports one table into the file that `COPY DATABASE` writes for it.
pub(crate) async fn execute_copy_table(
    database_client: &DatabaseClient,
    catalog: &str,
    schema: &str,
    table: &str,
    file_name: &str,
    target: &CopyTarget,
    options: &CopyOptions,
) -> Result<CopyDatabaseOutput> {
    let sql = format!(
        r#"COPY "{}"."{}"."{}" TO '{}{}' WITH ({}){};"#,
        escape_sql_identifier(catalog),
        escape_sql_identifier(schema),
        escape_sql_identifier(table),
        escape_sql_literal(&target.location),
        escape_sql_literal(file_name),
        build_with_options(options),
        target.connection
    );
    execute_copy_to(database_client, target, &sql).await
}

/// Returns the name of the file that `COPY DATABASE` writes for a table.
pub(crate) fn table_file_name(
    snapshot_uri: &str,
    table: &str,
    format: DataFormat,
) -> Result<String> {
    let file_name = format!("{table}.{format}");
    if StorageScheme::from_uri(snapshot_uri)? == StorageScheme::File {
        return Ok(file_name);
    }
    // The server uses the encoded path of the URL as the object key.
    let mut url = Url::parse(snapshot_uri).context(UrlParseSnafu)?;
    if let Ok(mut segments) = url.path_segments_mut() {
        segments.push(&file_name);
    }
    Ok(url
        .path()
        .rsplit('/')
        .next()
        .unwrap_or_default()
        .to_string())
}

async fn execute_copy_to(
    database_client: &DatabaseClient,
    target: &CopyTarget,
    sql: &str,
) -> Result<CopyDatabaseOutput> {
    let safe_sql = target.mask_sql(sql);
    info!("Executing sql: {}", safe_sql);
    let response = database_client
        .sql_response(sql, DEFAULT_SCHEMA_NAME)
        .await
        .context(DatabaseSnafu)?;
    // Row counts are only reported, so an output without one counts as zero
    // instead of failing a COPY that already succeeded.
    let rows = response
        .body
        .output()
        .iter()
        .filter_map(|output| match output {
            GreptimeQueryOutput::AffectedRows(rows) => Some(*rows as u64),
            GreptimeQueryOutput::Records(_) => None,
        })
        .sum();
    Ok(CopyDatabaseOutput {
        rows,
        server_time: Duration::from_millis(response.body.execution_time_ms()),
        host: response.host,
    })
}

pub(crate) async fn execute_copy_database_from(
    database_client: &DatabaseClient,
    catalog: &str,
    schema: &str,
    source: &CopySource,
    format: DataFormat,
    packed: bool,
) -> Result<()> {
    let sql = format!(
        r#"COPY DATABASE "{}"."{}" FROM '{}' WITH (FORMAT='{}'{}){};"#,
        escape_sql_identifier(catalog),
        escape_sql_identifier(schema),
        escape_sql_literal(&source.location),
        format,
        if packed {
            ", metric_data_layout='packed'"
        } else {
            ""
        },
        source.connection
    );
    let safe_sql = source.mask_sql(&sql);
    info!("Executing sql: {}", safe_sql);
    database_client
        .sql_in_public(&sql)
        .await
        .context(DatabaseSnafu)?;
    Ok(())
}

fn build_with_options(options: &CopyOptions) -> String {
    let mut parts = vec![format!("FORMAT='{}'", options.format)];
    if options.packed {
        parts.push("experimental_metric_export='true'".to_string());
        parts.push("metric_data_layout='packed'".to_string());
    }
    if let Some(start) = options.time_range.start {
        parts.push(format!(
            "START_TIME='{}'",
            escape_sql_literal(&start.to_rfc3339())
        ));
    }
    if let Some(end) = options.time_range.end {
        parts.push(format!(
            "END_TIME='{}'",
            escape_sql_literal(&end.to_rfc3339())
        ));
    }
    parts.push(format!("PARALLELISM={}", options.parallelism));
    parts.join(", ")
}

fn extract_bucket_root(url: &Url, snapshot_uri: &str) -> Result<(String, String)> {
    let bucket = url.host_str().unwrap_or("").to_string();
    if bucket.is_empty() {
        return InvalidUriSnafu {
            uri: snapshot_uri,
            reason: "URI must include bucket/container in host",
        }
        .fail();
    }
    let root = url
        .path()
        .trim_start_matches('/')
        .trim_end_matches('/')
        .to_string();
    Ok((bucket, root))
}

fn join_root(root: &str, suffix: &str) -> String {
    join_path(root, suffix).trim_start_matches('/').to_string()
}

fn build_s3_connection(storage: &ObjectStoreConfig) -> (String, Vec<Option<String>>) {
    let access_key_id = expose_optional_secret(&storage.s3.s3_access_key_id);
    let secret_access_key = expose_optional_secret(&storage.s3.s3_secret_access_key);

    let mut options = Vec::new();
    if let Some(access_key_id) = &access_key_id {
        options.push(format!(
            "ACCESS_KEY_ID='{}'",
            escape_sql_literal(access_key_id)
        ));
    }
    if let Some(secret_access_key) = &secret_access_key {
        options.push(format!(
            "SECRET_ACCESS_KEY='{}'",
            escape_sql_literal(secret_access_key)
        ));
    }
    if let Some(region) = &storage.s3.s3_region {
        options.push(format!("REGION='{}'", escape_sql_literal(region)));
    }
    if let Some(endpoint) = &storage.s3.s3_endpoint {
        options.push(format!("ENDPOINT='{}'", escape_sql_literal(endpoint)));
    }

    let secrets = vec![access_key_id, secret_access_key];
    let connection = if options.is_empty() {
        String::new()
    } else {
        format!(" CONNECTION ({})", options.join(", "))
    };
    (connection, secrets)
}

fn build_oss_connection(storage: &ObjectStoreConfig) -> (String, Vec<Option<String>>) {
    let access_key_id = expose_optional_secret(&storage.oss.oss_access_key_id);
    let access_key_secret = expose_optional_secret(&storage.oss.oss_access_key_secret);

    let mut options = Vec::new();
    if let Some(access_key_id) = &access_key_id {
        options.push(format!(
            "ACCESS_KEY_ID='{}'",
            escape_sql_literal(access_key_id)
        ));
    }
    if let Some(access_key_secret) = &access_key_secret {
        options.push(format!(
            "ACCESS_KEY_SECRET='{}'",
            escape_sql_literal(access_key_secret)
        ));
    }
    if !storage.oss.oss_endpoint.is_empty() {
        options.push(format!(
            "ENDPOINT='{}'",
            escape_sql_literal(&storage.oss.oss_endpoint)
        ));
    }

    let secrets = vec![access_key_id, access_key_secret];
    let connection = if options.is_empty() {
        String::new()
    } else {
        format!(" CONNECTION ({})", options.join(", "))
    };
    (connection, secrets)
}

fn build_gcs_connection(
    storage: &ObjectStoreConfig,
    snapshot_uri: &str,
) -> Result<(String, Vec<Option<String>>)> {
    let credential_path = expose_optional_secret(&storage.gcs.gcs_credential_path);
    let credential = expose_optional_secret(&storage.gcs.gcs_credential);

    if credential.is_none() && credential_path.is_some() {
        return InvalidUriSnafu {
            uri: snapshot_uri,
            reason: "gcs_credential_path is not supported for server-side COPY; provide gcs_credential or rely on server-side ADC",
        }
        .fail();
    }

    let mut options = Vec::new();
    if let Some(credential) = &credential {
        options.push(format!("CREDENTIAL='{}'", escape_sql_literal(credential)));
    }
    if !storage.gcs.gcs_scope.is_empty() {
        options.push(format!(
            "SCOPE='{}'",
            escape_sql_literal(&storage.gcs.gcs_scope)
        ));
    }
    if !storage.gcs.gcs_endpoint.is_empty() {
        options.push(format!(
            "ENDPOINT='{}'",
            escape_sql_literal(&storage.gcs.gcs_endpoint)
        ));
    }

    let connection = if options.is_empty() {
        String::new()
    } else {
        format!(" CONNECTION ({})", options.join(", "))
    };
    let secrets = vec![credential_path, credential];
    Ok((connection, secrets))
}

fn build_azblob_connection(storage: &ObjectStoreConfig) -> (String, Vec<Option<String>>) {
    let account_name = expose_optional_secret(&storage.azblob.azblob_account_name);
    let account_key = expose_optional_secret(&storage.azblob.azblob_account_key);
    let sas_token = expose_optional_secret(&storage.azblob.azblob_sas_token);

    let mut options = Vec::new();
    if let Some(account_name) = &account_name {
        options.push(format!(
            "ACCOUNT_NAME='{}'",
            escape_sql_literal(account_name)
        ));
    }
    if let Some(account_key) = &account_key {
        options.push(format!("ACCOUNT_KEY='{}'", escape_sql_literal(account_key)));
    }
    if let Some(sas_token) = &sas_token {
        options.push(format!("SAS_TOKEN='{}'", escape_sql_literal(sas_token)));
    }
    if !storage.azblob.azblob_endpoint.is_empty() {
        options.push(format!(
            "ENDPOINT='{}'",
            escape_sql_literal(&storage.azblob.azblob_endpoint)
        ));
    }

    let secrets = vec![sas_token, account_name, account_key];
    let connection = if options.is_empty() {
        String::new()
    } else {
        format!(" CONNECTION ({})", options.join(", "))
    };
    (connection, secrets)
}

fn expose_optional_secret(secret: &Option<SecretString>) -> Option<String> {
    secret.as_ref().map(|s| s.expose_secret().to_owned())
}

fn mask_secrets(sql: &str, secrets: &[Option<String>]) -> String {
    let mut masked = sql.to_string();
    let mut secrets: Vec<_> = secrets
        .iter()
        .flatten()
        .filter(|secret| !secret.is_empty())
        .collect();
    secrets.sort_by_key(|secret| std::cmp::Reverse(secret.len()));
    for secret in secrets {
        let escaped = escape_sql_literal(secret);
        if escaped != *secret {
            masked = masked.replace(&escaped, "[REDACTED]");
        }
        masked = masked.replace(secret, "[REDACTED]");
    }
    masked
}

#[cfg(test)]
mod tests {
    use common_base::secrets::SecretString;
    use common_test_util::temp_dir::create_temp_dir;

    use super::*;
    use crate::common::{PrefixedAzblobConnection, PrefixedGcsConnection, PrefixedOssConnection};

    #[tokio::test]
    async fn test_execute_copy_database_reports_rows_and_server_time() {
        let (client, requests, server) = crate::database::tests::test_server(
            200,
            r#"{"output":[{"affectedrows":42}],"execution_time_ms":1234}"#,
        )
        .await;
        let target = CopyTarget {
            location: "/tmp/snapshot/data/public/1/".to_string(),
            connection: String::new(),
            secrets: Vec::new(),
        };
        let options = CopyOptions {
            format: DataFormat::Parquet,
            time_range: TimeRange::unbounded(),
            parallelism: 1,
            packed: false,
        };

        let output = execute_copy_database(&client, "greptime", "public", &target, &options)
            .await
            .unwrap();

        assert_eq!(
            output,
            CopyDatabaseOutput {
                rows: 42,
                server_time: Duration::from_millis(1234),
                host: None,
            }
        );
        let requests = requests.lock().unwrap().clone();
        assert_eq!(requests.len(), 1);
        assert!(requests[0].starts_with("POST /v1/sql "));
        assert!(requests[0].contains("COPY+DATABASE"));
        server.abort();
        let _ = server.await;
    }

    #[tokio::test]
    async fn test_execute_copy_table_names_the_table_and_its_file() {
        let (client, requests, server) = crate::database::tests::test_server(
            200,
            r#"{"output":[{"affectedrows":1}],"execution_time_ms":1}"#,
        )
        .await;
        let target = CopyTarget {
            location: "/tmp/it's/data/public/1/".to_string(),
            connection: String::new(),
            secrets: Vec::new(),
        };
        let options = CopyOptions {
            format: DataFormat::Csv,
            time_range: TimeRange::unbounded(),
            parallelism: 1,
            packed: false,
        };
        execute_copy_table(
            &client,
            "greptime",
            "public",
            r#"c"pu"#,
            r#"c"pu.csv"#,
            &target,
            &options,
        )
        .await
        .unwrap();

        let request = requests.lock().unwrap()[0].clone();
        let sql = url::form_urlencoded::parse(request.rsplit("\r\n").next().unwrap().as_bytes())
            .find(|(key, _)| key == "sql")
            .unwrap()
            .1
            .into_owned();
        assert_eq!(
            sql,
            r#"COPY "greptime"."public"."c""pu" TO '/tmp/it''s/data/public/1/c"pu.csv' WITH (FORMAT='csv', PARALLELISM=1);"#
        );
        server.abort();
        let _ = server.await;
    }

    #[test]
    fn test_table_file_name_is_the_one_of_copy_database() {
        let name = |uri: &str| table_file_name(uri, "a b/c?%", DataFormat::Parquet).unwrap();
        assert_eq!(name("file:///tmp/snapshot"), "a b/c?%.parquet");
        assert_eq!(name("s3://bucket/snapshot"), "a%20b%2Fc%3F%25.parquet");
    }

    #[test]
    fn test_packed_copy_options() {
        let mut options = CopyOptions {
            format: DataFormat::Parquet,
            time_range: TimeRange::unbounded(),
            parallelism: 2,
            packed: false,
        };
        assert_eq!(
            build_with_options(&options),
            "FORMAT='parquet', PARALLELISM=2"
        );
        options.packed = true;
        assert_eq!(
            build_with_options(&options),
            "FORMAT='parquet', experimental_metric_export='true', metric_data_layout='packed', PARALLELISM=2"
        );
    }

    #[test]
    fn test_build_oss_connection_includes_endpoint() {
        let storage = ObjectStoreConfig {
            oss: PrefixedOssConnection {
                oss_endpoint: "https://oss.example.com".to_string(),
                oss_access_key_id: Some(SecretString::from("key_id".to_string())),
                oss_access_key_secret: Some(SecretString::from("key_secret".to_string())),
                ..Default::default()
            },
            ..Default::default()
        };

        let (connection, _) = build_oss_connection(&storage);
        assert!(connection.contains("ENDPOINT='https://oss.example.com'"));
    }

    #[test]
    fn test_build_gcs_connection_uses_scope_and_inline_credential() {
        let storage = ObjectStoreConfig {
            gcs: PrefixedGcsConnection {
                gcs_scope: "scope-a".to_string(),
                gcs_endpoint: "https://storage.googleapis.com".to_string(),
                gcs_credential: Some(SecretString::from("credential-json".to_string())),
                ..Default::default()
            },
            ..Default::default()
        };

        let (connection, _) = build_gcs_connection(&storage, "gcs://bucket/root").unwrap();
        assert!(connection.contains("CREDENTIAL='credential-json'"));
        assert!(connection.contains("SCOPE='scope-a'"));
        assert!(connection.contains("ENDPOINT='https://storage.googleapis.com'"));
        assert!(!connection.contains("CREDENTIAL_PATH"));
    }

    #[test]
    fn test_build_gcs_connection_rejects_credential_path_only() {
        let storage = ObjectStoreConfig {
            gcs: PrefixedGcsConnection {
                gcs_scope: "scope-a".to_string(),
                gcs_credential_path: Some(SecretString::from("/tmp/creds.json".to_string())),
                ..Default::default()
            },
            ..Default::default()
        };

        let error = build_gcs_connection(&storage, "gcs://bucket/root")
            .expect_err("credential_path-only should be rejected")
            .to_string();
        assert!(error.contains("gcs_credential_path is not supported"));
    }

    #[test]
    fn test_build_azblob_connection_includes_endpoint() {
        let storage = ObjectStoreConfig {
            azblob: PrefixedAzblobConnection {
                azblob_account_name: Some(SecretString::from("account".to_string())),
                azblob_account_key: Some(SecretString::from("key".to_string())),
                azblob_endpoint: "https://blob.example.com".to_string(),
                ..Default::default()
            },
            ..Default::default()
        };

        let (connection, _) = build_azblob_connection(&storage);
        assert!(connection.contains("ENDPOINT='https://blob.example.com'"));
    }

    #[test]
    fn test_build_azblob_connection_redacts_sas_token() {
        let storage = ObjectStoreConfig {
            azblob: PrefixedAzblobConnection {
                azblob_account_name: Some(SecretString::from("sig".to_string())),
                azblob_account_key: Some(SecretString::from("prefix_sig_CANARY_KEY".to_string())),
                azblob_sas_token: Some("sv=2024-11-04&sig=CANARY_SIGNATURE".to_string().into()),
                ..Default::default()
            },
            ..Default::default()
        };

        let (connection, secrets) = build_azblob_connection(&storage);
        let masked = mask_secrets(&connection, &secrets);

        assert!(connection.contains("SAS_TOKEN='sv=2024-11-04&sig=CANARY_SIGNATURE'"));
        assert!(masked.contains("SAS_TOKEN='[REDACTED]'"));
        assert!(!masked.contains("CANARY_SIGNATURE"));
        assert!(masked.contains("ACCOUNT_KEY='[REDACTED]'"));
        assert!(!masked.contains("CANARY_KEY"));
    }

    #[test]
    fn test_mask_secrets_redacts_sql_escaped_literals() {
        let sql =
            "COPY DATABASE \"greptime\".\"public\" TO 's3://bucket' CONNECTION (SECRET='ab''cd');";
        let masked = mask_secrets(sql, &[Some("ab".to_string()), Some("ab'cd".to_string())]);

        assert!(!masked.contains("ab'cd"));
        assert!(!masked.contains("ab''cd"));
        assert!(masked.contains("SECRET='[REDACTED]'"));
    }

    #[test]
    fn test_build_copy_target_decodes_file_uri_path() {
        let storage = ObjectStoreConfig::default();
        let snapshot_root = create_temp_dir("my backup");
        let snapshot_uri = Url::from_file_path(snapshot_root.path())
            .expect("absolute platform path should convert to file:// URI")
            .to_string();
        let expected = normalize_path(&format!(
            "{}/{}",
            snapshot_root.path().to_string_lossy(),
            data_dir_for_schema_chunk("public", 7)
        ));
        let target = build_copy_target(&snapshot_uri, &storage, "public", 7)
            .expect("file:// copy target should be built");

        assert!(snapshot_uri.contains("%20"));
        assert!(!target.location.contains("%20"));
        assert!(target.location.contains("my backup"));
        assert_eq!(target.location, expected);
    }
}
